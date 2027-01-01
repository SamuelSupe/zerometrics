//! Pure-Rust RE2-compatible label matchers backed directly by [`MatcherPlan`].
use anyhow::{Result, anyhow, ensure};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
pub use zm_core::catalog::MatcherPlan;
use zm_core::catalog::{analyze_regex_plan, contains_bytes};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum MatchOp {
    Equal = 0,
    NotEqual = 1,
    Regexp = 2,
    NotRegexp = 3,
}
impl MatchOp {
    pub fn from_u8(v: u8) -> Result<Self> {
        use MatchOp as O;
        let all = [O::Equal, O::NotEqual, O::Regexp, O::NotRegexp];
        all.get(v as usize)
            .copied()
            .ok_or_else(|| anyhow!("invalid match operator {v}"))
    }
    pub fn as_str(self) -> &'static str {
        ["=", "!=", "=~", "!~"][self as usize]
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Matcher {
    pub name: String,
    pub op: u8,
    pub value: String,
}
impl Matcher {
    pub fn new(name: impl Into<String>, op: MatchOp, value: impl Into<String>) -> Self {
        let (name, op, value) = (name.into(), op as u8, value.into());
        Self { name, op, value }
    }
    pub fn match_op(&self) -> Result<MatchOp> {
        MatchOp::from_u8(self.op)
    }
    pub fn compile(&self) -> Result<CompiledMatcher> {
        CompiledMatcher::new(self.clone())
    }
}
#[derive(Clone, Debug)]
pub struct CompiledMatcher {
    pub matcher: Matcher,
    op: MatchOp,
    re: Option<Arc<Regex>>,
    plan: MatcherPlan,
    matches_empty: bool,
}
pub(crate) fn normalize_re2_pattern(pattern: &str) -> String {
    zm_core::catalog::normalize_re2_pattern(pattern)
}
impl CompiledMatcher {
    pub fn new(matcher: Matcher) -> Result<Self> {
        use MatchOp as O;
        ensure!(!matcher.name.is_empty(), "empty label name in matcher");
        let op = MatchOp::from_u8(matcher.op)?;
        let plan = match op {
            O::Equal | O::NotEqual => MatcherPlan::Exact(matcher.value.clone()),
            O::Regexp | O::NotRegexp => analyze_regex_plan(&matcher.value),
        };
        let re = match plan {
            MatcherPlan::Filtered { .. } | MatcherPlan::Full => {
                let pat = normalize_re2_pattern(&matcher.value);
                let msg = |e| anyhow!("error parsing regexp `{}`: {e}", matcher.value);
                Some(Arc::new(Regex::new(&pat).map_err(msg)?))
            }
            _ => None,
        };
        let matches_empty = Self::eval(op, &plan, re.as_deref(), "");
        Ok(Self {
            matcher,
            op,
            re,
            plan,
            matches_empty,
        })
    }
    fn eval(op: MatchOp, plan: &MatcherPlan, re: Option<&Regex>, v: &str) -> bool {
        use MatcherPlan as P;
        let eq = match plan {
            P::MatchAll => true,
            P::Exact(s) => s == v,
            P::ExactSet(set) => set.iter().any(|s| s == v),
            P::Prefix(p) => v.starts_with(p.as_str()),
            P::Suffix(s) => v.ends_with(s.as_str()),
            P::Substring(s) => contains_bytes(v.as_bytes(), s.as_bytes()),
            P::Filtered {
                prefix,
                suffix,
                required,
                ..
            } => {
                let vb = v.as_bytes();
                prefix.as_deref().is_none_or(|x| v.starts_with(x))
                    && suffix.as_deref().is_none_or(|x| v.ends_with(x))
                    && required.iter().all(|l| contains_bytes(vb, l.as_bytes()))
                    && re.is_some_and(|r| r.is_match(v))
            }
            P::Full => re.is_some_and(|r| r.is_match(v)),
        };
        matches!(op, MatchOp::Equal | MatchOp::Regexp) == eq
    }
    #[inline]
    pub fn matches(&self, v: &str) -> bool {
        Self::eval(self.op, &self.plan, self.re.as_deref(), v)
    }
    pub fn matches_empty(&self) -> bool {
        self.matches_empty
    }
    pub fn plan(&self) -> &MatcherPlan {
        &self.plan
    }
}
#[derive(Clone, Debug)]
pub struct CompiledSelector {
    pub matchers: Vec<Matcher>,
    compiled: Vec<CompiledMatcher>,
}
impl CompiledSelector {
    pub fn from_matchers(matchers: Vec<Matcher>) -> Result<Self> {
        let cs: Result<_> = matchers.iter().map(Matcher::compile).collect();
        Ok(Self {
            matchers,
            compiled: cs?,
        })
    }
    #[inline]
    pub fn matches(&self, i: usize, v: &str) -> bool {
        self.compiled[i].matches(v)
    }
    pub fn plan(&self, i: usize) -> &MatcherPlan {
        self.compiled[i].plan()
    }
    pub fn matches_all(&self, mut lookup: impl FnMut(&str) -> &str) -> bool {
        self.compiled
            .iter()
            .all(|m| m.matches(lookup(&m.matcher.name)))
    }
    pub fn has_non_empty_matcher(&self) -> bool {
        self.compiled.iter().any(|m| !m.matches_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn matcher_plan_and_fast_regex_re2_parity() {
        let patterns = [
            "",
            ".*",
            ".*.*",
            "exact",
            "api-.*",
            ".*-prod",
            ".*deadbeef.*",
            ".*0042.*",
            ".*000.*",
            ".+deadbeef.+",
            "east|south|north",
            "(east|south|north)",
            "|b",
            "a|",
            ".*(deadbeef|cafebabe).*",
            "api-(v1|v2)-.*-prod",
            "(?i).*deadbeef.*",
            "(?m)^foo$",
            r"pod-\d+-east",
            r"\Qfoo.bar*\E.*",
            r"foo\012bar",
            r"[--a]+",
            "(ab){2}",
            "(foo){1,3}.*",
            "(?:alpha|beta)-\\w+",
            "主机.*",
            ".*主机.*",
        ];
        let corpus = [
            "",
            "exact",
            "api-gateway",
            "api-v1-xyz-prod",
            "api-v2--prod",
            "api-v3-xyz-prod",
            "svc-prod",
            "deadbeef",
            "x-deadbeef-y",
            "x-DEADBEEF-y",
            "x-deadbeef",
            "deadbeef-y",
            "00042",
            "client-0042-a",
            "client-000-a",
            "east",
            "west",
            "south",
            "north",
            "a",
            "b",
            "cafebabe",
            "xx-cafebabe-yy",
            "foo\nbar",
            "foo",
            "bar\nfoo\nbaz",
            "pod-123-east",
            "pod-abc-east",
            "foo.bar*baz",
            "fooxbary",
            "-a-",
            "abab",
            "foofoo-tail",
            "alpha-abc_1",
            "主机65",
            "pre-主机-post",
        ];

        assert_eq!(
            CompiledMatcher::new(Matcher::new("k", MatchOp::Regexp, ".*deadbeef.*"))
                .unwrap()
                .plan(),
            &MatcherPlan::Substring("deadbeef".into())
        );
        assert!(matches!(
            CompiledMatcher::new(Matcher::new("k", MatchOp::Regexp, ".*(deadbeef|cafebabe).*"))
                .unwrap()
                .plan(),
            MatcherPlan::Filtered { any_of, .. } if any_of.len() == 2
        ));
        assert!(matches!(
            CompiledMatcher::new(Matcher::new("k", MatchOp::Regexp, ".+deadbeef.+"))
                .unwrap()
                .plan(),
            MatcherPlan::Filtered { required, .. } if required == &["deadbeef"]
        ));
        assert!(matches!(
            CompiledMatcher::new(Matcher::new("k", MatchOp::Regexp, "(?i).*deadbeef.*"))
                .unwrap()
                .plan(),
            MatcherPlan::Full
        ));

        for pat in patterns {
            let reference = Regex::new(&normalize_re2_pattern(pat)).unwrap();
            for op in [MatchOp::Regexp, MatchOp::NotRegexp] {
                let cm = CompiledMatcher::new(Matcher::new("k", op, pat)).unwrap();
                assert_eq!(
                    cm.matches_empty(),
                    reference.is_match("") ^ (op == MatchOp::NotRegexp),
                    "matches_empty mismatch for {op:?} `{pat}`"
                );
                for &val in &corpus {
                    let expected = reference.is_match(val) ^ (op == MatchOp::NotRegexp);
                    assert_eq!(
                        cm.matches(val),
                        expected,
                        "RE2 mismatch for {op:?} `{pat}` on `{val:?}` (plan={:?})",
                        cm.plan()
                    );
                }
            }
        }

        // Invalid regexes must still fail compilation cleanly.
        for bad in ["[unclosed", "(abc", "*invalid", "a{100000000}"] {
            assert!(
                CompiledMatcher::new(Matcher::new("k", MatchOp::Regexp, bad)).is_err(),
                "invalid pattern `{bad}` must error"
            );
        }
    }
}
