//! Pure-Rust RE2-compatible label matchers with fast-path optimizations and
//! structured [`MatcherPlan`] required-literal extraction.
use anyhow::{Result, bail, ensure};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
pub use zm_core::catalog::MatcherPlan;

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
        match v {
            0 => Ok(Self::Equal),
            1 => Ok(Self::NotEqual),
            2 => Ok(Self::Regexp),
            3 => Ok(Self::NotRegexp),
            _ => bail!("invalid match operator {v}"),
        }
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::Regexp => "=~",
            Self::NotRegexp => "!~",
        }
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
        Self {
            name: name.into(),
            op: op as u8,
            value: value.into(),
        }
    }
    pub fn match_op(&self) -> Result<MatchOp> {
        MatchOp::from_u8(self.op)
    }
    pub fn compile(&self) -> Result<CompiledMatcher> {
        CompiledMatcher::new(self.clone())
    }
}

#[derive(Clone, Debug)]
enum FastRegex {
    MatchAll,
    Exact(String),
    ExactSet(Vec<String>),
    Prefix(String),
    Suffix(String),
    Substring(String),
    Filtered {
        prefix: Option<String>,
        suffix: Option<String>,
        required: Vec<String>,
        re: Arc<Regex>,
    },
    Full(Arc<Regex>),
}

#[derive(Clone, Debug)]
pub struct CompiledMatcher {
    pub matcher: Matcher,
    op: MatchOp,
    re: Option<FastRegex>,
    plan: MatcherPlan,
    matches_empty: bool,
}

/// Normalize Go RE2 regex syntax quirks to Rust `regex` (linear-time NFA).
/// PromQL anchors every regexp matcher as `^(?s:<pattern>)$`.
pub(crate) fn normalize_re2_pattern(pattern: &str) -> String {
    zm_core::catalog::normalize_re2_pattern(pattern)
}

fn compile_fast_regex(pattern: &str) -> Result<(FastRegex, MatcherPlan)> {
    let plan = zm_core::catalog::analyze_regex_plan(pattern);
    let fast = match &plan {
        MatcherPlan::MatchAll => FastRegex::MatchAll,
        MatcherPlan::Exact(s) => FastRegex::Exact(s.clone()),
        MatcherPlan::ExactSet(set) => FastRegex::ExactSet(set.clone()),
        MatcherPlan::Prefix(p) => FastRegex::Prefix(p.clone()),
        MatcherPlan::Suffix(s) => FastRegex::Suffix(s.clone()),
        MatcherPlan::Substring(s) => FastRegex::Substring(s.clone()),
        MatcherPlan::Filtered {
            prefix,
            suffix,
            required,
            ..
        } => {
            let normalized = normalize_re2_pattern(pattern);
            let re = Regex::new(&normalized)
                .map_err(|e| anyhow::anyhow!("error parsing regexp `{pattern}`: {e}"))?;
            if prefix.is_some() || suffix.is_some() || !required.is_empty() {
                FastRegex::Filtered {
                    prefix: prefix.clone(),
                    suffix: suffix.clone(),
                    required: required.clone(),
                    re: Arc::new(re),
                }
            } else {
                FastRegex::Full(Arc::new(re))
            }
        }
        MatcherPlan::Full => {
            let normalized = normalize_re2_pattern(pattern);
            let re = Regex::new(&normalized)
                .map_err(|e| anyhow::anyhow!("error parsing regexp `{pattern}`: {e}"))?;
            FastRegex::Full(Arc::new(re))
        }
    };
    Ok((fast, plan))
}

impl CompiledMatcher {
    pub fn new(matcher: Matcher) -> Result<Self> {
        ensure!(!matcher.name.is_empty(), "empty label name in matcher");
        let op = MatchOp::from_u8(matcher.op)?;
        let (re, plan) = match op {
            MatchOp::Equal | MatchOp::NotEqual => (None, MatcherPlan::Exact(matcher.value.clone())),
            MatchOp::Regexp | MatchOp::NotRegexp => {
                let (fast, plan) = compile_fast_regex(&matcher.value)?;
                (Some(fast), plan)
            }
        };
        let matches_empty = Self::eval(op, &matcher.value, re.as_ref(), "");
        Ok(Self {
            matcher,
            op,
            re,
            plan,
            matches_empty,
        })
    }

    #[inline]
    fn eval(op: MatchOp, raw: &str, re: Option<&FastRegex>, v: &str) -> bool {
        let eq = match re {
            None => raw == v,
            Some(FastRegex::MatchAll) => true,
            Some(FastRegex::Exact(s)) => s == v,
            Some(FastRegex::ExactSet(set)) => set.iter().any(|s| s == v),
            Some(FastRegex::Prefix(p)) => v.starts_with(p.as_str()),
            Some(FastRegex::Suffix(s)) => v.ends_with(s.as_str()),
            Some(FastRegex::Substring(s)) => {
                zm_core::catalog::contains_bytes(v.as_bytes(), s.as_bytes())
            }
            Some(FastRegex::Filtered {
                prefix,
                suffix,
                required,
                re,
            }) => {
                let vb = v.as_bytes();
                prefix
                    .as_deref()
                    .is_none_or(|p| vb.starts_with(p.as_bytes()))
                    && suffix.as_deref().is_none_or(|s| vb.ends_with(s.as_bytes()))
                    && required
                        .iter()
                        .all(|lit| zm_core::catalog::contains_bytes(vb, lit.as_bytes()))
                    && re.is_match(v)
            }
            Some(FastRegex::Full(r)) => r.is_match(v),
        };
        match op {
            MatchOp::Equal | MatchOp::Regexp => eq,
            MatchOp::NotEqual | MatchOp::NotRegexp => !eq,
        }
    }

    #[inline]
    pub fn matches(&self, v: &str) -> bool {
        Self::eval(self.op, &self.matcher.value, self.re.as_ref(), v)
    }

    #[inline]
    pub fn matches_empty(&self) -> bool {
        self.matches_empty
    }

    #[inline]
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
        let compiled = matchers
            .iter()
            .map(|m| CompiledMatcher::new(m.clone()))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self { matchers, compiled })
    }

    #[inline]
    pub fn matches(&self, i: usize, v: &str) -> bool {
        self.compiled[i].matches(v)
    }

    #[inline]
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
