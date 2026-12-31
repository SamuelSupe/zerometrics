//! Pure-Rust RE2-compatible label matchers with fast-path optimizations.
use anyhow::{Result, bail, ensure};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;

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
    Full(Arc<Regex>),
}

#[derive(Clone, Debug)]
pub struct CompiledMatcher {
    pub matcher: Matcher,
    op: MatchOp,
    re: Option<FastRegex>,
    matches_empty: bool,
}

/// Normalize Go RE2 regex syntax quirks to Rust `regex` (linear-time NFA).
/// PromQL anchors every regexp matcher as `^(?s:<pattern>)$`.
pub(crate) fn normalize_re2_pattern(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len() + 16);
    out.push_str(r"\A(?s:");
    let chars: Vec<char> = pattern.chars().collect();
    let mut i = 0;
    let mut in_class = false;
    while i < chars.len() {
        let c = chars[i];
        if c == '\\' && i + 1 < chars.len() {
            let next = chars[i + 1];
            match next {
                // In Go RE2, `\d`, `\D`, `\w`, `\W`, `\s`, `\S` are ALWAYS ASCII-only,
                // whereas `.` matches any Unicode scalar value.
                'd' if !in_class => {
                    out.push_str("[0-9]");
                    i += 2;
                    continue;
                }
                'D' if !in_class => {
                    out.push_str("[^0-9]");
                    i += 2;
                    continue;
                }
                'w' if !in_class => {
                    out.push_str("[0-9A-Za-z_]");
                    i += 2;
                    continue;
                }
                'W' if !in_class => {
                    out.push_str("[^0-9A-Za-z_]");
                    i += 2;
                    continue;
                }
                's' if !in_class => {
                    out.push_str(r"[\t\n\f\r ]");
                    i += 2;
                    continue;
                }
                'S' if !in_class => {
                    out.push_str(r"[^\t\n\f\r ]");
                    i += 2;
                    continue;
                }
                'd' => {
                    out.push_str("0-9");
                    i += 2;
                    continue;
                }
                'D' => {
                    out.push_str("[^0-9]");
                    i += 2;
                    continue;
                }
                'w' => {
                    out.push_str("0-9A-Za-z_");
                    i += 2;
                    continue;
                }
                'W' => {
                    out.push_str("[^0-9A-Za-z_]");
                    i += 2;
                    continue;
                }
                's' => {
                    out.push_str(r"\t\n\f\r ");
                    i += 2;
                    continue;
                }
                'S' => {
                    out.push_str(r"[^\t\n\f\r ]");
                    i += 2;
                    continue;
                }
                // Go RE2 supports octal escapes `\0`..`\377` (1 to 3 octal digits, max 0377).
                '0'..='7' => {
                    let mut val = (next as u32) - ('0' as u32);
                    let mut j = i + 2;
                    while j < chars.len() && j < i + 4 && matches!(chars[j], '0'..='7') {
                        val = val * 8 + ((chars[j] as u32) - ('0' as u32));
                        j += 1;
                    }
                    if val <= 0o377 {
                        out.push_str(&format!("\\u{{{val:04x}}}"));
                        i = j;
                        continue;
                    }
                    out.push(c);
                    out.push(next);
                    i += 2;
                    continue;
                }
                // Go RE2 only allows `\Q...\E` outside character classes.
                'Q' if !in_class => {
                    i += 2;
                    let mut lit = String::new();
                    while i < chars.len() {
                        if chars[i] == '\\' && i + 1 < chars.len() && chars[i + 1] == 'E' {
                            i += 2;
                            break;
                        }
                        lit.push(chars[i]);
                        i += 1;
                    }
                    out.push_str(&regex::escape(&lit));
                    continue;
                }
                _ => {
                    out.push(c);
                    out.push(next);
                    i += 2;
                    continue;
                }
            }
        }
        if c == '[' && !in_class {
            in_class = true;
            out.push(c);
            i += 1;
            if i < chars.len() && chars[i] == '^' {
                out.push('^');
                i += 1;
            }
            if i < chars.len() && chars[i] == ']' {
                out.push_str(r"\]");
                i += 1;
            } else if i < chars.len() && chars[i] == '-' {
                // Leading `-` in `[...]` is literal; escaping it prevents `[--a]` from
                // triggering Rust `regex` set-difference while preserving range `-`..`a`.
                out.push_str(r"\-");
                i += 1;
            }
            continue;
        }
        if c == ']' && in_class {
            in_class = false;
            out.push(c);
            i += 1;
            continue;
        }
        // Inside Go RE2 character classes, `[` is literal unless starting a POSIX class `[:...:]`.
        if c == '[' && in_class {
            if i + 1 < chars.len() && chars[i + 1] == ':' {
                // Consume POSIX character class `[:name:]` or `[:^name:]` without ending `in_class`.
                if let Some(end_off) = chars[i + 2..]
                    .windows(2)
                    .position(|w| w[0] == ':' && w[1] == ']')
                {
                    let end = i + 2 + end_off + 2;
                    for &pc in &chars[i..end] {
                        out.push(pc);
                    }
                    i = end;
                    continue;
                }
            }
            out.push_str(r"\[");
            i += 1;
            continue;
        }
        // Go RE2 does not have Rust `regex` character-class set operators (`--`, `&&`, `~~`).
        // For `--`, preserve the first `-` (which may be a range operator like `[a--b]` invalid range
        // or `[!--b]` valid range) and escape the second `-` as literal.
        if in_class && i + 1 < chars.len() && chars[i + 1] == c {
            if c == '-' {
                out.push('-');
                out.push_str(r"\-");
                i += 2;
                continue;
            }
            if matches!(c, '&' | '~') {
                out.push('\\');
                out.push(c);
                i += 1;
                continue;
            }
        }
        out.push(c);
        i += 1;
    }
    out.push_str(r")\z");
    out
}

fn is_plain_literal(s: &str) -> bool {
    !s.bytes().any(|b| {
        matches!(
            b,
            b'\\'
                | b'.'
                | b'+'
                | b'*'
                | b'?'
                | b'('
                | b')'
                | b'|'
                | b'['
                | b']'
                | b'{'
                | b'}'
                | b'^'
                | b'$'
        )
    })
}

fn compile_fast_regex(pattern: &str) -> Result<FastRegex> {
    if pattern == ".*" {
        return Ok(FastRegex::MatchAll);
    }
    if is_plain_literal(pattern) {
        return Ok(FastRegex::Exact(pattern.to_owned()));
    }
    if let Some(prefix) = pattern.strip_suffix(".*")
        && is_plain_literal(prefix)
    {
        return Ok(FastRegex::Prefix(prefix.to_owned()));
    }
    if let Some(suffix) = pattern.strip_prefix(".*")
        && is_plain_literal(suffix)
    {
        return Ok(FastRegex::Suffix(suffix.to_owned()));
    }
    if !pattern.contains('\\')
        && !pattern.contains('(')
        && !pattern.contains('[')
        && pattern.contains('|')
    {
        let parts: Vec<&str> = pattern.split('|').collect();
        if parts.iter().all(|p| is_plain_literal(p)) {
            return Ok(FastRegex::ExactSet(
                parts.into_iter().map(str::to_owned).collect(),
            ));
        }
    }
    let normalized = normalize_re2_pattern(pattern);
    let re = Regex::new(&normalized)
        .map_err(|e| anyhow::anyhow!("error parsing regexp `{pattern}`: {e}"))?;
    Ok(FastRegex::Full(Arc::new(re)))
}

impl CompiledMatcher {
    pub fn new(matcher: Matcher) -> Result<Self> {
        ensure!(!matcher.name.is_empty(), "empty label name in matcher");
        let op = MatchOp::from_u8(matcher.op)?;
        let re = match op {
            MatchOp::Equal | MatchOp::NotEqual => None,
            MatchOp::Regexp | MatchOp::NotRegexp => Some(compile_fast_regex(&matcher.value)?),
        };
        let matches_empty = Self::eval(op, &matcher.value, re.as_ref(), "");
        Ok(Self {
            matcher,
            op,
            re,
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

    pub fn matches_all(&self, mut lookup: impl FnMut(&str) -> &str) -> bool {
        self.compiled
            .iter()
            .all(|m| m.matches(lookup(&m.matcher.name)))
    }

    pub fn has_non_empty_matcher(&self) -> bool {
        self.compiled.iter().any(|m| !m.matches_empty())
    }
}
