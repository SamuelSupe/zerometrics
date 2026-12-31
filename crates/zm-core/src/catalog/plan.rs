//! Pure-Rust Go RE2 normalization, SIMD substring search, and HIR required-literal
//! extraction (`MatcherPlan`) for PromQL regex matchers.
//!
//! Every PromQL regex matcher is anchored as `\A(?s:<pattern>)\z`.
//! [`analyze_regex_plan`] extracts exact fast paths (`MatchAll`, `Exact`, `ExactSet`,
//! `Prefix`, `Suffix`, `Substring`) or sound necessary literal constraints (`Filtered`)
//! via `regex-syntax` HIR analysis while preserving 100% Go RE2 semantics.
use regex_syntax::hir::{Hir, HirKind, Look};

/// Structured, semantics-preserving execution plan extracted from a PromQL regex pattern.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MatcherPlan {
    /// Matches every UTF-8 string (`.*`, `.*.*`).
    MatchAll,
    /// Matches one exact literal string (`foo`).
    Exact(String),
    /// Matches any of a small finite set of exact literal strings (`east|south`).
    ExactSet(Vec<String>),
    /// Matches any string starting with a literal prefix (`api-.*`).
    Prefix(String),
    /// Matches any string ending with a literal suffix (`.*-prod`).
    Suffix(String),
    /// Matches any string containing a literal substring (`.*deadbeef.*`).
    Substring(String),
    /// General regex with sound necessary literal constraints extracted from HIR.
    /// Every candidate passing these filters MUST still be verified by the full RE2 regex.
    Filtered {
        prefix: Option<String>,
        suffix: Option<String>,
        required: Vec<String>,
        any_of: Vec<String>,
    },
    /// No usable literal constraint could be extracted; full regex evaluation required.
    Full,
}

/// SIMD-accelerated substring check (`memchr::memmem`).
#[inline]
pub fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    if needle.is_empty() {
        return true;
    }
    if needle.len() == 1 {
        return memchr::memchr(needle[0], haystack).is_some();
    }
    memchr::memmem::find(haystack, needle).is_some()
}

/// Normalize Go RE2 regex syntax quirks to Rust `regex` (linear-time NFA).
/// PromQL anchors every regexp matcher as `^(?s:<pattern>)$`.
pub fn normalize_re2_pattern(pattern: &str) -> String {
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

#[inline]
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

/// Analyze a raw PromQL regex pattern (before anchoring) into a [`MatcherPlan`].
pub fn analyze_regex_plan(pattern: &str) -> MatcherPlan {
    // Step 1: Zero-allocation syntactic fast paths for the most common PromQL patterns.
    if pattern == ".*" || pattern == ".*.*" {
        return MatcherPlan::MatchAll;
    }
    if is_plain_literal(pattern) {
        return MatcherPlan::Exact(pattern.to_owned());
    }
    if let Some(inner) = pattern
        .strip_prefix(".*")
        .and_then(|s| s.strip_suffix(".*"))
        && is_plain_literal(inner)
    {
        return if inner.is_empty() {
            MatcherPlan::MatchAll
        } else {
            MatcherPlan::Substring(inner.to_owned())
        };
    }
    if let Some(prefix) = pattern.strip_suffix(".*")
        && is_plain_literal(prefix)
    {
        return if prefix.is_empty() {
            MatcherPlan::MatchAll
        } else {
            MatcherPlan::Prefix(prefix.to_owned())
        };
    }
    if let Some(suffix) = pattern.strip_prefix(".*")
        && is_plain_literal(suffix)
    {
        return if suffix.is_empty() {
            MatcherPlan::MatchAll
        } else {
            MatcherPlan::Suffix(suffix.to_owned())
        };
    }
    if !pattern.contains('\\')
        && !pattern.contains('(')
        && !pattern.contains('[')
        && pattern.contains('|')
    {
        let parts: Vec<&str> = pattern.split('|').collect();
        if parts.iter().all(|p| is_plain_literal(p)) {
            let mut set: Vec<String> = parts.into_iter().map(str::to_owned).collect();
            set.sort_unstable();
            set.dedup();
            return if set.len() == 1 {
                MatcherPlan::Exact(set.pop().unwrap())
            } else {
                MatcherPlan::ExactSet(set)
            };
        }
    }

    // Step 2: General HIR analysis on the exact normalized RE2 pattern.
    let normalized = normalize_re2_pattern(pattern);
    let Ok(hir) = regex_syntax::Parser::new().parse(&normalized) else {
        return MatcherPlan::Full;
    };
    plan_from_hir(&hir)
}

const MAX_EXACT_SET: usize = 64;
const MAX_ANY_OF: usize = 64;
const MAX_REQUIRED: usize = 16;

struct HirSummary {
    exact_set: Option<Vec<String>>,
    prefix: String,
    suffix: String,
    required: Vec<String>,
    any_of: Vec<String>,
}

impl HirSummary {
    fn unconstrained() -> Self {
        Self {
            exact_set: None,
            prefix: String::new(),
            suffix: String::new(),
            required: Vec::new(),
            any_of: Vec::new(),
        }
    }

    fn single_exact(&self) -> Option<&str> {
        let set = self.exact_set.as_ref()?;
        (set.len() == 1).then(|| set[0].as_str())
    }
}

fn plan_from_hir(hir: &Hir) -> MatcherPlan {
    // Unwrap outer `\A` and `\z` from `normalize_re2_pattern`.
    let inner = unwrap_outer_anchors(hir);
    let summary = summarize_hir(inner);

    if let Some(mut set) = summary.exact_set {
        set.sort_unstable();
        set.dedup();
        if set.len() == 1 {
            return MatcherPlan::Exact(set.pop().unwrap());
        }
        if !set.is_empty() {
            return MatcherPlan::ExactSet(set);
        }
    }

    let prefix = (!summary.prefix.is_empty()).then_some(summary.prefix);
    let suffix = (!summary.suffix.is_empty()).then_some(summary.suffix);

    let mut required = summary.required;
    if let Some(p) = &prefix
        && p.len() >= 3
    {
        required.push(p.clone());
    }
    if let Some(s) = &suffix
        && s.len() >= 3
    {
        required.push(s.clone());
    }
    required.retain(|s| s.len() >= 3);
    // Keep longest required literals and drop any literal that is a substring of a longer one.
    required.sort_unstable_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    required.dedup();
    let mut pruned_req: Vec<String> = Vec::with_capacity(required.len().min(MAX_REQUIRED));
    for lit in required {
        if pruned_req.len() >= MAX_REQUIRED {
            break;
        }
        if !pruned_req
            .iter()
            .any(|longer| contains_bytes(longer.as_bytes(), lit.as_bytes()))
        {
            pruned_req.push(lit);
        }
    }

    let mut any_of = summary.any_of;
    any_of.retain(|s| s.len() >= 3);
    any_of.sort_unstable();
    any_of.dedup();
    if any_of.len() > MAX_ANY_OF {
        any_of.clear();
    }

    if prefix.is_none() && suffix.is_none() && pruned_req.is_empty() && any_of.is_empty() {
        MatcherPlan::Full
    } else {
        MatcherPlan::Filtered {
            prefix,
            suffix,
            required: pruned_req,
            any_of,
        }
    }
}

fn unwrap_outer_anchors(hir: &Hir) -> &[Hir] {
    if let HirKind::Concat(subs) = hir.kind()
        && subs.len() >= 2
        && matches!(
            subs.first().map(Hir::kind),
            Some(HirKind::Look(Look::Start))
        )
        && matches!(subs.last().map(Hir::kind), Some(HirKind::Look(Look::End)))
    {
        return &subs[1..subs.len() - 1];
    }
    std::slice::from_ref(hir)
}

fn summarize_hir(subs: &[Hir]) -> HirSummary {
    if subs.len() == 1 {
        return summarize_node(&subs[0]);
    }
    summarize_concat(subs)
}

fn summarize_node(hir: &Hir) -> HirSummary {
    match hir.kind() {
        HirKind::Empty => HirSummary {
            exact_set: Some(vec![String::new()]),
            prefix: String::new(),
            suffix: String::new(),
            required: Vec::new(),
            any_of: Vec::new(),
        },
        HirKind::Look(_) => {
            // An interior zero-width assertion matches 0 bytes (so it does not invalidate
            // surrounding required literals), but must force full regex verification.
            HirSummary::unconstrained()
        }
        HirKind::Literal(lit) => match std::str::from_utf8(&lit.0) {
            Ok(s) => HirSummary {
                exact_set: Some(vec![s.to_owned()]),
                prefix: s.to_owned(),
                suffix: s.to_owned(),
                required: if s.len() >= 3 {
                    vec![s.to_owned()]
                } else {
                    Vec::new()
                },
                any_of: Vec::new(),
            },
            Err(_) => HirSummary::unconstrained(),
        },
        HirKind::Class(_) => HirSummary::unconstrained(),
        HirKind::Capture(cap) => summarize_node(&cap.sub),
        HirKind::Repetition(rep) => {
            if rep.min == 0 {
                HirSummary::unconstrained()
            } else {
                let mut sub = summarize_node(&rep.sub);
                // Only exact if `min == max` and small; otherwise conservative `None`.
                if rep.max != Some(rep.min) || rep.min > 8 {
                    sub.exact_set = None;
                } else if let Some(set) = sub.exact_set.take()
                    && set.len() == 1
                {
                    let repeated = set[0].repeat(rep.min as usize);
                    sub.prefix = repeated.clone();
                    sub.suffix = repeated.clone();
                    if repeated.len() >= 3 {
                        sub.required = vec![repeated.clone()];
                    }
                    sub.exact_set = Some(vec![repeated]);
                }
                sub
            }
        }
        HirKind::Concat(subs) => summarize_concat(subs),
        HirKind::Alternation(branches) => summarize_alternation(branches),
    }
}

fn summarize_concat(subs: &[Hir]) -> HirSummary {
    let summaries: Vec<HirSummary> = subs.iter().map(summarize_node).collect();

    // 1. Exact set (bounded Cartesian product).
    let mut exact_set: Option<Vec<String>> = Some(vec![String::new()]);
    for s in &summaries {
        match (&mut exact_set, &s.exact_set) {
            (Some(acc), Some(part))
                if !part.is_empty() && acc.len().saturating_mul(part.len()) <= MAX_EXACT_SET =>
            {
                let mut next = Vec::with_capacity(acc.len() * part.len());
                for a in acc.iter() {
                    for b in part {
                        let mut combined = String::with_capacity(a.len() + b.len());
                        combined.push_str(a);
                        combined.push_str(b);
                        next.push(combined);
                    }
                }
                *acc = next;
            }
            _ => {
                exact_set = None;
                break;
            }
        }
    }

    // 2. Prefix: concatenate exact leading runs + prefix of first non-exact sub.
    let mut prefix = String::new();
    for s in &summaries {
        if let Some(exact) = s.single_exact() {
            prefix.push_str(exact);
        } else {
            prefix.push_str(&s.prefix);
            break;
        }
    }

    // 3. Suffix: concatenate exact trailing runs + suffix of last non-exact sub.
    let mut suffix_parts: Vec<&str> = Vec::new();
    for s in summaries.iter().rev() {
        if let Some(exact) = s.single_exact() {
            suffix_parts.push(exact);
        } else {
            if !s.suffix.is_empty() {
                suffix_parts.push(&s.suffix);
            }
            break;
        }
    }
    let mut suffix = String::new();
    for part in suffix_parts.into_iter().rev() {
        suffix.push_str(part);
    }

    // 4. Required literals: join contiguous suffix + exact* + prefix spans across adjacent
    // nodes (e.g. `ab` + `(cd)` -> `abcd`) AND collect all individual required literals.
    let mut required = Vec::new();
    let mut run = String::new();
    for s in &summaries {
        if let Some(exact) = s.single_exact() {
            run.push_str(exact);
        } else {
            run.push_str(&s.prefix);
            if run.len() >= 3 {
                required.push(std::mem::take(&mut run));
            } else {
                run.clear();
            }
            required.extend(s.required.iter().cloned());
            run.push_str(&s.suffix);
        }
    }
    if run.len() >= 3 {
        required.push(run);
    }

    // 5. Pick the narrowest non-empty `any_of` disjunction among children (if any).
    let any_of = summaries
        .into_iter()
        .filter(|s| !s.any_of.is_empty())
        .min_by_key(|s| {
            let min_len = s.any_of.iter().map(String::len).min().unwrap_or(0);
            (s.any_of.len(), std::cmp::Reverse(min_len))
        })
        .map(|s| s.any_of)
        .unwrap_or_default();

    HirSummary {
        exact_set,
        prefix,
        suffix,
        required,
        any_of,
    }
}

fn summarize_alternation(branches: &[Hir]) -> HirSummary {
    if branches.is_empty() {
        return HirSummary::unconstrained();
    }
    let summaries: Vec<HirSummary> = branches.iter().map(summarize_node).collect();

    // 1. Exact set: union if all branches are bounded exact sets.
    let mut exact_set: Option<Vec<String>> = Some(Vec::new());
    for s in &summaries {
        match (&mut exact_set, &s.exact_set) {
            (Some(acc), Some(part)) if acc.len().saturating_add(part.len()) <= MAX_EXACT_SET => {
                acc.extend(part.iter().cloned());
            }
            _ => {
                exact_set = None;
                break;
            }
        }
    }

    // 2. Common prefix across all branches (UTF-8 char-boundary safe).
    let prefix = summaries
        .iter()
        .map(|s| s.prefix.as_str())
        .reduce(common_utf8_prefix)
        .unwrap_or("")
        .to_owned();

    // 3. Common suffix across all branches (UTF-8 char-boundary safe).
    let suffix = summaries
        .iter()
        .map(|s| s.suffix.as_str())
        .reduce(common_utf8_suffix)
        .unwrap_or("")
        .to_owned();

    // 4. Required literals present in ALL branches (conservative: prefix/suffix if >= 3).
    let mut required = Vec::new();
    if prefix.len() >= 3 {
        required.push(prefix.clone());
    }
    if suffix.len() >= 3 {
        required.push(suffix.clone());
    }

    // 5. Sound disjunction `any_of`: if every branch guarantees at least one >= 3 byte
    // literal (or its own `any_of`), union them as a trigram disjunction.
    let mut any_of = Vec::new();
    if summaries.len() <= MAX_ANY_OF {
        let mut all_covered = true;
        for s in &summaries {
            let best_req = s
                .required
                .iter()
                .chain(std::iter::once(&s.prefix))
                .chain(std::iter::once(&s.suffix))
                .filter(|lit| lit.len() >= 3)
                .max_by_key(|lit| lit.len());
            if let Some(lit) = best_req {
                any_of.push(lit.clone());
            } else if !s.any_of.is_empty() && any_of.len() + s.any_of.len() <= MAX_ANY_OF {
                any_of.extend(s.any_of.iter().cloned());
            } else {
                all_covered = false;
                break;
            }
            if any_of.len() > MAX_ANY_OF {
                all_covered = false;
                break;
            }
        }
        if !all_covered {
            any_of.clear();
        }
    }

    HirSummary {
        exact_set,
        prefix,
        suffix,
        required,
        any_of,
    }
}

fn common_utf8_prefix<'a>(a: &'a str, b: &str) -> &'a str {
    let mut end = 0;
    for (ca, cb) in a.chars().zip(b.chars()) {
        if ca != cb {
            break;
        }
        end += ca.len_utf8();
    }
    &a[..end]
}

fn common_utf8_suffix<'a>(a: &'a str, b: &str) -> &'a str {
    let mut len = 0;
    for (ca, cb) in a.chars().rev().zip(b.chars().rev()) {
        if ca != cb {
            break;
        }
        len += ca.len_utf8();
    }
    &a[a.len() - len..]
}
