//! Go RE2 normalization, SIMD substring search, and HIR literal extraction (`MatcherPlan`).
use regex_syntax::hir::{
    Hir, HirKind, Look,
    literal::{ExtractKind, Extractor},
};

const MAX_SET: usize = 64;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MatcherPlan {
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
        any_of: Vec<String>,
    },
    Full,
}

impl MatcherPlan {
    pub(super) fn cost_rank(&self) -> u8 {
        match self {
            Self::MatchAll | Self::Exact(_) => 0,
            Self::ExactSet(_) => 1,
            Self::Prefix(_) => 2,
            Self::Suffix(_) | Self::Substring(_) => 3,
            Self::Filtered { .. } => 4,
            Self::Full => 5,
        }
    }
    #[allow(clippy::type_complexity)]
    pub(super) fn narrow_parts(
        &self,
    ) -> Option<(Option<&[u8]>, Option<&[u8]>, &[String], &[String])> {
        match self {
            Self::Prefix(p) => Some((Some(p.as_bytes()), None, &[], &[])),
            Self::Suffix(s) => Some((None, Some(s.as_bytes()), std::slice::from_ref(s), &[])),
            Self::Substring(s) => Some((None, None, std::slice::from_ref(s), &[])),
            Self::Filtered {
                prefix,
                suffix,
                required,
                any_of,
            } => Some((
                prefix.as_deref().map(str::as_bytes),
                suffix.as_deref().map(str::as_bytes),
                required,
                any_of,
            )),
            _ => None,
        }
    }
}

#[inline]
pub fn contains_bytes(haystack: &[u8], needle: &[u8]) -> bool {
    match needle.len() {
        0 => true,
        1 => memchr::memchr(needle[0], haystack).is_some(),
        _ => memchr::memmem::find(haystack, needle).is_some(),
    }
}

fn is_plain(s: &str) -> bool {
    !s.bytes().any(|b| b"\\.+*?()|[]{}^$".contains(&b))
}
fn normalize_re2_body(pattern: &str) -> String {
    let (b, mut out) = (pattern.as_bytes(), Vec::with_capacity(pattern.len() + 8));
    let (mut i, mut cls) = (0, false);
    while i < b.len() {
        let c = b[i];
        if c == b'\\' && i + 1 < b.len() {
            let nx = b[i + 1];
            let rep: &[u8] = match (nx, cls) {
                (b'd', false) => b"[0-9]",
                (b'D', _) => b"[^0-9]",
                (b'w', false) => b"[0-9A-Za-z_]",
                (b'W', _) => b"[^0-9A-Za-z_]",
                (b's', false) => br"[\t\n\f\r ]",
                (b'S', _) => br"[^\t\n\f\r ]",
                (b'd', true) => b"0-9",
                (b'w', true) => b"0-9A-Za-z_",
                (b's', true) => br"\t\n\f\r ",
                _ => b"",
            };
            if !rep.is_empty() {
                out.extend_from_slice(rep);
                i += 2;
            } else if matches!(nx, b'0'..=b'7') {
                let (mut v, mut j) = ((nx - b'0') as u32, i + 2);
                while j < b.len().min(i + 4) && matches!(b[j], b'0'..=b'7') {
                    (v, j) = (v * 8 + (b[j] - b'0') as u32, j + 1);
                }
                let (add, next) = if v <= 0o377 {
                    (format!("\\u{{{v:04x}}}"), j)
                } else {
                    (pattern[i..i + 2].to_owned(), i + 2)
                };
                out.extend_from_slice(add.as_bytes());
                i = next;
            } else if nx == b'Q' && !cls {
                i += 2;
                let end = memchr::memmem::find(&b[i..], b"\\E");
                let lit = &pattern[i..i + end.unwrap_or(b.len() - i)];
                out.extend_from_slice(regex::escape(lit).as_bytes());
                i = end.map_or(b.len(), |e| i + e + 2);
            } else {
                let step = 1 + pattern[i + 1..].chars().next().map_or(1, char::len_utf8);
                out.extend_from_slice(&b[i..i + step]);
                i += step;
            }
            continue;
        }
        if c == b'[' && !cls {
            (cls, i) = (true, i + 1);
            out.push(b'[');
            if b.get(i) == Some(&b'^') {
                out.push(b'^');
                i += 1;
            }
            if let Some(&k) = b.get(i).filter(|&&k| k == b']' || k == b'-') {
                out.extend_from_slice(&[b'\\', k]);
                i += 1;
            }
            continue;
        }
        if cls && c == b']' {
            cls = false;
        } else if cls && c == b'[' {
            if b.get(i + 1) == Some(&b':')
                && let Some(o) = memchr::memmem::find(&b[i + 2..], b":]")
            {
                out.extend_from_slice(&b[i..i + 4 + o]);
                i += 4 + o;
            } else {
                out.extend_from_slice(br"\[");
                i += 1;
            }
            continue;
        } else if cls && b.get(i + 1) == Some(&c) && matches!(c, b'-' | b'&' | b'~') {
            let (esc, step): (&[u8], usize) = match c {
                b'-' => (br"-\-", 2),
                b'&' => (br"\&", 1),
                _ => (br"\~", 1),
            };
            out.extend_from_slice(esc);
            i += step;
            continue;
        }
        out.push(c);
        i += 1;
    }
    String::from_utf8(out).expect("RE2 ASCII transforms preserve valid UTF-8")
}

/// Normalize Go RE2 syntax to Rust `regex` anchored as `\A(?s:<pattern>)\z`.
/// Validates raw body BEFORE anchoring so unbalanced parens (`a)|(?:b`, `)|(`) are rejected.
pub fn normalize_re2_pattern(pattern: &str) -> String {
    if is_plain(pattern) {
        return format!(r"\A(?s:{pattern})\z");
    }
    let body = normalize_re2_body(pattern);
    if regex_syntax::Parser::new().parse(&body).is_err() {
        body
    } else {
        format!(r"\A(?s:{body})\z")
    }
}
fn exact_or_set(mut set: Vec<String>) -> MatcherPlan {
    set.sort_unstable();
    set.dedup();
    if set.len() == 1 {
        MatcherPlan::Exact(set.pop().unwrap())
    } else {
        MatcherPlan::ExactSet(set)
    }
}
pub fn analyze_regex_plan(p: &str) -> MatcherPlan {
    if matches!(p, ".*" | ".*.*") {
        return MatcherPlan::MatchAll;
    }
    if is_plain(p) {
        return MatcherPlan::Exact(p.to_owned());
    }
    match (p.strip_prefix(".*"), p.strip_suffix(".*")) {
        (Some(a), Some(_)) if a.len() >= 2 && is_plain(&a[..a.len() - 2]) => {
            return MatcherPlan::Substring(a[..a.len() - 2].to_owned());
        }
        (_, Some(s)) if is_plain(s) => return MatcherPlan::Prefix(s.to_owned()),
        (Some(s), _) if is_plain(s) => return MatcherPlan::Suffix(s.to_owned()),
        _ => {}
    }
    if !p.contains(['\\', '(', '[']) && p.contains('|') && p.split('|').all(is_plain) {
        return exact_or_set(p.split('|').map(str::to_owned).collect());
    }
    regex_syntax::Parser::new()
        .parse(&normalize_re2_pattern(p))
        .map_or(MatcherPlan::Full, |h| plan_from_hir(&h))
}
fn utf8_affix(b: &[u8], suffix: bool) -> Option<String> {
    if !suffix {
        let n = std::str::from_utf8(b).map_or_else(|e| e.valid_up_to(), |_| b.len());
        (n > 0).then(|| std::str::from_utf8(&b[..n]).unwrap().to_owned())
    } else {
        (0..b.len()).find_map(|i| {
            std::str::from_utf8(&b[i..])
                .ok()
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
        })
    }
}

fn collect_required(hir: &Hir, req: &mut Vec<String>, any: &mut Vec<Vec<String>>) {
    match hir.kind() {
        HirKind::Literal(l) if l.0.len() >= 3 => {
            if let Ok(s) = std::str::from_utf8(&l.0) {
                req.push(s.to_owned());
            }
        }
        HirKind::Capture(c) => collect_required(&c.sub, req, any),
        HirKind::Repetition(r) if r.min >= 1 => collect_required(&r.sub, req, any),
        HirKind::Concat(subs) => {
            let mut run = String::new();
            for sub in subs {
                if let HirKind::Literal(l) = sub.kind()
                    && let Ok(s) = std::str::from_utf8(&l.0)
                {
                    run.push_str(s);
                } else {
                    if run.len() >= 3 {
                        req.push(std::mem::take(&mut run));
                    }
                    run.clear();
                    collect_required(sub, req, any);
                }
            }
            if run.len() >= 3 {
                req.push(run);
            }
        }
        HirKind::Alternation(bs) if !bs.is_empty() && bs.len() <= MAX_SET => {
            let mut alts = Vec::new();
            for b in bs {
                let (mut r, mut a) = (Vec::new(), Vec::new());
                collect_required(b, &mut r, &mut a);
                if let Some(best) = r.into_iter().max_by_key(String::len) {
                    alts.push(best);
                } else if let Some(sm) = a.into_iter().min_by_key(Vec::len)
                    && alts.len() + sm.len() <= MAX_SET
                {
                    alts.extend(sm);
                } else {
                    return;
                }
            }
            if !alts.is_empty() && alts.len() <= MAX_SET {
                any.push(alts);
            }
        }
        _ => {}
    }
}

fn plan_from_hir(hir: &Hir) -> MatcherPlan {
    let body = match hir.kind() {
        HirKind::Concat(s)
            if s.len() >= 2
                && *s[0].kind() == HirKind::Look(Look::Start)
                && *s[s.len() - 1].kind() == HirKind::Look(Look::End) =>
        {
            Hir::concat(s[1..s.len() - 1].to_vec())
        }
        _ => hir.clone(),
    };
    let ext = |k| {
        Extractor::new()
            .limit_total(MAX_SET)
            .limit_class(16)
            .kind(k)
            .extract(&body)
    };
    let pfx_seq = ext(ExtractKind::Prefix);
    if pfx_seq.is_exact()
        && let Some(ls) = pfx_seq.literals().filter(|ls| !ls.is_empty())
        && let Ok(set) = ls
            .iter()
            .map(|l| std::str::from_utf8(l.as_bytes()).map(str::to_owned))
            .collect()
    {
        return exact_or_set(set);
    }
    let prefix = pfx_seq
        .longest_common_prefix()
        .and_then(|b| utf8_affix(b, false));
    let suffix = ext(ExtractKind::Suffix)
        .longest_common_suffix()
        .and_then(|b| utf8_affix(b, true));
    let (mut req, mut any_sets) = (Vec::new(), Vec::new());
    collect_required(&body, &mut req, &mut any_sets);
    req.extend(prefix.iter().chain(suffix.iter()).cloned());
    req.retain(|x| x.len() >= 3);
    req.sort_unstable_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    let mut required: Vec<String> = Vec::new();
    for lit in req {
        if required.len() < 16
            && !required
                .iter()
                .any(|l| contains_bytes(l.as_bytes(), lit.as_bytes()))
        {
            required.push(lit);
        }
    }
    let mut any_of = any_sets
        .into_iter()
        .min_by_key(|a| {
            (
                a.len(),
                std::cmp::Reverse(a.iter().map(String::len).min().unwrap_or(0)),
            )
        })
        .unwrap_or_default();
    any_of.retain(|x| x.len() >= 3);
    any_of.sort_unstable();
    any_of.dedup();
    if prefix.is_none() && suffix.is_none() && required.is_empty() && any_of.is_empty() {
        MatcherPlan::Full
    } else {
        MatcherPlan::Filtered {
            prefix,
            suffix,
            required,
            any_of,
        }
    }
}
