//! Full Prometheus + VictoriaMetrics Relabeling engine (all 15 actions + step-by-step trace).

use crate::config::{RelabelAction, RelabelConfig};
use crate::model::{Label, get_label, metric_name, normalize_labels, remove_label, set_label};
use anyhow::{Context, Result, ensure};
use hashbrown::HashSet;
use regex::{Captures, Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;

/// Maximum compiled regex memory budget (10 MiB) to mitigate ReDoS.
pub const MAX_REGEX_SIZE: usize = 10 << 20;

/// Step-by-step trace record emitted by [`CompiledRelabelConfig::apply_with_trace`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelabelTraceStep {
    pub rule_index: usize,
    pub action: RelabelAction,
    pub matched: bool,
    pub changed: bool,
    pub dropped: bool,
    pub before: Vec<Label>,
    pub after: Vec<Label>,
}

/// Complete relabel execution trace for `/relabel-debug`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RelabelTrace {
    pub input: Vec<Label>,
    pub output: Option<Vec<Label>>,
    pub dropped: bool,
    pub dropped_at_step: Option<usize>,
    pub steps: Vec<RelabelTraceStep>,
}

#[derive(Debug, Clone)]
enum MetricMatcher {
    ExactSet(HashSet<String>),
    Regex(Regex),
}

impl MetricMatcher {
    fn compile(pattern: &str) -> Result<Self> {
        // Fast O(1) HashSet path when pattern is a `|`-separated list of literal metric names.
        let parts: Vec<&str> = pattern.split('|').collect();
        if !parts.is_empty() && parts.iter().all(|p| !p.is_empty() && is_literal_metric(p)) {
            let mut set = HashSet::with_capacity(parts.len());
            for p in parts {
                set.insert(p.to_owned());
            }
            return Ok(Self::ExactSet(set));
        }
        Ok(Self::Regex(compile_anchored_regex(pattern)?))
    }

    #[inline]
    fn is_match(&self, name: &str) -> bool {
        match self {
            Self::ExactSet(set) => set.contains(name),
            Self::Regex(re) => re.is_match(name),
        }
    }
}

fn is_literal_metric(s: &str) -> bool {
    !s.bytes().any(|b| {
        matches!(
            b,
            b'.' | b'*'
                | b'+'
                | b'?'
                | b'('
                | b')'
                | b'['
                | b']'
                | b'{'
                | b'}'
                | b'\\'
                | b'^'
                | b'$'
                | b'|'
        )
    })
}

pub(crate) fn compile_anchored_regex(pattern: &str) -> Result<Regex> {
    let anchored = format!("^(?:{pattern})$");
    RegexBuilder::new(&anchored)
        .size_limit(MAX_REGEX_SIZE)
        .dot_matches_new_line(true)
        .build()
        .with_context(|| format!("failed to compile relabel regex {pattern:?}"))
}

#[derive(Debug, Clone)]
struct CompiledRule {
    action: RelabelAction,
    source_labels: Vec<String>,
    separator: String,
    target_label: String,
    replacement: String,
    modulus: u64,
    regex: Option<Regex>,
    metric_matcher: Option<MetricMatcher>,
}

/// Pre-compiled relabel pipeline ready for zero-allocation-per-rule fast execution.
#[derive(Debug, Clone, Default)]
pub struct CompiledRelabelConfig {
    rules: Vec<CompiledRule>,
}

impl CompiledRelabelConfig {
    /// Compile and strictly validate a sequence of [`RelabelConfig`] rules.
    pub fn compile(configs: &[RelabelConfig]) -> Result<Self> {
        let mut rules = Vec::with_capacity(configs.len());
        for (idx, cfg) in configs.iter().enumerate() {
            let rule = compile_rule(idx, cfg)?;
            rules.push(rule);
        }
        Ok(Self { rules })
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.rules.len()
    }

    /// Apply all compiled relabel rules in-place. Returns `true` if kept, `false` if dropped.
    pub fn apply(&self, labels: &mut Vec<Label>) -> bool {
        if self.rules.is_empty() {
            normalize_labels(labels);
            return true;
        }
        let mut scratch = String::new();
        for rule in &self.rules {
            let outcome = apply_rule(rule, labels, &mut scratch);
            if outcome.dropped {
                labels.clear();
                return false;
            }
        }
        normalize_labels(labels);
        !labels.is_empty()
    }

    /// Apply all compiled relabel rules and return a full step-by-step trace for `/relabel-debug`.
    pub fn apply_with_trace(&self, mut labels: Vec<Label>) -> RelabelTrace {
        normalize_labels(&mut labels);
        let input = labels.clone();
        let mut steps = Vec::with_capacity(self.rules.len());
        let mut scratch = String::new();

        for (rule_index, rule) in self.rules.iter().enumerate() {
            let before = labels.clone();
            let outcome = apply_rule(rule, &mut labels, &mut scratch);
            if outcome.dropped {
                steps.push(RelabelTraceStep {
                    rule_index,
                    action: rule.action,
                    matched: outcome.matched,
                    changed: true,
                    dropped: true,
                    before,
                    after: Vec::new(),
                });
                return RelabelTrace {
                    input,
                    output: None,
                    dropped: true,
                    dropped_at_step: Some(rule_index),
                    steps,
                };
            }
            normalize_labels(&mut labels);
            let changed = labels != before;
            steps.push(RelabelTraceStep {
                rule_index,
                action: rule.action,
                matched: outcome.matched,
                changed,
                dropped: false,
                before,
                after: labels.clone(),
            });
        }

        if labels.is_empty() {
            return RelabelTrace {
                input,
                output: None,
                dropped: true,
                dropped_at_step: None,
                steps,
            };
        }

        RelabelTrace {
            input,
            output: Some(labels),
            dropped: false,
            dropped_at_step: None,
            steps,
        }
    }
}

fn compile_rule(idx: usize, cfg: &RelabelConfig) -> Result<CompiledRule> {
    let ctx = format!("relabel rule [{idx}] ({:?})", cfg.action);
    match cfg.action {
        RelabelAction::Replace => {
            ensure!(
                !cfg.target_label.is_empty(),
                "{ctx}: target_label is required for replace"
            );
            let re = compile_anchored_regex(&cfg.regex).with_context(|| ctx.clone())?;
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: cfg.source_labels.clone(),
                separator: cfg.separator.clone(),
                target_label: cfg.target_label.clone(),
                replacement: cfg.replacement.clone(),
                modulus: 0,
                regex: Some(re),
                metric_matcher: None,
            })
        }
        RelabelAction::Keep | RelabelAction::Drop => {
            let re = compile_anchored_regex(&cfg.regex).with_context(|| ctx.clone())?;
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: cfg.source_labels.clone(),
                separator: cfg.separator.clone(),
                target_label: String::new(),
                replacement: String::new(),
                modulus: 0,
                regex: Some(re),
                metric_matcher: None,
            })
        }
        RelabelAction::Hashmod => {
            ensure!(cfg.modulus > 0, "{ctx}: modulus must be > 0 for hashmod");
            ensure!(
                !cfg.target_label.is_empty(),
                "{ctx}: target_label is required for hashmod"
            );
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: cfg.source_labels.clone(),
                separator: cfg.separator.clone(),
                target_label: cfg.target_label.clone(),
                replacement: String::new(),
                modulus: cfg.modulus,
                regex: None,
                metric_matcher: None,
            })
        }
        RelabelAction::Labelmap => {
            let re = compile_anchored_regex(&cfg.regex).with_context(|| ctx.clone())?;
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: Vec::new(),
                separator: String::new(),
                target_label: String::new(),
                replacement: cfg.replacement.clone(),
                modulus: 0,
                regex: Some(re),
                metric_matcher: None,
            })
        }
        RelabelAction::Labeldrop | RelabelAction::Labelkeep => {
            let re = compile_anchored_regex(&cfg.regex).with_context(|| ctx.clone())?;
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: Vec::new(),
                separator: String::new(),
                target_label: String::new(),
                replacement: String::new(),
                modulus: 0,
                regex: Some(re),
                metric_matcher: None,
            })
        }
        RelabelAction::Lowercase | RelabelAction::Uppercase => {
            ensure!(
                !cfg.target_label.is_empty(),
                "{ctx}: target_label is required for lowercase/uppercase"
            );
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: cfg.source_labels.clone(),
                separator: cfg.separator.clone(),
                target_label: cfg.target_label.clone(),
                replacement: String::new(),
                modulus: 0,
                regex: None,
                metric_matcher: None,
            })
        }
        RelabelAction::Keepequal | RelabelAction::Dropequal => {
            ensure!(
                !cfg.target_label.is_empty(),
                "{ctx}: target_label is required for keepequal/dropequal"
            );
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: cfg.source_labels.clone(),
                separator: cfg.separator.clone(),
                target_label: cfg.target_label.clone(),
                replacement: String::new(),
                modulus: 0,
                regex: None,
                metric_matcher: None,
            })
        }
        RelabelAction::KeepMetrics | RelabelAction::DropMetrics => {
            let matcher = MetricMatcher::compile(&cfg.regex).with_context(|| ctx.clone())?;
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: Vec::new(),
                separator: String::new(),
                target_label: String::new(),
                replacement: String::new(),
                modulus: 0,
                regex: None,
                metric_matcher: Some(matcher),
            })
        }
        RelabelAction::KeepIfEqual | RelabelAction::DropIfEqual => {
            ensure!(
                cfg.source_labels.len() >= 2,
                "{ctx}: source_labels must contain at least 2 labels"
            );
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: cfg.source_labels.clone(),
                separator: String::new(),
                target_label: String::new(),
                replacement: String::new(),
                modulus: 0,
                regex: None,
                metric_matcher: None,
            })
        }
    }
}

struct RuleOutcome {
    matched: bool,
    dropped: bool,
}

fn join_source_labels<'a>(
    labels: &[Label],
    source_labels: &[String],
    separator: &str,
    scratch: &'a mut String,
) -> &'a str {
    scratch.clear();
    for (i, name) in source_labels.iter().enumerate() {
        if i > 0 {
            scratch.push_str(separator);
        }
        if let Some(v) = get_label(labels, name) {
            scratch.push_str(v);
        }
    }
    scratch.as_str()
}

fn apply_rule(rule: &CompiledRule, labels: &mut Vec<Label>, scratch: &mut String) -> RuleOutcome {
    match rule.action {
        RelabelAction::Replace => {
            let val = join_source_labels(labels, &rule.source_labels, &rule.separator, scratch);
            let Some(re) = rule.regex.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                };
            };
            let Some(caps) = re.captures(val) else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                };
            };
            let target = expand_template(&rule.target_label, &caps);
            if target.is_empty() {
                return RuleOutcome {
                    matched: true,
                    dropped: false,
                };
            }
            let replaced = expand_template(&rule.replacement, &caps);
            if replaced.is_empty() {
                remove_label(labels, &target);
            } else {
                set_label(labels, target, replaced);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
            }
        }
        RelabelAction::Keep => {
            let val = join_source_labels(labels, &rule.source_labels, &rule.separator, scratch);
            let matched = rule.regex.as_ref().is_some_and(|re| re.is_match(val));
            RuleOutcome {
                matched,
                dropped: !matched,
            }
        }
        RelabelAction::Drop => {
            let val = join_source_labels(labels, &rule.source_labels, &rule.separator, scratch);
            let matched = rule.regex.as_ref().is_some_and(|re| re.is_match(val));
            RuleOutcome {
                matched,
                dropped: matched,
            }
        }
        RelabelAction::Hashmod => {
            let val = join_source_labels(labels, &rule.source_labels, &rule.separator, scratch);
            let digest = md5_sum(val.as_bytes());
            let tail = u64::from_be_bytes([
                digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14],
                digest[15],
            ]);
            let bucket = tail % rule.modulus;
            set_label(labels, rule.target_label.as_str(), bucket.to_string());
            RuleOutcome {
                matched: true,
                dropped: false,
            }
        }
        RelabelAction::Labelmap => {
            let Some(re) = rule.regex.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                };
            };
            let mut additions: SmallVec<[Label; 4]> = SmallVec::new();
            for l in labels.iter() {
                if let Some(caps) = re.captures(&l.name) {
                    let new_name = expand_template(&rule.replacement, &caps);
                    if !new_name.is_empty() && !l.value.is_empty() {
                        additions.push(Label::new(new_name, l.value.clone()));
                    }
                }
            }
            let matched = !additions.is_empty();
            for add in additions {
                set_label(labels, add.name, add.value);
            }
            RuleOutcome {
                matched,
                dropped: false,
            }
        }
        RelabelAction::Labeldrop => {
            let Some(re) = rule.regex.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                };
            };
            let before = labels.len();
            labels.retain(|l| !re.is_match(&l.name));
            RuleOutcome {
                matched: labels.len() != before,
                dropped: false,
            }
        }
        RelabelAction::Labelkeep => {
            let Some(re) = rule.regex.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                };
            };
            let before = labels.len();
            labels.retain(|l| re.is_match(&l.name));
            RuleOutcome {
                matched: labels.len() != before,
                dropped: false,
            }
        }
        RelabelAction::Lowercase => {
            let val = join_source_labels(labels, &rule.source_labels, &rule.separator, scratch);
            let lowered = val.to_lowercase();
            if lowered.is_empty() {
                remove_label(labels, &rule.target_label);
            } else {
                set_label(labels, rule.target_label.as_str(), lowered);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
            }
        }
        RelabelAction::Uppercase => {
            let val = join_source_labels(labels, &rule.source_labels, &rule.separator, scratch);
            let upper = val.to_uppercase();
            if upper.is_empty() {
                remove_label(labels, &rule.target_label);
            } else {
                set_label(labels, rule.target_label.as_str(), upper);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
            }
        }
        RelabelAction::Keepequal => {
            let val = join_source_labels(labels, &rule.source_labels, &rule.separator, scratch);
            let target_val = get_label(labels, &rule.target_label).unwrap_or("");
            let eq = val == target_val;
            RuleOutcome {
                matched: eq,
                dropped: !eq,
            }
        }
        RelabelAction::Dropequal => {
            let val = join_source_labels(labels, &rule.source_labels, &rule.separator, scratch);
            let target_val = get_label(labels, &rule.target_label).unwrap_or("");
            let eq = val == target_val;
            RuleOutcome {
                matched: eq,
                dropped: eq,
            }
        }
        RelabelAction::KeepMetrics => {
            let name = metric_name(labels).unwrap_or("");
            let matched = rule
                .metric_matcher
                .as_ref()
                .is_some_and(|m| m.is_match(name));
            RuleOutcome {
                matched,
                dropped: !matched,
            }
        }
        RelabelAction::DropMetrics => {
            let name = metric_name(labels).unwrap_or("");
            let matched = rule
                .metric_matcher
                .as_ref()
                .is_some_and(|m| m.is_match(name));
            RuleOutcome {
                matched,
                dropped: matched,
            }
        }
        RelabelAction::KeepIfEqual => {
            let all_eq = all_source_labels_equal(labels, &rule.source_labels);
            RuleOutcome {
                matched: all_eq,
                dropped: !all_eq,
            }
        }
        RelabelAction::DropIfEqual => {
            let all_eq = all_source_labels_equal(labels, &rule.source_labels);
            RuleOutcome {
                matched: all_eq,
                dropped: all_eq,
            }
        }
    }
}

fn all_source_labels_equal(labels: &[Label], source_labels: &[String]) -> bool {
    let Some((first, rest)) = source_labels.split_first() else {
        return false;
    };
    let expected = get_label(labels, first).unwrap_or("");
    rest.iter()
        .all(|name| get_label(labels, name).unwrap_or("") == expected)
}

/// Prometheus/Go-compatible replacement template expander (`$$`, `$1`, `${1}`, `$name`, `${name}`).
pub fn expand_template(template: &str, caps: &Captures<'_>) -> String {
    if !template.contains('$') {
        return template.to_owned();
    }
    let bytes = template.as_bytes();
    let mut out = String::with_capacity(template.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'$' {
            // Copy UTF-8 character safely.
            let ch = template[i..].chars().next().unwrap_or('\0');
            out.push(ch);
            i += ch.len_utf8();
            continue;
        }
        if i + 1 >= bytes.len() {
            out.push('$');
            break;
        }
        let next = bytes[i + 1];
        if next == b'$' {
            out.push('$');
            i += 2;
            continue;
        }
        if next == b'{' {
            if let Some(close_rel) = template[i + 2..].find('}') {
                let token = &template[i + 2..i + 2 + close_rel];
                append_capture(&mut out, token, caps);
                i = i + 2 + close_rel + 1;
                continue;
            }
            out.push('$');
            i += 1;
            continue;
        }
        if next.is_ascii_alphanumeric() || next == b'_' {
            let start = i + 1;
            let mut end = start + 1;
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            let token = &template[start..end];
            append_capture(&mut out, token, caps);
            i = end;
            continue;
        }
        out.push('$');
        i += 1;
    }
    out
}

fn append_capture(out: &mut String, token: &str, caps: &Captures<'_>) {
    if let Ok(idx) = token.parse::<usize>() {
        if let Some(m) = caps.get(idx) {
            out.push_str(m.as_str());
        }
    } else if let Some(m) = caps.name(token) {
        out.push_str(m.as_str());
    }
}

/// Pure-Rust RFC 1321 MD5 used exclusively for Prometheus `hashmod` parity (not cryptographic).
fn md5_sum(data: &[u8]) -> [u8; 16] {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    const K: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while padded.len() % 64 != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_le_bytes());

    let mut a0: u32 = 0x6745_2301;
    let mut b0: u32 = 0xefcd_ab89;
    let mut c0: u32 = 0x98ba_dcfe;
    let mut d0: u32 = 0x1032_5476;

    for chunk in padded.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for (i, word) in m.iter_mut().enumerate() {
            *word = u32::from_le_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let f = f.wrapping_add(a).wrapping_add(K[i]).wrapping_add(m[g]);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(f.rotate_left(S[i]));
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }

    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use zm_core::prop::Rng;

    fn mk_labels(pairs: &[(&str, &str)]) -> Vec<Label> {
        pairs.iter().map(|(k, v)| Label::new(*k, *v)).collect()
    }

    #[test]
    fn md5_rfc1321_vectors() {
        let hex = |b: [u8; 16]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        assert_eq!(hex(md5_sum(b"")), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(hex(md5_sum(b"abc")), "900150983cd24fb0d6963f7d28e17f72");
        assert_eq!(
            hex(md5_sum(b"message digest")),
            "f96b697d7cb7938d525a2f31aaf161d0"
        );
    }

    #[test]
    fn all_15_relabel_actions_and_trace() {
        // 1. replace (with named capture, ${1}, separator, and target_label expansion)
        let r = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::Replace,
            source_labels: vec!["host".into(), "port".into()],
            separator: ":".into(),
            regex: "(?P<h>[^:]+):([0-9]+)".into(),
            target_label: "endpoint_${2}".into(),
            replacement: "${h}/$2/$$".into(),
            ..Default::default()
        }])
        .unwrap();
        let mut ls = mk_labels(&[("__name__", "up"), ("host", "web1"), ("port", "8080")]);
        assert!(r.apply(&mut ls));
        assert_eq!(get_label(&ls, "endpoint_8080"), Some("web1/8080/$"));

        // 2. keep & 3. drop
        let keep = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::Keep,
            source_labels: vec!["env".into()],
            regex: "prod|staging".into(),
            ..Default::default()
        }])
        .unwrap();
        assert!(keep.apply(&mut mk_labels(&[("__name__", "up"), ("env", "prod")])));
        assert!(!keep.apply(&mut mk_labels(&[("__name__", "up"), ("env", "dev")])));

        let drop = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::Drop,
            source_labels: vec!["env".into()],
            regex: "dev".into(),
            ..Default::default()
        }])
        .unwrap();
        assert!(!drop.apply(&mut mk_labels(&[("__name__", "up"), ("env", "dev")])));
        assert!(drop.apply(&mut mk_labels(&[("__name__", "up"), ("env", "prod")])));

        // 4. hashmod
        let hm = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::Hashmod,
            source_labels: vec!["__address__".into()],
            target_label: "__tmp_hash".into(),
            modulus: 16,
            ..Default::default()
        }])
        .unwrap();
        let mut ls = mk_labels(&[("__name__", "up"), ("__address__", "10.0.0.1:9100")]);
        assert!(hm.apply(&mut ls));
        let shard: u64 = get_label(&ls, "__tmp_hash").unwrap().parse().unwrap();
        assert!(shard < 16);

        // 5. labelmap, 6. labeldrop, 7. labelkeep
        let lm = CompiledRelabelConfig::compile(&[
            RelabelConfig {
                action: RelabelAction::Labelmap,
                regex: "__meta_k8s_label_(.+)".into(),
                replacement: "k8s_$1".into(),
                ..Default::default()
            },
            RelabelConfig {
                action: RelabelAction::Labeldrop,
                regex: "__meta_.*".into(),
                ..Default::default()
            },
            RelabelConfig {
                action: RelabelAction::Labelkeep,
                regex: "__name__|k8s_.*".into(),
                ..Default::default()
            },
        ])
        .unwrap();
        let mut ls = mk_labels(&[
            ("__name__", "up"),
            ("__meta_k8s_label_app", "payments"),
            ("extra", "gone"),
        ]);
        assert!(lm.apply(&mut ls));
        assert_eq!(get_label(&ls, "k8s_app"), Some("payments"));
        assert_eq!(get_label(&ls, "__meta_k8s_label_app"), None);
        assert_eq!(get_label(&ls, "extra"), None);

        // 8. lowercase & 9. uppercase
        let case = CompiledRelabelConfig::compile(&[
            RelabelConfig {
                action: RelabelAction::Lowercase,
                source_labels: vec!["Region".into()],
                target_label: "region_lc".into(),
                ..Default::default()
            },
            RelabelConfig {
                action: RelabelAction::Uppercase,
                source_labels: vec!["Region".into()],
                target_label: "region_uc".into(),
                ..Default::default()
            },
        ])
        .unwrap();
        let mut ls = mk_labels(&[("__name__", "up"), ("Region", "Us-East")]);
        assert!(case.apply(&mut ls));
        assert_eq!(get_label(&ls, "region_lc"), Some("us-east"));
        assert_eq!(get_label(&ls, "region_uc"), Some("US-EAST"));

        // 10. keepequal & 11. dropequal
        let ke = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::Keepequal,
            source_labels: vec!["a".into()],
            target_label: "b".into(),
            ..Default::default()
        }])
        .unwrap();
        assert!(ke.apply(&mut mk_labels(&[("__name__", "m"), ("a", "x"), ("b", "x")])));
        assert!(!ke.apply(&mut mk_labels(&[("__name__", "m"), ("a", "x"), ("b", "y")])));

        let de = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::Dropequal,
            source_labels: vec!["a".into()],
            target_label: "b".into(),
            ..Default::default()
        }])
        .unwrap();
        assert!(!de.apply(&mut mk_labels(&[("__name__", "m"), ("a", "x"), ("b", "x")])));
        assert!(de.apply(&mut mk_labels(&[("__name__", "m"), ("a", "x"), ("b", "y")])));

        // 12. keep_metrics & 13. drop_metrics (O(1) exact set + regex fallback)
        let km = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::KeepMetrics,
            regex: "up|http_requests_total".into(),
            ..Default::default()
        }])
        .unwrap();
        assert!(km.apply(&mut mk_labels(&[("__name__", "up")])));
        assert!(km.apply(&mut mk_labels(&[("__name__", "http_requests_total")])));
        assert!(!km.apply(&mut mk_labels(&[("__name__", "go_goroutines")])));

        let dm = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::DropMetrics,
            regex: "go_.*".into(),
            ..Default::default()
        }])
        .unwrap();
        assert!(!dm.apply(&mut mk_labels(&[("__name__", "go_info")])));
        assert!(dm.apply(&mut mk_labels(&[("__name__", "up")])));

        // 14. keep_if_equal & 15. drop_if_equal
        let kie = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::KeepIfEqual,
            source_labels: vec!["x".into(), "y".into(), "z".into()],
            ..Default::default()
        }])
        .unwrap();
        assert!(kie.apply(&mut mk_labels(&[
            ("__name__", "m"),
            ("x", "1"),
            ("y", "1"),
            ("z", "1")
        ])));
        assert!(!kie.apply(&mut mk_labels(&[
            ("__name__", "m"),
            ("x", "1"),
            ("y", "2"),
            ("z", "1")
        ])));

        let die = CompiledRelabelConfig::compile(&[RelabelConfig {
            action: RelabelAction::DropIfEqual,
            source_labels: vec!["x".into(), "y".into()],
            ..Default::default()
        }])
        .unwrap();
        assert!(!die.apply(&mut mk_labels(&[("__name__", "m"), ("x", "1"), ("y", "1")])));
        assert!(die.apply(&mut mk_labels(&[("__name__", "m"), ("x", "1"), ("y", "2")])));

        // Step-by-step trace captures intermediate mutations and drop step.
        let pipeline = CompiledRelabelConfig::compile(&[
            RelabelConfig {
                action: RelabelAction::Uppercase,
                source_labels: vec!["env".into()],
                target_label: "env".into(),
                ..Default::default()
            },
            RelabelConfig {
                action: RelabelAction::Drop,
                source_labels: vec!["env".into()],
                regex: "DEV".into(),
                ..Default::default()
            },
        ])
        .unwrap();
        let trace = pipeline.apply_with_trace(mk_labels(&[("__name__", "up"), ("env", "dev")]));
        assert!(trace.dropped);
        assert_eq!(trace.dropped_at_step, Some(1));
        assert_eq!(trace.steps.len(), 2);
        assert!(trace.steps[0].changed);
        assert_eq!(get_label(&trace.steps[0].after, "env"), Some("DEV"));
        assert!(trace.steps[1].dropped);
    }

    #[test]
    fn prop_relabel_apply_matches_trace_output() {
        let rules = vec![
            RelabelConfig {
                action: RelabelAction::Lowercase,
                source_labels: vec!["env".into()],
                target_label: "env_lc".into(),
                ..Default::default()
            },
            RelabelConfig {
                action: RelabelAction::Hashmod,
                source_labels: vec!["__name__".into(), "host".into()],
                target_label: "shard".into(),
                modulus: 4,
                ..Default::default()
            },
            RelabelConfig {
                action: RelabelAction::Drop,
                source_labels: vec!["shard".into()],
                regex: "3".into(),
                ..Default::default()
            },
        ];
        let compiled = CompiledRelabelConfig::compile(&rules).unwrap();
        let mut rng = Rng::new(Rng::seed_for("relabel_apply_vs_trace"));
        for _ in 0..100 {
            let input: Vec<Label> = rng
                .label_set(5)
                .into_iter()
                .map(|(k, v)| Label::new(k, v))
                .collect();
            let mut fast = input.clone();
            let kept = compiled.apply(&mut fast);
            let trace = compiled.apply_with_trace(input);
            assert_eq!(kept, !trace.dropped);
            if kept {
                assert_eq!(Some(fast), trace.output);
            } else {
                assert!(trace.output.is_none());
            }
        }
    }
}
