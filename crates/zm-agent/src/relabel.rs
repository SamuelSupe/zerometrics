//! Full Prometheus + VictoriaMetrics Relabeling engine (all 15 actions + step-by-step trace).

use crate::config::{RelabelAction, RelabelConfig};
use crate::model::{
    FlatBatch, FlatLabel, Label, canonicalize_flat_slice, get_label, metric_name, normalize_labels,
    remove_label, set_label_str, slice_in,
};
use anyhow::{Context, Result, ensure};
use hashbrown::{HashMap, HashSet};
use regex::{CaptureLocations, Captures, Regex, RegexBuilder};
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::borrow::Cow;
use std::cell::RefCell;
use std::sync::atomic::{AtomicU64, Ordering};

/// Maximum compiled regex memory budget (10 MiB) to mitigate ReDoS.
pub const MAX_REGEX_SIZE: usize = 10 << 20;

static NEXT_RULE_ID: AtomicU64 = AtomicU64::new(1);

#[inline]
fn next_rule_id() -> u64 {
    NEXT_RULE_ID.fetch_add(1, Ordering::Relaxed)
}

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

fn is_plain_literal(s: &str) -> bool {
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
enum CompiledMatcher {
    MatchAll {
        has_group1: bool,
    },
    MatchNonEmpty {
        has_group1: bool,
    },
    Exact {
        lit: String,
        has_group1: bool,
    },
    ExactSet {
        set: HashSet<String>,
        has_group1: bool,
    },
    Prefix {
        prefix: String,
        require_nonempty: bool,
        has_group1: bool,
    },
    Suffix {
        suffix: String,
        require_nonempty: bool,
        has_group1: bool,
    },
    Regex {
        rule_id: u64,
        re: Regex,
    },
}

enum FastMatch<'a> {
    Fast {
        full: &'a str,
        group1: Option<&'a str>,
    },
    Regex {
        rule_id: u64,
    },
}

impl CompiledMatcher {
    fn compile(pattern: &str) -> Result<Self> {
        if pattern == "(.*)" {
            return Ok(Self::MatchAll { has_group1: true });
        }
        if pattern == ".*" {
            return Ok(Self::MatchAll { has_group1: false });
        }
        if pattern == "(.+)" {
            return Ok(Self::MatchNonEmpty { has_group1: true });
        }
        if pattern == ".+" {
            return Ok(Self::MatchNonEmpty { has_group1: false });
        }
        if is_plain_literal(pattern) {
            return Ok(Self::Exact {
                lit: pattern.to_owned(),
                has_group1: false,
            });
        }
        // Single outer capture group containing literal or literal alternation: `(foo)` or `(a|b|c)`.
        if let Some(inner) = pattern.strip_prefix('(').and_then(|s| s.strip_suffix(')')) {
            if is_plain_literal(inner) {
                return Ok(Self::Exact {
                    lit: inner.to_owned(),
                    has_group1: true,
                });
            }
            if inner.contains('|') && inner.split('|').all(is_plain_literal) {
                let set: HashSet<String> = inner.split('|').map(str::to_owned).collect();
                return Ok(Self::ExactSet {
                    set,
                    has_group1: true,
                });
            }
        }
        // Literal alternation without outer capture group: `a|b|c`.
        if pattern.contains('|') && pattern.split('|').all(is_plain_literal) {
            let set: HashSet<String> = pattern.split('|').map(str::to_owned).collect();
            return Ok(Self::ExactSet {
                set,
                has_group1: false,
            });
        }
        // Prefix patterns: `prefix(.*)`, `prefix(.+)`, `prefix.*`, `prefix.+`.
        if let Some(p) = pattern.strip_suffix("(.*)")
            && !p.is_empty()
            && is_plain_literal(p)
        {
            return Ok(Self::Prefix {
                prefix: p.to_owned(),
                require_nonempty: false,
                has_group1: true,
            });
        }
        if let Some(p) = pattern.strip_suffix("(.+)")
            && !p.is_empty()
            && is_plain_literal(p)
        {
            return Ok(Self::Prefix {
                prefix: p.to_owned(),
                require_nonempty: true,
                has_group1: true,
            });
        }
        if let Some(p) = pattern.strip_suffix(".*")
            && !p.is_empty()
            && is_plain_literal(p)
        {
            return Ok(Self::Prefix {
                prefix: p.to_owned(),
                require_nonempty: false,
                has_group1: false,
            });
        }
        if let Some(p) = pattern.strip_suffix(".+")
            && !p.is_empty()
            && is_plain_literal(p)
        {
            return Ok(Self::Prefix {
                prefix: p.to_owned(),
                require_nonempty: true,
                has_group1: false,
            });
        }
        // Suffix patterns: `(.*)suffix`, `(.+)suffix`, `.*suffix`, `.+suffix`.
        if let Some(s) = pattern.strip_prefix("(.*)")
            && !s.is_empty()
            && is_plain_literal(s)
        {
            return Ok(Self::Suffix {
                suffix: s.to_owned(),
                require_nonempty: false,
                has_group1: true,
            });
        }
        if let Some(s) = pattern.strip_prefix("(.+)")
            && !s.is_empty()
            && is_plain_literal(s)
        {
            return Ok(Self::Suffix {
                suffix: s.to_owned(),
                require_nonempty: true,
                has_group1: true,
            });
        }
        if let Some(s) = pattern.strip_prefix(".*")
            && !s.is_empty()
            && is_plain_literal(s)
        {
            return Ok(Self::Suffix {
                suffix: s.to_owned(),
                require_nonempty: false,
                has_group1: false,
            });
        }
        if let Some(s) = pattern.strip_prefix(".+")
            && !s.is_empty()
            && is_plain_literal(s)
        {
            return Ok(Self::Suffix {
                suffix: s.to_owned(),
                require_nonempty: true,
                has_group1: false,
            });
        }

        Ok(Self::Regex {
            rule_id: next_rule_id(),
            re: compile_anchored_regex(pattern)?,
        })
    }

    #[inline]
    fn is_match(&self, text: &str) -> bool {
        match self {
            Self::MatchAll { .. } => true,
            Self::MatchNonEmpty { .. } => !text.is_empty(),
            Self::Exact { lit, .. } => text == lit,
            Self::ExactSet { set, .. } => set.contains(text),
            Self::Prefix {
                prefix,
                require_nonempty,
                ..
            } => text
                .strip_prefix(prefix.as_str())
                .is_some_and(|rest| !*require_nonempty || !rest.is_empty()),
            Self::Suffix {
                suffix,
                require_nonempty,
                ..
            } => text
                .strip_suffix(suffix.as_str())
                .is_some_and(|rest| !*require_nonempty || !rest.is_empty()),
            Self::Regex { re, .. } => re.is_match(text),
        }
    }

    #[inline]
    fn match_captures<'a>(
        &self,
        text: &'a str,
        scratch: &mut RelabelScratch,
    ) -> Option<FastMatch<'a>> {
        match self {
            Self::MatchAll { has_group1 } => Some(FastMatch::Fast {
                full: text,
                group1: (*has_group1).then_some(text),
            }),
            Self::MatchNonEmpty { has_group1 } => {
                if text.is_empty() {
                    None
                } else {
                    Some(FastMatch::Fast {
                        full: text,
                        group1: (*has_group1).then_some(text),
                    })
                }
            }
            Self::Exact { lit, has_group1 } => {
                if text == lit {
                    Some(FastMatch::Fast {
                        full: text,
                        group1: (*has_group1).then_some(text),
                    })
                } else {
                    None
                }
            }
            Self::ExactSet { set, has_group1 } => {
                if set.contains(text) {
                    Some(FastMatch::Fast {
                        full: text,
                        group1: (*has_group1).then_some(text),
                    })
                } else {
                    None
                }
            }
            Self::Prefix {
                prefix,
                require_nonempty,
                has_group1,
            } => {
                let rest = text.strip_prefix(prefix.as_str())?;
                if *require_nonempty && rest.is_empty() {
                    return None;
                }
                Some(FastMatch::Fast {
                    full: text,
                    group1: (*has_group1).then_some(rest),
                })
            }
            Self::Suffix {
                suffix,
                require_nonempty,
                has_group1,
            } => {
                let rest = text.strip_suffix(suffix.as_str())?;
                if *require_nonempty && rest.is_empty() {
                    return None;
                }
                Some(FastMatch::Fast {
                    full: text,
                    group1: (*has_group1).then_some(rest),
                })
            }
            Self::Regex { rule_id, re } => {
                let locs = scratch.capture_locations(*rule_id, re);
                re.captures_read(locs, text)?;
                Some(FastMatch::Regex { rule_id: *rule_id })
            }
        }
    }

    fn resolve_group_name(&self, name: &str) -> Option<usize> {
        match self {
            Self::Regex { re, .. } => re
                .capture_names()
                .enumerate()
                .find_map(|(i, n)| (n == Some(name)).then_some(i)),
            _ => None,
        }
    }
}

#[derive(Debug, Clone)]
enum TemplatePart {
    Literal(String),
    GroupIdx(usize),
    Missing,
}

#[derive(Debug, Clone)]
enum CompiledTemplate {
    Literal(String),
    Group1,
    Parts(Vec<TemplatePart>),
}

impl CompiledTemplate {
    fn compile(template: &str, matcher: &CompiledMatcher) -> Self {
        if !template.contains('$') {
            return Self::Literal(template.to_owned());
        }
        if template == "$1" || template == "${1}" {
            return Self::Group1;
        }
        let bytes = template.as_bytes();
        let mut parts: Vec<TemplatePart> = Vec::new();
        let mut lit = String::new();
        let mut i = 0usize;

        let flush_lit = |lit: &mut String, parts: &mut Vec<TemplatePart>| {
            if !lit.is_empty() {
                parts.push(TemplatePart::Literal(std::mem::take(lit)));
            }
        };

        while i < bytes.len() {
            if bytes[i] != b'$' {
                let ch = template[i..].chars().next().unwrap_or('\0');
                lit.push(ch);
                i += ch.len_utf8();
                continue;
            }
            if i + 1 >= bytes.len() {
                lit.push('$');
                break;
            }
            let next = bytes[i + 1];
            if next == b'$' {
                lit.push('$');
                i += 2;
                continue;
            }
            if next == b'{' {
                if let Some(close_rel) = template[i + 2..].find('}') {
                    let token = &template[i + 2..i + 2 + close_rel];
                    flush_lit(&mut lit, &mut parts);
                    parts.push(resolve_token(token, matcher));
                    i = i + 2 + close_rel + 1;
                    continue;
                }
                lit.push('$');
                i += 1;
                continue;
            }
            if next.is_ascii_alphanumeric() || next == b'_' {
                let start = i + 1;
                let mut end = start + 1;
                while end < bytes.len()
                    && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_')
                {
                    end += 1;
                }
                let token = &template[start..end];
                flush_lit(&mut lit, &mut parts);
                parts.push(resolve_token(token, matcher));
                i = end;
                continue;
            }
            lit.push('$');
            i += 1;
        }
        flush_lit(&mut lit, &mut parts);

        if parts.is_empty() {
            Self::Literal(String::new())
        } else if parts.len() == 1 {
            match &parts[0] {
                TemplatePart::Literal(s) => Self::Literal(s.clone()),
                TemplatePart::GroupIdx(1) => Self::Group1,
                _ => Self::Parts(parts),
            }
        } else {
            Self::Parts(parts)
        }
    }

    #[inline]
    fn is_literal(&self) -> bool {
        matches!(self, Self::Literal(_))
    }

    #[inline]
    fn expand_into_buf(
        &self,
        matched: &FastMatch<'_>,
        text: &str,
        locs_map: &HashMap<u64, CaptureLocations>,
        out: &mut String,
    ) {
        out.clear();
        match self {
            Self::Literal(s) => out.push_str(s),
            Self::Group1 => match matched {
                FastMatch::Fast { group1, .. } => {
                    if let Some(g1) = group1 {
                        out.push_str(g1);
                    }
                }
                FastMatch::Regex { rule_id } => {
                    if let Some(sub) = locs_map
                        .get(rule_id)
                        .and_then(|l| l.get(1))
                        .and_then(|(s, e)| text.get(s..e))
                    {
                        out.push_str(sub);
                    }
                }
            },
            Self::Parts(parts) => {
                for p in parts {
                    match p {
                        TemplatePart::Literal(s) => out.push_str(s),
                        TemplatePart::GroupIdx(idx) => match matched {
                            FastMatch::Fast { full, group1 } => {
                                if *idx == 0 {
                                    out.push_str(full);
                                } else if *idx == 1
                                    && let Some(g1) = group1
                                {
                                    out.push_str(g1);
                                }
                            }
                            FastMatch::Regex { rule_id } => {
                                if let Some(locs) = locs_map.get(rule_id)
                                    && let Some((s, e)) = locs.get(*idx)
                                    && let Some(sub) = text.get(s..e)
                                {
                                    out.push_str(sub);
                                }
                            }
                        },
                        TemplatePart::Missing => {}
                    }
                }
            }
        }
    }

    #[inline]
    fn expand_into<'a>(
        &'a self,
        matched: &FastMatch<'a>,
        text: &'a str,
        locs_map: &HashMap<u64, CaptureLocations>,
        out: &'a mut String,
    ) -> &'a str {
        match self {
            Self::Literal(s) => s.as_str(),
            Self::Group1 => match matched {
                FastMatch::Fast { group1, .. } => group1.unwrap_or(""),
                FastMatch::Regex { rule_id } => locs_map
                    .get(rule_id)
                    .and_then(|l| l.get(1))
                    .and_then(|(s, e)| text.get(s..e))
                    .unwrap_or(""),
            },
            Self::Parts(_) => {
                self.expand_into_buf(matched, text, locs_map, out);
                out.as_str()
            }
        }
    }
}

fn resolve_token(token: &str, matcher: &CompiledMatcher) -> TemplatePart {
    if let Ok(idx) = token.parse::<usize>() {
        TemplatePart::GroupIdx(idx)
    } else if let Some(idx) = matcher.resolve_group_name(token) {
        TemplatePart::GroupIdx(idx)
    } else {
        TemplatePart::Missing
    }
}

const MAX_CACHED_CAPTURE_LOCS: usize = 256;

#[derive(Default)]
struct RelabelScratch {
    join_buf: String,
    target_buf: String,
    repl_buf: String,
    case_buf: String,
    locs: HashMap<u64, CaptureLocations>,
}

impl RelabelScratch {
    #[inline]
    fn capture_locations(&mut self, rule_id: u64, re: &Regex) -> &mut CaptureLocations {
        if self.locs.len() >= MAX_CACHED_CAPTURE_LOCS && !self.locs.contains_key(&rule_id) {
            self.locs.clear();
        }
        self.locs
            .entry(rule_id)
            .or_insert_with(|| re.capture_locations())
    }
}

thread_local! {
    static RELABEL_SCRATCH: RefCell<RelabelScratch> = RefCell::new(RelabelScratch::default());
}

#[derive(Debug, Clone)]
struct CompiledRule {
    action: RelabelAction,
    source_labels: Vec<String>,
    separator: String,
    target_label: String,
    target_template: Option<CompiledTemplate>,
    replacement_template: Option<CompiledTemplate>,
    modulus: u64,
    matcher: Option<CompiledMatcher>,
}

/// Pre-compiled relabel pipeline ready for fast low-allocation execution.
#[derive(Debug, Clone, Default)]
pub struct CompiledRelabelConfig {
    rules: Vec<CompiledRule>,
    is_filter_only: bool,
}

impl CompiledRelabelConfig {
    /// Compile and strictly validate a sequence of [`RelabelConfig`] rules.
    pub fn compile(configs: &[RelabelConfig]) -> Result<Self> {
        let mut rules = Vec::with_capacity(configs.len());
        let mut is_filter_only = true;
        for (idx, cfg) in configs.iter().enumerate() {
            let rule = compile_rule(idx, cfg)?;
            if !matches!(
                rule.action,
                RelabelAction::Keep
                    | RelabelAction::Drop
                    | RelabelAction::Keepequal
                    | RelabelAction::Dropequal
                    | RelabelAction::KeepMetrics
                    | RelabelAction::DropMetrics
                    | RelabelAction::KeepIfEqual
                    | RelabelAction::DropIfEqual
            ) {
                is_filter_only = false;
            }
            rules.push(rule);
        }
        Ok(Self {
            rules,
            is_filter_only,
        })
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
        RELABEL_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            for rule in &self.rules {
                let outcome = apply_rule(rule, labels, &mut scratch);
                if outcome.dropped {
                    labels.clear();
                    return false;
                }
            }
            normalize_labels(labels);
            !labels.is_empty()
        })
    }

    /// Apply all compiled relabel rules directly on a [`FlatBatch`] with ~0 heap allocations
    /// per sample, returning the number of dropped samples.
    pub fn apply_flat(&self, flat: &mut FlatBatch) -> usize {
        if self.rules.is_empty() || flat.is_empty() {
            return 0;
        }
        RELABEL_SCRATCH.with(|cell| {
            let mut scratch = cell.borrow_mut();
            if self.is_filter_only {
                let before = flat.samples.len();
                let bytes = &flat.bytes;
                let labels = &flat.labels;
                flat.samples.retain(|s| {
                    let start = s.label_start as usize;
                    let end = start.saturating_add(s.label_len as usize);
                    let ls = labels.get(start..end).unwrap_or(&[]);
                    for rule in &self.rules {
                        if eval_filter_rule_flat(rule, bytes, ls, &mut scratch).dropped {
                            return false;
                        }
                    }
                    true
                });
                return before - flat.samples.len();
            }

            let old_labels = std::mem::take(&mut flat.labels);
            let old_samples = std::mem::take(&mut flat.samples);
            let mut new_labels = Vec::with_capacity(old_labels.len());
            let mut new_samples = Vec::with_capacity(old_samples.len());
            let mut work: SmallVec<[FlatLabel; 16]> = SmallVec::new();
            let mut dropped = 0usize;

            for mut s in old_samples {
                let start = s.label_start as usize;
                let end = start.saturating_add(s.label_len as usize);
                let slice = old_labels.get(start..end).unwrap_or(&[]);
                work.clear();
                work.extend_from_slice(slice);

                let mut keep = true;
                let mut mutated = false;
                for rule in &self.rules {
                    let outcome = apply_rule_flat(rule, &mut flat.bytes, &mut work, &mut scratch);
                    if outcome.mutated {
                        mutated = true;
                    }
                    if outcome.dropped {
                        keep = false;
                        break;
                    }
                }
                if !keep {
                    dropped += 1;
                    continue;
                }
                let kept_len = canonicalize_flat_slice(&flat.bytes, &mut work);
                if kept_len == 0 {
                    dropped += 1;
                    continue;
                }
                let new_start = new_labels.len();
                new_labels.extend_from_slice(&work[..kept_len]);
                s.label_start = new_start as u32;
                s.label_len = kept_len as u32;
                if mutated {
                    s.cached_fp = 0;
                }
                new_samples.push(s);
            }

            flat.labels = new_labels;
            flat.samples = new_samples;
            dropped
        })
    }

    /// Apply all compiled relabel rules and return a full step-by-step trace for `/relabel-debug`.
    pub fn apply_with_trace(&self, mut labels: Vec<Label>) -> RelabelTrace {
        normalize_labels(&mut labels);
        let input = labels.clone();
        let mut steps = Vec::with_capacity(self.rules.len());
        let mut scratch = RelabelScratch::default();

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
            let matcher = CompiledMatcher::compile(&cfg.regex).with_context(|| ctx.clone())?;
            let target_template = CompiledTemplate::compile(&cfg.target_label, &matcher);
            let replacement_template = CompiledTemplate::compile(&cfg.replacement, &matcher);
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: cfg.source_labels.clone(),
                separator: cfg.separator.clone(),
                target_label: cfg.target_label.clone(),
                target_template: Some(target_template),
                replacement_template: Some(replacement_template),
                modulus: 0,
                matcher: Some(matcher),
            })
        }
        RelabelAction::Keep | RelabelAction::Drop => {
            let matcher = CompiledMatcher::compile(&cfg.regex).with_context(|| ctx.clone())?;
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: cfg.source_labels.clone(),
                separator: cfg.separator.clone(),
                target_label: String::new(),
                target_template: None,
                replacement_template: None,
                modulus: 0,
                matcher: Some(matcher),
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
                target_template: None,
                replacement_template: None,
                modulus: cfg.modulus,
                matcher: None,
            })
        }
        RelabelAction::Labelmap => {
            let matcher = CompiledMatcher::compile(&cfg.regex).with_context(|| ctx.clone())?;
            let replacement_template = CompiledTemplate::compile(&cfg.replacement, &matcher);
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: Vec::new(),
                separator: String::new(),
                target_label: String::new(),
                target_template: None,
                replacement_template: Some(replacement_template),
                modulus: 0,
                matcher: Some(matcher),
            })
        }
        RelabelAction::Labeldrop | RelabelAction::Labelkeep => {
            let matcher = CompiledMatcher::compile(&cfg.regex).with_context(|| ctx.clone())?;
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: Vec::new(),
                separator: String::new(),
                target_label: String::new(),
                target_template: None,
                replacement_template: None,
                modulus: 0,
                matcher: Some(matcher),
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
                target_template: None,
                replacement_template: None,
                modulus: 0,
                matcher: None,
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
                target_template: None,
                replacement_template: None,
                modulus: 0,
                matcher: None,
            })
        }
        RelabelAction::KeepMetrics | RelabelAction::DropMetrics => {
            let matcher = CompiledMatcher::compile(&cfg.regex).with_context(|| ctx.clone())?;
            Ok(CompiledRule {
                action: cfg.action,
                source_labels: Vec::new(),
                separator: String::new(),
                target_label: String::new(),
                target_template: None,
                replacement_template: None,
                modulus: 0,
                matcher: Some(matcher),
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
                target_template: None,
                replacement_template: None,
                modulus: 0,
                matcher: None,
            })
        }
    }
}

struct RuleOutcome {
    matched: bool,
    dropped: bool,
    mutated: bool,
}

/// Zero-copy single-source-label borrow; only writes into `join_buf` for 2+ source labels.
#[inline]
fn join_source_labels_cow<'a>(
    labels: &'a [Label],
    source_labels: &[String],
    separator: &str,
    join_buf: &'a mut String,
) -> Cow<'a, str> {
    match source_labels {
        [] => Cow::Borrowed(""),
        [single] => Cow::Borrowed(get_label(labels, single).unwrap_or("")),
        _ => {
            join_buf.clear();
            for (i, name) in source_labels.iter().enumerate() {
                if i > 0 {
                    join_buf.push_str(separator);
                }
                if let Some(v) = get_label(labels, name) {
                    join_buf.push_str(v);
                }
            }
            Cow::Borrowed(join_buf.as_str())
        }
    }
}

/// Stack decimal formatter for `u64` (zero heap allocations).
#[inline]
fn format_u64_stack(mut val: u64, buf: &mut [u8; 20]) -> &str {
    if val == 0 {
        buf[19] = b'0';
        return std::str::from_utf8(&buf[19..]).unwrap_or("0");
    }
    let mut pos = buf.len();
    while val > 0 {
        pos -= 1;
        buf[pos] = b'0' + (val % 10) as u8;
        val /= 10;
    }
    std::str::from_utf8(&buf[pos..]).unwrap_or("0")
}

fn apply_rule(
    rule: &CompiledRule,
    labels: &mut Vec<Label>,
    scratch: &mut RelabelScratch,
) -> RuleOutcome {
    match rule.action {
        RelabelAction::Replace => {
            let Some(matcher) = rule.matcher.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let Some(target_tpl) = rule.target_template.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let Some(repl_tpl) = rule.replacement_template.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };

            // Fast zero-alloc path when both target_label and replacement are literals:
            // we only need `matcher.is_match(val)`!
            if let (CompiledTemplate::Literal(target), CompiledTemplate::Literal(replaced)) =
                (target_tpl, repl_tpl)
            {
                let matched = {
                    let val = join_source_labels_cow(
                        labels,
                        &rule.source_labels,
                        &rule.separator,
                        &mut scratch.join_buf,
                    );
                    matcher.is_match(&val)
                };
                if !matched {
                    return RuleOutcome {
                        matched: false,
                        dropped: false,
                        mutated: false,
                    };
                }
                if target.is_empty() {
                    return RuleOutcome {
                        matched: true,
                        dropped: false,
                        mutated: false,
                    };
                }
                if replaced.is_empty() {
                    remove_label(labels, target);
                } else {
                    set_label_str(labels, target, replaced);
                }
                return RuleOutcome {
                    matched: true,
                    dropped: false,
                    mutated: true,
                };
            }

            // Fill `join_buf` or borrow single source label; copy expanded target & replacement
            // into scratch buffers BEFORE mutating `labels` so borrows never conflict.
            let matched_ok = {
                // For 0 or 1 source label we match directly on the borrowed `&str` from `labels`,
                // so `scratch` is free to borrow mutably with zero allocation!
                if rule.source_labels.len() <= 1 {
                    let src_val: &str = match rule.source_labels.as_slice() {
                        [] => "",
                        [single] => get_label(labels, single).unwrap_or(""),
                        _ => "",
                    };
                    let Some(fm) = matcher.match_captures(src_val, scratch) else {
                        return RuleOutcome {
                            matched: false,
                            dropped: false,
                            mutated: false,
                        };
                    };
                    if !target_tpl.is_literal() {
                        target_tpl.expand_into_buf(
                            &fm,
                            src_val,
                            &scratch.locs,
                            &mut scratch.target_buf,
                        );
                    }
                    if !repl_tpl.is_literal() {
                        repl_tpl.expand_into_buf(
                            &fm,
                            src_val,
                            &scratch.locs,
                            &mut scratch.repl_buf,
                        );
                    }
                    true
                } else {
                    scratch.join_buf.clear();
                    for (i, name) in rule.source_labels.iter().enumerate() {
                        if i > 0 {
                            scratch.join_buf.push_str(&rule.separator);
                        }
                        if let Some(v) = get_label(labels, name) {
                            scratch.join_buf.push_str(v);
                        }
                    }
                    let joined = std::mem::take(&mut scratch.join_buf);
                    let res = if let Some(fm) = matcher.match_captures(&joined, scratch) {
                        if !target_tpl.is_literal() {
                            target_tpl.expand_into_buf(
                                &fm,
                                &joined,
                                &scratch.locs,
                                &mut scratch.target_buf,
                            );
                        }
                        if !repl_tpl.is_literal() {
                            repl_tpl.expand_into_buf(
                                &fm,
                                &joined,
                                &scratch.locs,
                                &mut scratch.repl_buf,
                            );
                        }
                        true
                    } else {
                        false
                    };
                    scratch.join_buf = joined;
                    res
                }
            };

            if !matched_ok {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            }

            let target: &str = match target_tpl {
                CompiledTemplate::Literal(s) => s.as_str(),
                _ => scratch.target_buf.as_str(),
            };
            if target.is_empty() {
                return RuleOutcome {
                    matched: true,
                    dropped: false,
                    mutated: false,
                };
            }
            let replaced: &str = match repl_tpl {
                CompiledTemplate::Literal(s) => s.as_str(),
                _ => scratch.repl_buf.as_str(),
            };
            if replaced.is_empty() {
                remove_label(labels, target);
            } else {
                set_label_str(labels, target, replaced);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
                mutated: true,
            }
        }
        RelabelAction::Keep => {
            let val = join_source_labels_cow(
                labels,
                &rule.source_labels,
                &rule.separator,
                &mut scratch.join_buf,
            );
            let matched = rule.matcher.as_ref().is_some_and(|m| m.is_match(&val));
            RuleOutcome {
                matched,
                dropped: !matched,
                mutated: false,
            }
        }
        RelabelAction::Drop => {
            let val = join_source_labels_cow(
                labels,
                &rule.source_labels,
                &rule.separator,
                &mut scratch.join_buf,
            );
            let matched = rule.matcher.as_ref().is_some_and(|m| m.is_match(&val));
            RuleOutcome {
                matched,
                dropped: matched,
                mutated: false,
            }
        }
        RelabelAction::Hashmod => {
            let bucket = {
                let val = join_source_labels_cow(
                    labels,
                    &rule.source_labels,
                    &rule.separator,
                    &mut scratch.join_buf,
                );
                let digest = md5_sum(val.as_bytes());
                let tail = u64::from_be_bytes([
                    digest[8], digest[9], digest[10], digest[11], digest[12], digest[13],
                    digest[14], digest[15],
                ]);
                tail % rule.modulus
            };
            let mut num_buf = [0u8; 20];
            let num_str = format_u64_stack(bucket, &mut num_buf);
            set_label_str(labels, rule.target_label.as_str(), num_str);
            RuleOutcome {
                matched: true,
                dropped: false,
                mutated: true,
            }
        }
        RelabelAction::Labelmap => {
            let Some(matcher) = rule.matcher.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let Some(repl_tpl) = rule.replacement_template.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let mut additions: SmallVec<[Label; 4]> = SmallVec::new();
            for l in labels.iter() {
                if l.value.is_empty() {
                    continue;
                }
                // Gate `Regex` capture extraction with fast `is_match` so 0-match labels avoid
                // capture work entirely!
                if matches!(matcher, CompiledMatcher::Regex { .. }) && !matcher.is_match(&l.name) {
                    continue;
                }
                let Some(fm) = matcher.match_captures(&l.name, scratch) else {
                    continue;
                };
                let new_name =
                    repl_tpl.expand_into(&fm, &l.name, &scratch.locs, &mut scratch.repl_buf);
                if !new_name.is_empty() {
                    additions.push(Label::new(new_name, l.value.clone()));
                }
            }
            let matched = !additions.is_empty();
            for add in additions {
                set_label_str(labels, &add.name, &add.value);
            }
            RuleOutcome {
                matched,
                dropped: false,
                mutated: matched,
            }
        }
        RelabelAction::Labeldrop => {
            let Some(matcher) = rule.matcher.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let before = labels.len();
            labels.retain(|l| !matcher.is_match(&l.name));
            let changed = labels.len() != before;
            RuleOutcome {
                matched: changed,
                dropped: false,
                mutated: changed,
            }
        }
        RelabelAction::Labelkeep => {
            let Some(matcher) = rule.matcher.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let before = labels.len();
            labels.retain(|l| matcher.is_match(&l.name));
            let changed = labels.len() != before;
            RuleOutcome {
                matched: changed,
                dropped: false,
                mutated: changed,
            }
        }
        RelabelAction::Lowercase => {
            scratch.case_buf.clear();
            {
                let val = join_source_labels_cow(
                    labels,
                    &rule.source_labels,
                    &rule.separator,
                    &mut scratch.join_buf,
                );
                if val.is_ascii() {
                    scratch.case_buf.reserve(val.len());
                    for b in val.bytes() {
                        scratch.case_buf.push(b.to_ascii_lowercase() as char);
                    }
                } else {
                    for ch in val.chars() {
                        for lc in ch.to_lowercase() {
                            scratch.case_buf.push(lc);
                        }
                    }
                }
            }
            if scratch.case_buf.is_empty() {
                remove_label(labels, &rule.target_label);
            } else {
                set_label_str(labels, rule.target_label.as_str(), &scratch.case_buf);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
                mutated: true,
            }
        }
        RelabelAction::Uppercase => {
            scratch.case_buf.clear();
            {
                let val = join_source_labels_cow(
                    labels,
                    &rule.source_labels,
                    &rule.separator,
                    &mut scratch.join_buf,
                );
                if val.is_ascii() {
                    scratch.case_buf.reserve(val.len());
                    for b in val.bytes() {
                        scratch.case_buf.push(b.to_ascii_uppercase() as char);
                    }
                } else {
                    for ch in val.chars() {
                        for uc in ch.to_uppercase() {
                            scratch.case_buf.push(uc);
                        }
                    }
                }
            }
            if scratch.case_buf.is_empty() {
                remove_label(labels, &rule.target_label);
            } else {
                set_label_str(labels, rule.target_label.as_str(), &scratch.case_buf);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
                mutated: true,
            }
        }
        RelabelAction::Keepequal => {
            let eq = {
                let val = join_source_labels_cow(
                    labels,
                    &rule.source_labels,
                    &rule.separator,
                    &mut scratch.join_buf,
                );
                let target_val = get_label(labels, &rule.target_label).unwrap_or("");
                val.as_ref() == target_val
            };
            RuleOutcome {
                matched: eq,
                dropped: !eq,
                mutated: false,
            }
        }
        RelabelAction::Dropequal => {
            let eq = {
                let val = join_source_labels_cow(
                    labels,
                    &rule.source_labels,
                    &rule.separator,
                    &mut scratch.join_buf,
                );
                let target_val = get_label(labels, &rule.target_label).unwrap_or("");
                val.as_ref() == target_val
            };
            RuleOutcome {
                matched: eq,
                dropped: eq,
                mutated: false,
            }
        }
        RelabelAction::KeepMetrics => {
            let name = metric_name(labels).unwrap_or("");
            let matched = rule.matcher.as_ref().is_some_and(|m| m.is_match(name));
            RuleOutcome {
                matched,
                dropped: !matched,
                mutated: false,
            }
        }
        RelabelAction::DropMetrics => {
            let name = metric_name(labels).unwrap_or("");
            let matched = rule.matcher.as_ref().is_some_and(|m| m.is_match(name));
            RuleOutcome {
                matched,
                dropped: matched,
                mutated: false,
            }
        }
        RelabelAction::KeepIfEqual => {
            let all_eq = all_source_labels_equal(labels, &rule.source_labels);
            RuleOutcome {
                matched: all_eq,
                dropped: !all_eq,
                mutated: false,
            }
        }
        RelabelAction::DropIfEqual => {
            let all_eq = all_source_labels_equal(labels, &rule.source_labels);
            RuleOutcome {
                matched: all_eq,
                dropped: all_eq,
                mutated: false,
            }
        }
    }
}

#[inline]
fn flat_get_label<'a>(bytes: &'a [u8], labels: &[FlatLabel], name: &str) -> Option<&'a str> {
    let nb = name.as_bytes();
    for l in labels.iter().rev() {
        if slice_in(bytes, l.name_off, l.name_len) == nb {
            let vb = slice_in(bytes, l.val_off, l.val_len);
            if vb.is_empty() {
                return None;
            }
            return std::str::from_utf8(vb).ok();
        }
    }
    None
}

#[inline]
fn flat_join_source_cow<'a>(
    bytes: &'a [u8],
    labels: &[FlatLabel],
    source_labels: &[String],
    separator: &str,
    join_buf: &'a mut String,
) -> Cow<'a, str> {
    match source_labels {
        [] => Cow::Borrowed(""),
        [single] => Cow::Borrowed(flat_get_label(bytes, labels, single).unwrap_or("")),
        _ => {
            join_buf.clear();
            for (i, name) in source_labels.iter().enumerate() {
                if i > 0 {
                    join_buf.push_str(separator);
                }
                if let Some(v) = flat_get_label(bytes, labels, name) {
                    join_buf.push_str(v);
                }
            }
            Cow::Borrowed(join_buf.as_str())
        }
    }
}

#[inline]
fn flat_push_bytes(bytes: &mut Vec<u8>, data: &[u8]) -> Option<(u32, u32)> {
    let off = u32::try_from(bytes.len()).ok()?;
    let len = u32::try_from(data.len()).ok()?;
    off.checked_add(len)?;
    bytes.extend_from_slice(data);
    Some((off, len))
}

#[inline]
fn flat_remove_label(bytes: &[u8], labels: &mut SmallVec<[FlatLabel; 16]>, name: &str) {
    let nb = name.as_bytes();
    labels.retain(|l| slice_in(bytes, l.name_off, l.name_len) != nb);
}

#[inline]
fn flat_set_label_val(
    bytes: &mut Vec<u8>,
    labels: &mut SmallVec<[FlatLabel; 16]>,
    name: &str,
    value: &str,
) {
    if name.is_empty() {
        return;
    }
    if value.is_empty() {
        flat_remove_label(bytes, labels, name);
        return;
    }
    let Some((vo, vl)) = flat_push_bytes(bytes, value.as_bytes()) else {
        return;
    };
    let nb = name.as_bytes();
    let mut updated = false;
    labels.retain_mut(|l| {
        if slice_in(bytes, l.name_off, l.name_len) == nb {
            if !updated {
                l.val_off = vo;
                l.val_len = vl;
                updated = true;
                true
            } else {
                false
            }
        } else {
            true
        }
    });
    if !updated && let Some((no, nl)) = flat_push_bytes(bytes, nb) {
        labels.push(FlatLabel {
            name_off: no,
            name_len: nl,
            val_off: vo,
            val_len: vl,
        });
    }
}

#[inline]
fn flat_set_label_span(
    bytes: &mut Vec<u8>,
    labels: &mut SmallVec<[FlatLabel; 16]>,
    name: &str,
    val_off: u32,
    val_len: u32,
) {
    if name.is_empty() {
        return;
    }
    if val_len == 0 {
        flat_remove_label(bytes, labels, name);
        return;
    }
    let nb = name.as_bytes();
    let mut updated = false;
    labels.retain_mut(|l| {
        if slice_in(bytes, l.name_off, l.name_len) == nb {
            if !updated {
                l.val_off = val_off;
                l.val_len = val_len;
                updated = true;
                true
            } else {
                false
            }
        } else {
            true
        }
    });
    if !updated && let Some((no, nl)) = flat_push_bytes(bytes, nb) {
        labels.push(FlatLabel {
            name_off: no,
            name_len: nl,
            val_off,
            val_len,
        });
    }
}

fn eval_filter_rule_flat(
    rule: &CompiledRule,
    bytes: &[u8],
    labels: &[FlatLabel],
    scratch: &mut RelabelScratch,
) -> RuleOutcome {
    match rule.action {
        RelabelAction::Keep => {
            let val = flat_join_source_cow(
                bytes,
                labels,
                &rule.source_labels,
                &rule.separator,
                &mut scratch.join_buf,
            );
            let matched = rule.matcher.as_ref().is_some_and(|m| m.is_match(&val));
            RuleOutcome {
                matched,
                dropped: !matched,
                mutated: false,
            }
        }
        RelabelAction::Drop => {
            let val = flat_join_source_cow(
                bytes,
                labels,
                &rule.source_labels,
                &rule.separator,
                &mut scratch.join_buf,
            );
            let matched = rule.matcher.as_ref().is_some_and(|m| m.is_match(&val));
            RuleOutcome {
                matched,
                dropped: matched,
                mutated: false,
            }
        }
        RelabelAction::Keepequal => {
            let val = flat_join_source_cow(
                bytes,
                labels,
                &rule.source_labels,
                &rule.separator,
                &mut scratch.join_buf,
            );
            let target_val = flat_get_label(bytes, labels, &rule.target_label).unwrap_or("");
            let eq = val.as_ref() == target_val;
            RuleOutcome {
                matched: eq,
                dropped: !eq,
                mutated: false,
            }
        }
        RelabelAction::Dropequal => {
            let val = flat_join_source_cow(
                bytes,
                labels,
                &rule.source_labels,
                &rule.separator,
                &mut scratch.join_buf,
            );
            let target_val = flat_get_label(bytes, labels, &rule.target_label).unwrap_or("");
            let eq = val.as_ref() == target_val;
            RuleOutcome {
                matched: eq,
                dropped: eq,
                mutated: false,
            }
        }
        RelabelAction::KeepMetrics => {
            let name = flat_get_label(bytes, labels, "__name__").unwrap_or("");
            let matched = rule.matcher.as_ref().is_some_and(|m| m.is_match(name));
            RuleOutcome {
                matched,
                dropped: !matched,
                mutated: false,
            }
        }
        RelabelAction::DropMetrics => {
            let name = flat_get_label(bytes, labels, "__name__").unwrap_or("");
            let matched = rule.matcher.as_ref().is_some_and(|m| m.is_match(name));
            RuleOutcome {
                matched,
                dropped: matched,
                mutated: false,
            }
        }
        RelabelAction::KeepIfEqual => {
            let all_eq = all_source_labels_equal_flat(bytes, labels, &rule.source_labels);
            RuleOutcome {
                matched: all_eq,
                dropped: !all_eq,
                mutated: false,
            }
        }
        RelabelAction::DropIfEqual => {
            let all_eq = all_source_labels_equal_flat(bytes, labels, &rule.source_labels);
            RuleOutcome {
                matched: all_eq,
                dropped: all_eq,
                mutated: false,
            }
        }
        _ => RuleOutcome {
            matched: false,
            dropped: false,
            mutated: false,
        },
    }
}

fn apply_rule_flat(
    rule: &CompiledRule,
    bytes: &mut Vec<u8>,
    labels: &mut SmallVec<[FlatLabel; 16]>,
    scratch: &mut RelabelScratch,
) -> RuleOutcome {
    match rule.action {
        RelabelAction::Keep
        | RelabelAction::Drop
        | RelabelAction::Keepequal
        | RelabelAction::Dropequal
        | RelabelAction::KeepMetrics
        | RelabelAction::DropMetrics
        | RelabelAction::KeepIfEqual
        | RelabelAction::DropIfEqual => eval_filter_rule_flat(rule, bytes, labels, scratch),
        RelabelAction::Replace => {
            let Some(matcher) = rule.matcher.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let Some(target_tpl) = rule.target_template.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let Some(repl_tpl) = rule.replacement_template.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };

            if let (CompiledTemplate::Literal(target), CompiledTemplate::Literal(replaced)) =
                (target_tpl, repl_tpl)
            {
                let matched = {
                    let val = flat_join_source_cow(
                        bytes,
                        labels,
                        &rule.source_labels,
                        &rule.separator,
                        &mut scratch.join_buf,
                    );
                    matcher.is_match(&val)
                };
                if !matched {
                    return RuleOutcome {
                        matched: false,
                        dropped: false,
                        mutated: false,
                    };
                }
                if target.is_empty() {
                    return RuleOutcome {
                        matched: true,
                        dropped: false,
                        mutated: false,
                    };
                }
                if replaced.is_empty() {
                    flat_remove_label(bytes, labels, target);
                } else {
                    flat_set_label_val(bytes, labels, target, replaced);
                }
                return RuleOutcome {
                    matched: true,
                    dropped: false,
                    mutated: true,
                };
            }

            let matched_ok = if rule.source_labels.len() <= 1 {
                let src_val = match rule.source_labels.as_slice() {
                    [] => "",
                    [single] => flat_get_label(bytes, labels, single).unwrap_or(""),
                    _ => unreachable!(),
                };
                if let Some(fm) = matcher.match_captures(src_val, scratch) {
                    if !target_tpl.is_literal() {
                        target_tpl.expand_into_buf(
                            &fm,
                            src_val,
                            &scratch.locs,
                            &mut scratch.target_buf,
                        );
                    }
                    if !repl_tpl.is_literal() {
                        repl_tpl.expand_into_buf(
                            &fm,
                            src_val,
                            &scratch.locs,
                            &mut scratch.repl_buf,
                        );
                    }
                    true
                } else {
                    false
                }
            } else {
                scratch.join_buf.clear();
                for (i, name) in rule.source_labels.iter().enumerate() {
                    if i > 0 {
                        scratch.join_buf.push_str(&rule.separator);
                    }
                    if let Some(v) = flat_get_label(bytes, labels, name) {
                        scratch.join_buf.push_str(v);
                    }
                }
                let joined = std::mem::take(&mut scratch.join_buf);
                let res = if let Some(fm) = matcher.match_captures(&joined, scratch) {
                    if !target_tpl.is_literal() {
                        target_tpl.expand_into_buf(
                            &fm,
                            &joined,
                            &scratch.locs,
                            &mut scratch.target_buf,
                        );
                    }
                    if !repl_tpl.is_literal() {
                        repl_tpl.expand_into_buf(
                            &fm,
                            &joined,
                            &scratch.locs,
                            &mut scratch.repl_buf,
                        );
                    }
                    true
                } else {
                    false
                };
                scratch.join_buf = joined;
                res
            };

            if !matched_ok {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            }
            let target: &str = match target_tpl {
                CompiledTemplate::Literal(s) => s.as_str(),
                _ => scratch.target_buf.as_str(),
            };
            if target.is_empty() {
                return RuleOutcome {
                    matched: true,
                    dropped: false,
                    mutated: false,
                };
            }
            let replaced: &str = match repl_tpl {
                CompiledTemplate::Literal(s) => s.as_str(),
                _ => scratch.repl_buf.as_str(),
            };
            if replaced.is_empty() {
                flat_remove_label(bytes, labels, target);
            } else {
                flat_set_label_val(bytes, labels, target, replaced);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
                mutated: true,
            }
        }
        RelabelAction::Hashmod => {
            let bucket = {
                let val = flat_join_source_cow(
                    bytes,
                    labels,
                    &rule.source_labels,
                    &rule.separator,
                    &mut scratch.join_buf,
                );
                let digest = md5_sum(val.as_bytes());
                let tail = u64::from_be_bytes([
                    digest[8], digest[9], digest[10], digest[11], digest[12], digest[13],
                    digest[14], digest[15],
                ]);
                tail % rule.modulus
            };
            let mut num_buf = [0u8; 20];
            let num_str = format_u64_stack(bucket, &mut num_buf);
            flat_set_label_val(bytes, labels, rule.target_label.as_str(), num_str);
            RuleOutcome {
                matched: true,
                dropped: false,
                mutated: true,
            }
        }
        RelabelAction::Labelmap => {
            let Some(matcher) = rule.matcher.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let Some(repl_tpl) = rule.replacement_template.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let mut additions: SmallVec<[(String, u32, u32); 4]> = SmallVec::new();
            for l in labels.iter() {
                if l.val_len == 0 {
                    continue;
                }
                let Ok(lname) = std::str::from_utf8(slice_in(bytes, l.name_off, l.name_len)) else {
                    continue;
                };
                if matches!(matcher, CompiledMatcher::Regex { .. }) && !matcher.is_match(lname) {
                    continue;
                }
                let Some(fm) = matcher.match_captures(lname, scratch) else {
                    continue;
                };
                let new_name =
                    repl_tpl.expand_into(&fm, lname, &scratch.locs, &mut scratch.repl_buf);
                if !new_name.is_empty() {
                    additions.push((new_name.to_owned(), l.val_off, l.val_len));
                }
            }
            let matched = !additions.is_empty();
            for (new_name, vo, vl) in additions {
                flat_set_label_span(bytes, labels, &new_name, vo, vl);
            }
            RuleOutcome {
                matched,
                dropped: false,
                mutated: matched,
            }
        }
        RelabelAction::Labeldrop => {
            let Some(matcher) = rule.matcher.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let before = labels.len();
            labels.retain(|l| {
                let lname =
                    std::str::from_utf8(slice_in(bytes, l.name_off, l.name_len)).unwrap_or("");
                !matcher.is_match(lname)
            });
            let changed = labels.len() != before;
            RuleOutcome {
                matched: changed,
                dropped: false,
                mutated: changed,
            }
        }
        RelabelAction::Labelkeep => {
            let Some(matcher) = rule.matcher.as_ref() else {
                return RuleOutcome {
                    matched: false,
                    dropped: false,
                    mutated: false,
                };
            };
            let before = labels.len();
            labels.retain(|l| {
                let lname =
                    std::str::from_utf8(slice_in(bytes, l.name_off, l.name_len)).unwrap_or("");
                matcher.is_match(lname)
            });
            let changed = labels.len() != before;
            RuleOutcome {
                matched: changed,
                dropped: false,
                mutated: changed,
            }
        }
        RelabelAction::Lowercase => {
            scratch.case_buf.clear();
            {
                let val = flat_join_source_cow(
                    bytes,
                    labels,
                    &rule.source_labels,
                    &rule.separator,
                    &mut scratch.join_buf,
                );
                if val.is_ascii() {
                    scratch.case_buf.reserve(val.len());
                    for b in val.bytes() {
                        scratch.case_buf.push(b.to_ascii_lowercase() as char);
                    }
                } else {
                    for ch in val.chars() {
                        for lc in ch.to_lowercase() {
                            scratch.case_buf.push(lc);
                        }
                    }
                }
            }
            if scratch.case_buf.is_empty() {
                flat_remove_label(bytes, labels, &rule.target_label);
            } else {
                flat_set_label_val(bytes, labels, rule.target_label.as_str(), &scratch.case_buf);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
                mutated: true,
            }
        }
        RelabelAction::Uppercase => {
            scratch.case_buf.clear();
            {
                let val = flat_join_source_cow(
                    bytes,
                    labels,
                    &rule.source_labels,
                    &rule.separator,
                    &mut scratch.join_buf,
                );
                if val.is_ascii() {
                    scratch.case_buf.reserve(val.len());
                    for b in val.bytes() {
                        scratch.case_buf.push(b.to_ascii_uppercase() as char);
                    }
                } else {
                    for ch in val.chars() {
                        for uc in ch.to_uppercase() {
                            scratch.case_buf.push(uc);
                        }
                    }
                }
            }
            if scratch.case_buf.is_empty() {
                flat_remove_label(bytes, labels, &rule.target_label);
            } else {
                flat_set_label_val(bytes, labels, rule.target_label.as_str(), &scratch.case_buf);
            }
            RuleOutcome {
                matched: true,
                dropped: false,
                mutated: true,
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

fn all_source_labels_equal_flat(
    bytes: &[u8],
    labels: &[FlatLabel],
    source_labels: &[String],
) -> bool {
    let Some((first, rest)) = source_labels.split_first() else {
        return false;
    };
    let expected = flat_get_label(bytes, labels, first).unwrap_or("");
    rest.iter()
        .all(|name| flat_get_label(bytes, labels, name).unwrap_or("") == expected)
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

#[inline]
fn md5_compress_block(chunk: &[u8; 64], a0: &mut u32, b0: &mut u32, c0: &mut u32, d0: &mut u32) {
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

    let mut m = [0u32; 16];
    for (i, word) in m.iter_mut().enumerate() {
        *word = u32::from_le_bytes([
            chunk[i * 4],
            chunk[i * 4 + 1],
            chunk[i * 4 + 2],
            chunk[i * 4 + 3],
        ]);
    }
    let (mut a, mut b, mut c, mut d) = (*a0, *b0, *c0, *d0);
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
    *a0 = a0.wrapping_add(a);
    *b0 = b0.wrapping_add(b);
    *c0 = c0.wrapping_add(c);
    *d0 = d0.wrapping_add(d);
}

/// Zero-allocation RFC 1321 MD5 used exclusively for Prometheus `hashmod` parity (not cryptographic).
fn md5_sum(data: &[u8]) -> [u8; 16] {
    let mut a0: u32 = 0x6745_2301;
    let mut b0: u32 = 0xefcd_ab89;
    let mut c0: u32 = 0x98ba_dcfe;
    let mut d0: u32 = 0x1032_5476;

    let (full_chunks, rem) = data.as_chunks::<64>();
    for chunk in full_chunks {
        md5_compress_block(chunk, &mut a0, &mut b0, &mut c0, &mut d0);
    }

    // Pad tail strictly on the stack ([u8; 128] holds 1 or 2 final 64-byte MD5 blocks).
    let mut tail = [0u8; 128];
    let rem_len = rem.len();
    tail[..rem_len].copy_from_slice(rem);
    tail[rem_len] = 0x80;
    let total_tail = if rem_len < 56 { 64 } else { 128 };
    let bit_len = (data.len() as u64).wrapping_mul(8);
    tail[total_tail - 8..total_tail].copy_from_slice(&bit_len.to_le_bytes());

    let (tail_blocks, _) = tail[..total_tail].as_chunks::<64>();
    for block in tail_blocks {
        md5_compress_block(block, &mut a0, &mut b0, &mut c0, &mut d0);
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
    use crate::model::SeriesSample;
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
        // Exercise 2-block boundary (>= 56 bytes) and multi-block (> 64 bytes).
        assert_eq!(
            hex(md5_sum(
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789"
            )),
            "d174ab98d277d9f5a5611c2c9f419d9f"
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

        // 12. keep_metrics & 13. drop_metrics (O(1) exact set + prefix/regex)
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
    fn prop_relabel_apply_matches_trace_and_flat_output() {
        let rules = vec![
            RelabelConfig {
                action: RelabelAction::Replace,
                source_labels: vec!["env".into()],
                regex: "(.*)".into(),
                target_label: "env_copy".into(),
                replacement: "$1".into(),
                ..Default::default()
            },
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
            let trace = compiled.apply_with_trace(input.clone());
            assert_eq!(kept, !trace.dropped);
            if kept {
                assert_eq!(Some(fast.clone()), trace.output);
            } else {
                assert!(trace.output.is_none());
            }

            let mut flat = FlatBatch::new();
            flat.push_legacy_sample(&SeriesSample {
                labels: input,
                value: 1.0,
                ts_ms: 100,
                start_ts_ms: 0,
            });
            let dropped_cnt = compiled.apply_flat(&mut flat);
            if kept {
                assert_eq!(dropped_cnt, 0);
                assert_eq!(flat.len(), 1);
                assert_eq!(flat.to_legacy_sample(0).unwrap().labels, fast);
            } else {
                assert_eq!(dropped_cnt, 1);
                assert_eq!(flat.len(), 0);
            }
        }
    }
}
