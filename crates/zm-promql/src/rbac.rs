//! Zero-bypass PromQL AST and selector label-scoped RBAC enforcement.
//!
//! Enforces mandatory label constraints across every [`VectorSelector`] and
//! [`MatrixSelector`] in any PromQL expression or `match[]` selector list.
//!
//! Scope semantics (`allowed_scopes: &[Vec<RbacMatcher>]`):
//! - Empty outer slice (`&[]`): **fail-closed deny** — returns `Err`.
//! - Any empty inner scope (`vec![]`): unrestricted access (matches all series).
//! - One or more non-empty inner scopes: DNF (OR across scopes, AND within each scope).
//!   Existing user matchers are NEVER removed or weakened; conflicting user matchers
//!   remain alongside injected RBAC matchers so intersecting constraints evaluate to empty.

use crate::ast::{BinOp, Expr, VectorMatching, VectorSelector};
use crate::format::format_expr;
use crate::matcher::{CompiledMatcher, CompiledSelector, MatchOp, Matcher};
use crate::parser::{parse_expr, parse_metric_selector};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

/// A single mandatory label matcher injected by RBAC policy.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct RbacMatcher {
    pub name: String,
    pub op: MatchOp,
    pub value: String,
}

impl RbacMatcher {
    pub fn new(name: impl Into<String>, op: MatchOp, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            op,
            value: value.into(),
        }
    }

    pub fn to_matcher(&self) -> Matcher {
        Matcher::new(self.name.clone(), self.op, self.value.clone())
    }
}

/// Append every matcher in `scope` onto `matchers` without removing or weakening
/// any existing user matcher.
pub fn enforce_selector_matchers(matchers: &mut Vec<Matcher>, scope: &[RbacMatcher]) {
    for rm in scope {
        let m = rm.to_matcher();
        if !matchers.contains(&m) {
            matchers.push(m);
        }
    }
}

/// Rewrite a PromQL expression so that every series read anywhere in the AST is
/// strictly constrained by `allowed_scopes` (OR of AND-groups).
///
/// Fails closed if `allowed_scopes` is empty or contains an invalid matcher/regex.
pub fn enforce_promql_rbac(
    expr: &str,
    allowed_scopes: &[Vec<RbacMatcher>],
) -> Result<String, String> {
    let normalized = normalize_scopes(allowed_scopes)?;
    let mut ast = parse_expr(expr).map_err(|e| format!("invalid PromQL expression: {e}"))?;
    let Some(scopes) = normalized else {
        // Explicit unrestricted scope (`&[vec![]]`): return parsed canonical expression.
        return Ok(format_expr(&ast));
    };
    rewrite_expr(&mut ast, &scopes)?;
    let out = format_expr(&ast);
    // Defense in depth: guarantee the rewritten PromQL always parses validly.
    parse_expr(&out).map_err(|e| format!("internal RBAC rewrite produced invalid PromQL: {e}"))?;
    Ok(out)
}

/// Enforce RBAC scopes onto Prometheus metadata/exemplar/remote-read `match[]` parameters.
///
/// - Fails closed if `allowed_scopes` is empty.
/// - If `match_params` is empty (e.g., omitted `match[]` on `/api/v1/labels`), synthesizes
///   explicit scoped selector(s) so unrestricted metadata enumeration is impossible.
/// - If `match_params` is non-empty, intersects every user selector with the allowed scope(s).
pub fn enforce_match_params_rbac(
    match_params: &[String],
    allowed_scopes: &[Vec<RbacMatcher>],
) -> Result<Vec<String>, String> {
    let normalized = normalize_scopes(allowed_scopes)?;
    let Some(scopes) = normalized else {
        // Unrestricted scope: validate any supplied selectors and return unchanged.
        for s in match_params {
            parse_metric_selector(s).map_err(|e| format!("invalid match[] selector {s:?}: {e}"))?;
        }
        return Ok(match_params.to_vec());
    };

    if match_params.is_empty() {
        let mut out = Vec::with_capacity(scopes.len());
        for scope in &scopes {
            let mut vs = VectorSelector::default();
            inject_scope_into_vs(&mut vs, scope);
            ensure_non_empty_selector(&mut vs)?;
            let rendered = format_expr(&Expr::VectorSelector(vs));
            parse_metric_selector(&rendered)
                .map_err(|e| format!("internal RBAC selector invalid: {e}"))?;
            out.push(rendered);
        }
        return Ok(out);
    }

    let mut out = Vec::with_capacity(match_params.len().saturating_mul(scopes.len()));
    for raw in match_params {
        let compiled = parse_metric_selector(raw)
            .map_err(|e| format!("invalid match[] selector {raw:?}: {e}"))?;
        for scope in &scopes {
            let mut vs = VectorSelector {
                name: String::new(),
                matchers: compiled.matchers.clone(),
                ..Default::default()
            };
            inject_scope_into_vs(&mut vs, scope);
            ensure_non_empty_selector(&mut vs)?;
            let rendered = format_expr(&Expr::VectorSelector(vs));
            parse_metric_selector(&rendered)
                .map_err(|e| format!("internal RBAC selector invalid: {e}"))?;
            out.push(rendered);
        }
    }
    Ok(out)
}

/// Validate and simplify `allowed_scopes`.
///
/// Returns:
/// - `Err(...)` if `allowed_scopes` is empty (fail-closed) or has an invalid matcher/regex.
/// - `Ok(None)` if any scope is empty (unrestricted OR branch).
/// - `Ok(Some(scopes))` with one or more validated non-empty scopes, collapsed into a single
///   scope whenever scopes differ only on one positively-matched label.
fn normalize_scopes(
    allowed_scopes: &[Vec<RbacMatcher>],
) -> Result<Option<Vec<Vec<RbacMatcher>>>, String> {
    if allowed_scopes.is_empty() {
        return Err("RBAC policy denies access: no allowed label scopes".into());
    }
    for scope in allowed_scopes {
        for m in scope {
            if m.name.is_empty() || m.name.chars().any(char::is_control) {
                return Err(format!("invalid RBAC label name {:?}", m.name));
            }
            CompiledMatcher::new(m.to_matcher())
                .map_err(|e| format!("invalid RBAC matcher for label {:?}: {e}", m.name))?;
        }
    }
    if allowed_scopes.iter().any(Vec::is_empty) {
        return Ok(None);
    }
    // Deduplicate identical scopes while preserving deterministic order.
    let mut unique: Vec<Vec<RbacMatcher>> = Vec::with_capacity(allowed_scopes.len());
    for scope in allowed_scopes {
        let mut deduped = Vec::with_capacity(scope.len());
        for m in scope {
            if !deduped.contains(m) {
                deduped.push(m.clone());
            }
        }
        if !unique.contains(&deduped) {
            unique.push(deduped);
        }
    }
    if unique.len() >= 2
        && let Some(merged) = try_merge_scopes_to_single(&unique)
    {
        return Ok(Some(vec![merged]));
    }
    Ok(Some(unique))
}

/// If every scope shares the exact same common matchers plus exactly one positive
/// (`=` or `=~`) matcher on the same differing label `L`, collapse the OR-union into
/// a single regex matcher `L=~"..."` so both `VectorSelector` and `MatrixSelector`
/// stay single-selector without structural AST expansion.
fn try_merge_scopes_to_single(scopes: &[Vec<RbacMatcher>]) -> Option<Vec<RbacMatcher>> {
    if scopes.len() < 2 {
        return None;
    }
    let first = &scopes[0];
    let common: Vec<RbacMatcher> = first
        .iter()
        .filter(|m| scopes[1..].iter().all(|s| s.contains(m)))
        .cloned()
        .collect();

    let mut target_label: Option<&str> = None;
    let mut branches: Vec<String> = Vec::with_capacity(scopes.len());
    let mut seen = BTreeSet::new();

    for scope in scopes {
        let remainder: Vec<&RbacMatcher> = scope.iter().filter(|m| !common.contains(m)).collect();
        if remainder.len() != 1 {
            return None;
        }
        let m = remainder[0];
        if !matches!(m.op, MatchOp::Equal | MatchOp::Regexp) {
            return None;
        }
        match target_label {
            None => target_label = Some(m.name.as_str()),
            Some(lbl) if lbl != m.name => return None,
            _ => {}
        }
        let pat = match m.op {
            MatchOp::Equal => regex::escape(&m.value),
            MatchOp::Regexp => format!("(?:{})", m.value),
            _ => return None,
        };
        if seen.insert(pat.clone()) {
            branches.push(pat);
        }
    }

    let label = target_label?;
    let combined = if branches.len() == 1 {
        branches.pop().unwrap()
    } else {
        branches.join("|")
    };
    let merged_matcher = RbacMatcher::new(label, MatchOp::Regexp, combined);
    // Sanity-check the combined regex compiles cleanly.
    CompiledMatcher::new(merged_matcher.to_matcher()).ok()?;

    let mut result = common;
    result.push(merged_matcher);
    Some(result)
}

fn inject_scope_into_vs(vs: &mut VectorSelector, scope: &[RbacMatcher]) {
    let touches_name = scope.iter().any(|m| m.name == "__name__");
    if touches_name && !vs.name.is_empty() {
        // Ensure `__name__="<name>"` is preserved in matchers before clearing `vs.name`,
        // because PromQL syntax forbids `metric_name{__name__=...}` when `vs.name` is set.
        let orig = Matcher::new("__name__", MatchOp::Equal, vs.name.clone());
        if !vs.matchers.contains(&orig) {
            vs.matchers.insert(0, orig);
        }
        vs.name.clear();
    }
    enforce_selector_matchers(&mut vs.matchers, scope);
}

fn ensure_non_empty_selector(vs: &mut VectorSelector) -> Result<(), String> {
    let compiled = CompiledSelector::from_matchers(vs.matchers.clone())
        .map_err(|e| format!("invalid selector matchers: {e}"))?;
    if !compiled.has_non_empty_matcher() {
        vs.matchers
            .insert(0, Matcher::new("__name__", MatchOp::NotEqual, ""));
    }
    Ok(())
}

fn unwrap_matrix_selector(expr: &Expr) -> Option<&crate::ast::MatrixSelector> {
    match expr {
        Expr::MatrixSelector(ms) => Some(ms),
        Expr::Paren(inner, _) => unwrap_matrix_selector(inner),
        _ => None,
    }
}

/// Fold a non-empty list of vector expressions with `or` into a balanced binary tree
/// so multi-scope OR-unions add `O(log N)` AST depth instead of linear `O(N)`.
fn fold_or_balanced(mut exprs: Vec<Expr>, pos: usize) -> Expr {
    debug_assert!(!exprs.is_empty());
    while exprs.len() > 1 {
        let mut next = Vec::with_capacity(exprs.len().div_ceil(2));
        let mut it = exprs.into_iter();
        while let Some(lhs) = it.next() {
            if let Some(rhs) = it.next() {
                next.push(Expr::Binary {
                    op: BinOp::Or,
                    lhs: Box::new(lhs),
                    rhs: Box::new(rhs),
                    matching: Some(VectorMatching {
                        card: crate::ast::MatchCardinality::ManyToMany,
                        matching_labels: Vec::new(),
                        on: false,
                        include: Vec::new(),
                    }),
                    return_bool: false,
                    pos,
                });
            } else {
                next.push(lhs);
            }
        }
        exprs = next;
    }
    exprs.pop().expect("non-empty exprs")
}

fn build_scoped_vs(base: &VectorSelector, scopes: &[Vec<RbacMatcher>]) -> Expr {
    debug_assert!(!scopes.is_empty());
    if scopes.len() == 1 {
        let mut vs = base.clone();
        inject_scope_into_vs(&mut vs, &scopes[0]);
        return Expr::VectorSelector(vs);
    }
    let pos = base.pos;
    let branches: Vec<Expr> = scopes
        .iter()
        .map(|scope| {
            let mut vs = base.clone();
            inject_scope_into_vs(&mut vs, scope);
            Expr::VectorSelector(vs)
        })
        .collect();
    Expr::Paren(Box::new(fold_or_balanced(branches, pos)), pos)
}

fn rewrite_expr(expr: &mut Expr, scopes: &[Vec<RbacMatcher>]) -> Result<(), String> {
    match expr {
        Expr::NumberLiteral(..) | Expr::StringLiteral(..) => Ok(()),
        Expr::VectorSelector(vs) => {
            if scopes.len() == 1 {
                inject_scope_into_vs(vs, &scopes[0]);
            } else {
                let replacement = build_scoped_vs(vs, scopes);
                *expr = replacement;
            }
            Ok(())
        }
        Expr::MatrixSelector(ms) => {
            if scopes.len() == 1 {
                inject_scope_into_vs(&mut ms.vector, &scopes[0]);
                Ok(())
            } else {
                Err(
                    "cannot apply heterogeneous multi-scope RBAC to bare range vector selector"
                        .into(),
                )
            }
        }
        Expr::Subquery(sq) => rewrite_expr(&mut sq.expr, scopes),
        Expr::Paren(inner, _) => rewrite_expr(inner, scopes),
        Expr::Unary { expr: inner, .. } => rewrite_expr(inner, scopes),
        Expr::Binary { lhs, rhs, .. } => {
            rewrite_expr(lhs, scopes)?;
            rewrite_expr(rhs, scopes)
        }
        Expr::Aggregate {
            expr: inner, param, ..
        } => {
            if let Some(p) = param {
                rewrite_expr(p, scopes)?;
            }
            rewrite_expr(inner, scopes)
        }
        Expr::Call { func, args, pos } => {
            // For heterogeneous multi-scope OR-unions inside range functions
            // (e.g. `rate(m[5m])`, `rate((m[5m]))`, or `absent_over_time(m[5m])`),
            // expand per-scope cleanly.
            if scopes.len() > 1
                && let Some(ms_idx) = args
                    .iter()
                    .position(|a| unwrap_matrix_selector(a).is_some())
            {
                let func_name = func.clone();
                let call_pos = *pos;
                // Rewrite any non-matrix args (e.g., scalar(other_metric)) first.
                for (i, arg) in args.iter_mut().enumerate() {
                    if i != ms_idx {
                        rewrite_expr(arg, scopes)?;
                    }
                }
                let base_ms = unwrap_matrix_selector(&args[ms_idx])
                    .expect("matrix selector verified above")
                    .clone();
                if func_name == "absent_over_time" {
                    // `absent_over_time(m[r])` under S1 OR S2 is exact as:
                    // `absent((present_over_time(m{S1}[r]) or present_over_time(m{S2}[r])))`
                    let branches: Vec<Expr> = scopes
                        .iter()
                        .map(|scope| {
                            let mut ms = base_ms.clone();
                            inject_scope_into_vs(&mut ms.vector, scope);
                            Expr::Call {
                                func: "present_over_time".into(),
                                args: vec![Expr::MatrixSelector(ms)],
                                pos: call_pos,
                            }
                        })
                        .collect();
                    let union = fold_or_balanced(branches, call_pos);
                    *expr = Expr::Call {
                        func: "absent".into(),
                        args: vec![Expr::Paren(Box::new(union), call_pos)],
                        pos: call_pos,
                    };
                    return Ok(());
                }
                // All other range functions operate per time series independently,
                // so distributing across `or` preserves exact per-series values without
                // duplicate emission.
                let base_args = args.clone();
                let branches: Vec<Expr> = scopes
                    .iter()
                    .map(|scope| {
                        let mut call_args = base_args.clone();
                        let mut ms = base_ms.clone();
                        inject_scope_into_vs(&mut ms.vector, scope);
                        call_args[ms_idx] = Expr::MatrixSelector(ms);
                        Expr::Call {
                            func: func_name.clone(),
                            args: call_args,
                            pos: call_pos,
                        }
                    })
                    .collect();
                let union = fold_or_balanced(branches, call_pos);
                *expr = Expr::Paren(Box::new(union), call_pos);
                return Ok(());
            }

            for arg in args {
                rewrite_expr(arg, scopes)?;
            }
            Ok(())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eval::evaluate_http;
    use crate::options::EvalParams;
    use crate::value::{FPoint, HPoint, Labels, Queryable, SelectedSeries};
    use anyhow::Result as AnyResult;

    fn eq(name: &str, value: &str) -> RbacMatcher {
        RbacMatcher::new(name, MatchOp::Equal, value)
    }
    fn neq(name: &str, value: &str) -> RbacMatcher {
        RbacMatcher::new(name, MatchOp::NotEqual, value)
    }
    fn re(name: &str, value: &str) -> RbacMatcher {
        RbacMatcher::new(name, MatchOp::Regexp, value)
    }

    fn lbls(pairs: &[(&str, &str)]) -> Labels {
        Labels::from_pairs(
            pairs
                .iter()
                .map(|&(k, v)| (k.to_owned(), v.to_owned()))
                .collect(),
        )
    }

    fn fseries(pairs: &[(&str, &str)], base: f64, delta: f64) -> SelectedSeries {
        let floats = (0..=12)
            .map(|i| FPoint {
                ts: i * 60_000,
                val: base + delta * i as f64,
                st: 0,
            })
            .collect();
        SelectedSeries {
            metric: lbls(pairs),
            floats,
            histograms: Vec::new(),
        }
    }

    /// Minimal in-memory `Queryable` to verify zero-bypass end-to-end against the real PromQL evaluator.
    struct MemDb {
        series: Vec<SelectedSeries>,
    }

    impl MemDb {
        fn new() -> Self {
            Self {
                series: vec![
                    fseries(
                        &[
                            ("__name__", "up"),
                            ("namespace", "team-a"),
                            ("env", "prod"),
                            ("pod", "a-1"),
                        ],
                        1.0,
                        0.0,
                    ),
                    fseries(
                        &[
                            ("__name__", "up"),
                            ("namespace", "other"),
                            ("env", "prod"),
                            ("pod", "o-1"),
                        ],
                        1.0,
                        0.0,
                    ),
                    fseries(
                        &[
                            ("__name__", "up"),
                            ("namespace", "team-b"),
                            ("env", "staging"),
                            ("pod", "b-1"),
                        ],
                        1.0,
                        0.0,
                    ),
                    fseries(
                        &[
                            ("__name__", "http_requests_total"),
                            ("namespace", "team-a"),
                            ("env", "prod"),
                            ("pod", "a-1"),
                        ],
                        100.0,
                        60.0,
                    ),
                    fseries(
                        &[
                            ("__name__", "http_requests_total"),
                            ("namespace", "other"),
                            ("env", "prod"),
                            ("pod", "o-1"),
                        ],
                        1000.0,
                        600.0,
                    ),
                    fseries(
                        &[
                            ("__name__", "http_requests_total"),
                            ("namespace", "team-b"),
                            ("env", "staging"),
                            ("pod", "b-1"),
                        ],
                        200.0,
                        120.0,
                    ),
                    fseries(
                        &[
                            ("__name__", "secret_only"),
                            ("namespace", "other"),
                            ("env", "prod"),
                            ("pod", "o-1"),
                        ],
                        99.0,
                        0.0,
                    ),
                ],
            }
        }

        fn eval_instant(&self, expr: &str) -> String {
            let params = EvalParams {
                start_ms: 600_000,
                end_ms: 600_000,
                step_ns: 0,
                lookback_ns: 0,
                timeout_ns: 60_000_000_000,
                limit: 0,
                use_start: -1,
            };
            let out = evaluate_http(self, expr, &params, "");
            let body = String::from_utf8(out.body).expect("UTF-8 JSON");
            assert_eq!(out.status, 200, "eval failed for {expr}: {body}");
            assert!(
                body.contains(r#""status":"success""#),
                "non-success for {expr}: {body}"
            );
            body
        }
    }

    impl Queryable for MemDb {
        fn is_cancelled(&self) -> bool {
            false
        }

        fn select(
            &self,
            lo: i64,
            hi: i64,
            sel: &CompiledSelector,
        ) -> AnyResult<Vec<SelectedSeries>> {
            let mut out = Vec::new();
            for s in &self.series {
                if !sel
                    .matchers
                    .iter()
                    .enumerate()
                    .all(|(i, m)| sel.matches(i, s.metric.get(&m.name)))
                {
                    continue;
                }
                let floats: Vec<FPoint> = s
                    .floats
                    .iter()
                    .copied()
                    .filter(|p| p.ts >= lo && p.ts <= hi)
                    .collect();
                let histograms: Vec<HPoint> = s
                    .histograms
                    .iter()
                    .filter(|p| p.ts >= lo && p.ts <= hi)
                    .cloned()
                    .collect();
                if !floats.is_empty() || !histograms.is_empty() {
                    out.push(SelectedSeries {
                        metric: s.metric.clone(),
                        floats,
                        histograms,
                    });
                }
            }
            Ok(out)
        }
    }

    fn is_empty_result(body: &str) -> bool {
        body.contains(r#""result":[]"#)
    }

    #[test]
    fn fail_closed_on_empty_scopes_and_invalid_matchers() {
        assert!(enforce_promql_rbac("up", &[]).is_err());
        assert!(enforce_match_params_rbac(&[], &[]).is_err());
        assert!(enforce_match_params_rbac(&["up".into()], &[]).is_err());
        // Invalid regex in RBAC matcher fails closed.
        let bad = vec![vec![re("namespace", "[unclosed")]];
        assert!(enforce_promql_rbac("up", &bad).is_err());
        // Empty label name fails closed.
        let bad_name = vec![vec![eq("", "team-a")]];
        assert!(enforce_promql_rbac("up", &bad_name).is_err());
    }

    #[test]
    fn plain_selectors_and_regex_all_cannot_bypass() {
        let db = MemDb::new();
        let scope = vec![vec![eq("namespace", "team-a")]];

        assert!(enforce_promql_rbac(r#"{namespace=~".*"}"#, &scope).is_err());

        for expr in ["up", r#"{__name__=~".+"}"#] {
            let rewritten = enforce_promql_rbac(expr, &scope).unwrap();
            let body = db.eval_instant(&rewritten);
            assert!(
                !is_empty_result(&body),
                "expected team-a series for {rewritten}: {body}"
            );
            assert!(body.contains(r#""namespace":"team-a""#), "{body}");
            assert!(
                !body.contains(r#""namespace":"other""#),
                "leaked other in {rewritten}: {body}"
            );
            assert!(
                !body.contains(r#""namespace":"team-b""#),
                "leaked team-b in {rewritten}: {body}"
            );
            assert!(
                !body.contains("secret_only"),
                "leaked secret_only in {rewritten}: {body}"
            );
        }
    }

    #[test]
    fn conflicting_and_negated_user_matchers_return_empty() {
        let db = MemDb::new();
        let scope = vec![vec![eq("namespace", "team-a")]];

        for expr in [
            r#"up{namespace="other"}"#,
            r#"up{namespace!="team-a"}"#,
            r#"up{namespace!~"team-a"}"#,
            r#"up{namespace=~"other|team-b"}"#,
            r#"secret_only"#,
            r#"secret_only{namespace="other"}"#,
        ] {
            let rewritten = enforce_promql_rbac(expr, &scope).unwrap();
            let body = db.eval_instant(&rewritten);
            assert!(
                is_empty_result(&body),
                "BYPASS! {expr} -> {rewritten} returned {body}"
            );
        }
    }

    #[test]
    fn subqueries_binary_set_ops_group_left_and_aggregates() {
        let db = MemDb::new();
        let scope = vec![vec![eq("namespace", "team-a")]];

        // Subquery
        let sq = enforce_promql_rbac(
            "max_over_time(rate(http_requests_total[5m])[10m:1m])",
            &scope,
        )
        .unwrap();
        let sq_body = db.eval_instant(&sq);
        assert!(sq_body.contains(r#""namespace":"team-a""#), "{sq_body}");
        assert!(!sq_body.contains(r#""namespace":"other""#), "{sq_body}");
        assert!(!sq_body.contains(r#""namespace":"team-b""#), "{sq_body}");

        // Binary `or`, `unless`, `group_left`
        let or_q = enforce_promql_rbac(
            r#"up{namespace="other"} or http_requests_total{namespace="other"}"#,
            &scope,
        )
        .unwrap();
        assert!(is_empty_result(&db.eval_instant(&or_q)));

        let gl_q = enforce_promql_rbac(
            r#"http_requests_total / on(pod) group_left(namespace) up"#,
            &scope,
        )
        .unwrap();
        let gl_body = db.eval_instant(&gl_q);
        assert!(gl_body.contains(r#""pod":"a-1""#), "{gl_body}");
        assert!(!gl_body.contains(r#""pod":"o-1""#), "{gl_body}");
        assert!(!gl_body.contains(r#""pod":"b-1""#), "{gl_body}");

        let unless_q = enforce_promql_rbac(r#"up unless up{namespace="team-a"}"#, &scope).unwrap();
        assert!(is_empty_result(&db.eval_instant(&unless_q)));

        // Aggregate with vector-derived param (`topk(scalar(secret_only), up)`):
        // Because `secret_only` only exists in `other`, RBAC scoping turns `scalar(...)` into NaN
        // (returning 422 "Parameter value is NaN" instead of leaking `secret_only`'s value!).
        let agg_q = enforce_promql_rbac("topk(scalar(secret_only), up)", &scope).unwrap();
        assert!(
            agg_q.contains(r#"secret_only{namespace="team-a"}"#),
            "aggregate param must also be RBAC-scoped: {agg_q}"
        );
        let params = EvalParams {
            start_ms: 600_000,
            end_ms: 600_000,
            step_ns: 0,
            lookback_ns: 0,
            timeout_ns: 60_000_000_000,
            limit: 0,
            use_start: -1,
        };
        let agg_out = evaluate_http(&db, &agg_q, &params, "");
        assert_eq!(agg_out.status, 422);
        let agg_body = String::from_utf8(agg_out.body).unwrap();
        assert!(agg_body.contains("NaN"), "{agg_body}");

        // Allowed aggregate param (`topk(scalar(up), up)`) succeeds and returns only team-a.
        let agg_ok = enforce_promql_rbac("topk(scalar(up), up)", &scope).unwrap();
        let agg_ok_body = db.eval_instant(&agg_ok);
        assert!(
            agg_ok_body.contains(r#""namespace":"team-a""#),
            "{agg_ok_body}"
        );
        assert!(
            !agg_ok_body.contains(r#""namespace":"other""#),
            "{agg_ok_body}"
        );
    }

    #[test]
    fn absent_and_absent_over_time_cannot_probe_other_namespaces() {
        let db = MemDb::new();
        let scope = vec![vec![eq("namespace", "team-a")]];

        // `secret_only` exists ONLY in `namespace="other"`.
        // Under team-a RBAC, `absent(secret_only)` MUST report absent (1), NOT empty!
        let abs_q = enforce_promql_rbac("absent(secret_only)", &scope).unwrap();
        let abs_body = db.eval_instant(&abs_q);
        assert!(
            !is_empty_result(&abs_body),
            "absent(secret_only) must report 1: {abs_body}"
        );
        assert!(abs_body.contains(r#""1"]"#), "{abs_body}");

        let abs_ot = enforce_promql_rbac("absent_over_time(secret_only[5m])", &scope).unwrap();
        let abs_ot_body = db.eval_instant(&abs_ot);
        assert!(!is_empty_result(&abs_ot_body), "{abs_ot_body}");
        assert!(abs_ot_body.contains(r#""1"]"#), "{abs_ot_body}");

        // `up` exists in `team-a`, so `absent(up)` returns empty.
        let abs_up = enforce_promql_rbac("absent(up)", &scope).unwrap();
        assert!(is_empty_result(&db.eval_instant(&abs_up)));
    }

    #[test]
    fn multi_scope_or_union_same_label_and_heterogeneous_labels() {
        let db = MemDb::new();

        // Same-label OR scopes collapse into a single regex matcher.
        let same_lbl = vec![
            vec![eq("namespace", "team-a")],
            vec![eq("namespace", "team-b")],
        ];
        let q1 = enforce_promql_rbac("rate(http_requests_total[5m])", &same_lbl).unwrap();
        let b1 = db.eval_instant(&q1);
        assert!(b1.contains(r#""namespace":"team-a""#), "{b1}");
        assert!(b1.contains(r#""namespace":"team-b""#), "{b1}");
        assert!(!b1.contains(r#""namespace":"other""#), "{b1}");

        // Heterogeneous multi-label OR scopes: (team-a AND prod) OR (team-b AND staging).
        let hetero = vec![
            vec![eq("namespace", "team-a"), eq("env", "prod")],
            vec![eq("namespace", "team-b"), eq("env", "staging")],
        ];
        let q2 = enforce_promql_rbac("up", &hetero).unwrap();
        let b2 = db.eval_instant(&q2);
        assert!(b2.contains(r#""namespace":"team-a""#), "{b2}");
        assert!(b2.contains(r#""namespace":"team-b""#), "{b2}");
        assert!(!b2.contains(r#""namespace":"other""#), "{b2}");

        let q3 = enforce_promql_rbac("rate(http_requests_total[5m])", &hetero).unwrap();
        let b3 = db.eval_instant(&q3);
        assert!(b3.contains(r#""namespace":"team-a""#), "{b3}");
        assert!(b3.contains(r#""namespace":"team-b""#), "{b3}");
        assert!(!b3.contains(r#""namespace":"other""#), "{b3}");

        let q4 = enforce_promql_rbac("absent_over_time(secret_only[5m])", &hetero).unwrap();
        let b4 = db.eval_instant(&q4);
        assert!(!is_empty_result(&b4), "{b4}");
        assert!(b4.contains(r#""1"]"#), "{b4}");

        let q5 = enforce_promql_rbac("absent_over_time(up[5m])", &hetero).unwrap();
        assert!(is_empty_result(&db.eval_instant(&q5)));
    }

    #[test]
    fn metric_name_rbac_constraint_rewrites_without_duplicate_name_error() {
        let db = MemDb::new();
        let scope = vec![vec![re("__name__", "http_.*"), eq("namespace", "team-a")]];

        let q_ok = enforce_promql_rbac("http_requests_total", &scope).unwrap();
        let b_ok = db.eval_instant(&q_ok);
        assert!(
            b_ok.contains(r#""__name__":"http_requests_total""#),
            "{b_ok}"
        );
        assert!(!b_ok.contains(r#""namespace":"other""#), "{b_ok}");

        let q_denied = enforce_promql_rbac("up", &scope).unwrap();
        assert!(is_empty_result(&db.eval_instant(&q_denied)));
    }

    #[test]
    fn enforce_match_params_handles_empty_and_multi_selector_metadata_endpoints() {
        let scope = vec![vec![eq("namespace", "team-a")]];
        // Empty match[] MUST inject the RBAC scope selector automatically.
        let injected = enforce_match_params_rbac(&[], &scope).unwrap();
        assert_eq!(injected, vec![r#"{namespace="team-a"}"#]);
        assert!(parse_metric_selector(&injected[0]).is_ok());

        // Negative-only RBAC scope on empty match[] still produces a valid non-empty selector.
        let neg_scope = vec![vec![neq("namespace", "other")]];
        let neg_injected = enforce_match_params_rbac(&[], &neg_scope).unwrap();
        assert_eq!(neg_injected.len(), 1);
        let sel = parse_metric_selector(&neg_injected[0]).unwrap();
        assert!(sel.has_non_empty_matcher());

        // Multiple user match[] selectors intersected with heterogeneous multi-scope.
        let hetero = vec![
            vec![eq("namespace", "team-a"), eq("env", "prod")],
            vec![eq("namespace", "team-b"), eq("env", "staging")],
        ];
        let params = vec!["up".into(), r#"http_requests_total{pod="a-1"}"#.into()];
        let out = enforce_match_params_rbac(&params, &hetero).unwrap();
        assert_eq!(out.len(), 4);
        for s in &out {
            assert!(parse_metric_selector(s).is_ok(), "invalid selector {s}");
        }
    }

    #[test]
    fn enforce_selector_matchers_appends_without_dropping_conflicts() {
        let mut matchers = vec![
            Matcher::new("__name__", MatchOp::Equal, "up"),
            Matcher::new("namespace", MatchOp::Equal, "other"),
        ];
        let scope = vec![eq("namespace", "team-a"), re("service", "pay-.*")];
        enforce_selector_matchers(&mut matchers, &scope);
        assert_eq!(matchers.len(), 4);
        assert!(matchers.contains(&Matcher::new("namespace", MatchOp::Equal, "other")));
        assert!(matchers.contains(&Matcher::new("namespace", MatchOp::Equal, "team-a")));
        assert!(matchers.contains(&Matcher::new("service", MatchOp::Regexp, "pay-.*")));
    }

    #[test]
    fn redteam_label_replace_label_join_vector_scalar_cannot_bypass_rbac() {
        let db = MemDb::new();
        let scope = vec![vec![eq("namespace", "team-a")]];

        // label_replace attempting to forge namespace="team-a" on restricted series MUST NOT leak!
        for expr in [
            r#"label_replace(up, "namespace", "team-a", "namespace", ".*")"#,
            r#"label_replace(up{namespace="other"}, "namespace", "team-a", "namespace", ".*")"#,
            r#"label_replace(secret_only, "namespace", "team-a", "namespace", ".*")"#,
            r#"label_join(up{namespace="other"}, "namespace", "", "pod")"#,
            r#"label_join(secret_only, "namespace", "-", "env", "pod")"#,
        ] {
            let rewritten = enforce_promql_rbac(expr, &scope).unwrap();
            let body = db.eval_instant(&rewritten);
            assert!(
                !body.contains("o-1") && !body.contains("b-1") && !body.contains("secret_only"),
                "BYPASS via {expr} -> {rewritten}: {body}"
            );
        }

        // vector(1) reads no series and stays valid; scalar(secret_only) yields NaN (zero leak).
        let v1 = enforce_promql_rbac("vector(1)", &scope).unwrap();
        let v1_body = db.eval_instant(&v1);
        assert!(v1_body.contains(r#""1"]"#), "{v1_body}");

        let sc = enforce_promql_rbac("scalar(secret_only)", &scope).unwrap();
        let sc_body = db.eval_instant(&sc);
        assert!(sc_body.contains(r#""NaN"]"#), "{sc_body}");

        let vs = enforce_promql_rbac("vector(scalar(secret_only))", &scope).unwrap();
        let vs_body = db.eval_instant(&vs);
        assert!(vs_body.contains(r#""NaN"]"#), "{vs_body}");
    }

    #[test]
    fn redteam_utf8_quoted_metrics_at_modifiers_offsets_and_parenthesized_ranges() {
        let mut db = MemDb::new();
        db.series.push(fseries(
            &[
                ("__name__", "utf8.secret.metric"),
                ("namespace", "other"),
                ("my.label", "classified"),
            ],
            77.0,
            0.0,
        ));
        db.series.push(fseries(
            &[
                ("__name__", "utf8.secret.metric"),
                ("namespace", "team-a"),
                ("my.label", "visible"),
            ],
            12.0,
            0.0,
        ));

        let scope = vec![vec![eq("namespace", "team-a")]];

        // UTF-8 quoted metric names and __name__ selectors cannot bypass RBAC.
        for expr in [
            r#"{"__name__"="secret_only"}"#,
            r#"{"__name__"="utf8.secret.metric"}"#,
            r#"{"utf8.secret.metric"}"#,
            r#"{"utf8.secret.metric", "my.label"="classified"}"#,
        ] {
            let rewritten = enforce_promql_rbac(expr, &scope).unwrap();
            let body = db.eval_instant(&rewritten);
            assert!(
                !body.contains("classified") && !body.contains(r#""namespace":"other""#),
                "UTF-8 BYPASS for {expr} -> {rewritten}: {body}"
            );
        }

        // UTF-8 quoted allowed metric still returns team-a series!
        let q_utf8 = enforce_promql_rbac(r#"{"utf8.secret.metric"}"#, &scope).unwrap();
        let b_utf8 = db.eval_instant(&q_utf8);
        assert!(b_utf8.contains(r#""my.label":"visible""#), "{b_utf8}");
        assert!(!b_utf8.contains("classified"), "{b_utf8}");

        // @ start(), @ 0, offset, nested subqueries, and parenthesized matrix selectors
        // under BOTH single-scope and heterogeneous multi-scope RBAC!
        let hetero = vec![
            vec![eq("namespace", "team-a"), eq("env", "prod")],
            vec![eq("namespace", "team-b"), eq("env", "staging")],
        ];
        for expr in [
            "up @ start()",
            "up @ 0",
            "up offset 2m",
            "rate((http_requests_total[5m]))",
            "rate((http_requests_total[5m] offset 1m))",
            "rate(http_requests_total[5m] @ start())",
            "max_over_time(avg_over_time(http_requests_total[2m])[6m:1m] offset 1m)",
            "http_requests_total and up",
            "up / on(pod) group_right(namespace) http_requests_total",
            r#"up{namespace=~".*"}"#,
        ] {
            let rewritten = enforce_promql_rbac(expr, &hetero).unwrap();
            let body = db.eval_instant(&rewritten);
            assert!(
                !body.contains(r#""namespace":"other""#) && !body.contains("o-1"),
                "BYPASS for {expr} -> {rewritten}: {body}"
            );
        }

        // Parenthesized absent_over_time((secret_only[5m])) under heterogeneous multi-scope!
        let abs_paren =
            enforce_promql_rbac("absent_over_time((secret_only[5m]))", &hetero).unwrap();
        let abs_body = db.eval_instant(&abs_paren);
        assert!(abs_body.contains(r#""1"]"#), "{abs_body}");

        // Conflicting absent(up{namespace="other"}) MUST report absent (1), never leak existence!
        let abs_other = enforce_promql_rbac(r#"absent(up{namespace="other"})"#, &scope).unwrap();
        let abs_other_body = db.eval_instant(&abs_other);
        assert!(abs_other_body.contains(r#""1"]"#), "{abs_other_body}");
    }

    #[test]
    fn redteam_regex_metacharacters_in_rbac_values_and_many_scopes() {
        let mut db = MemDb::new();
        // Series whose namespace contains regex metacharacters literally vs a decoy that
        // would falsely match an unescaped `.` / `+` / `.*`!
        db.series.push(fseries(
            &[("__name__", "m"), ("namespace", "team.a+1(prod)")],
            1.0,
            0.0,
        ));
        db.series.push(fseries(
            &[("__name__", "m"), ("namespace", "teamXa1prod")],
            2.0,
            0.0,
        ));
        db.series.push(fseries(
            &[("__name__", "m"), ("namespace", "team_b[0]|evil")],
            3.0,
            0.0,
        ));
        db.series.push(fseries(
            &[("__name__", "m"), ("namespace", "evil")],
            4.0,
            0.0,
        ));

        // Multi-scope same-label merge MUST regex-escape literal Equal values!
        let scopes = vec![
            vec![eq("namespace", "team.a+1(prod)")],
            vec![eq("namespace", "team_b[0]|evil")],
        ];
        let q = enforce_promql_rbac("m", &scopes).unwrap();
        let body = db.eval_instant(&q);
        assert!(body.contains(r#""namespace":"team.a+1(prod)""#), "{body}");
        assert!(body.contains(r#""namespace":"team_b[0]|evil""#), "{body}");
        assert!(
            !body.contains(r#""namespace":"teamXa1prod""#)
                && !body.contains(r#""namespace":"evil""#),
            "REGEX METACHAR ESCAPE BYPASS in {q}: {body}"
        );

        // Control characters in RBAC label names must fail closed.
        let ctrl_scope = vec![vec![eq("ns\n", "team-a")]];
        assert!(enforce_promql_rbac("up", &ctrl_scope).is_err());

        // Balanced OR-tree supports 32 heterogeneous scopes without blowing MAX_AST_DEPTH.
        let many_hetero: Vec<Vec<RbacMatcher>> = (0..32)
            .map(|i| {
                vec![
                    eq("namespace", &format!("ns-{i}")),
                    eq("env", &format!("env-{i}")),
                ]
            })
            .collect();
        let q_many = enforce_promql_rbac("rate(http_requests_total[5m])", &many_hetero).unwrap();
        assert!(parse_expr(&q_many).is_ok());
    }
}
