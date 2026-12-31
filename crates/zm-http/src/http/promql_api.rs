//! Prometheus 3.17.0 HTTP API v1 helpers: `/api/v1/format_query`, `/api/v1/parse_query`,
//! UTF-8 `U__` label unescaping, and spec-aligned HTTP timestamp parsing.
use super::{api::Params, *};
use anyhow::{Result, bail, ensure};
use axum::extract::RawQuery;
use serde_json::{Value, json};
use std::borrow::Cow;
use zm_promql::{
    ast::{
        BinOp, DurNode, DurOp, DurationExpr, Expr, MatchCardinality, MatrixSelector, StartOrEnd,
        SubqueryExpr, UnaryOp, ValueType, VectorMatching, VectorSelector, lookup_function,
    },
    format::format_float_fixed_go,
    matcher::{MatchOp, Matcher},
};

const MIN_TIME_FORMATTED: &str = "-292273086-05-16T16:47:06Z";
const MAX_TIME_FORMATTED: &str = "292277025-08-18T07:12:54.999999999Z";
const MIN_TIME_MS: i64 = -9_223_309_901_257_974_000;
const MAX_TIME_MS: i64 = 9_223_309_901_257_974_999;

/// Parse a Prometheus HTTP API timestamp (Unix seconds float, RFC3339Nano, or Go boundary strings).
pub(super) fn parse_http_timestamp(value: &str) -> Result<i64> {
    if value == MIN_TIME_FORMATTED {
        return Ok(MIN_TIME_MS);
    }
    if value == MAX_TIME_FORMATTED {
        return Ok(MAX_TIME_MS);
    }
    let ns = zm_promql::options::parse_http_time_ns(value)?;
    let ms = ns.div_euclid(1_000_000);
    i64::try_from(ms).map_err(|_| anyhow::anyhow!("cannot parse {value:?} to a valid timestamp"))
}

/// Prometheus 3.x `model.UnescapeName(name, model.ValueEncodingEscaping)` for `/label/{name}/values`.
/// If the input is not a valid `U__`-encoded name, returns it unchanged (matching Prometheus).
pub(super) fn unescape_label_name(name: &str) -> Cow<'_, str> {
    let Some(escaped) = name.strip_prefix("U__") else {
        return Cow::Borrowed(name);
    };
    let bytes = escaped.as_bytes();
    let mut out = String::with_capacity(escaped.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] != b'_' {
            let start = i;
            while i < bytes.len() && bytes[i] != b'_' {
                i += 1;
            }
            out.push_str(&escaped[start..i]);
            continue;
        }
        i += 1;
        if i >= bytes.len() {
            return Cow::Borrowed(name);
        }
        if bytes[i] == b'_' {
            out.push('_');
            i += 1;
            continue;
        }
        let mut code: u32 = 0;
        let mut digits = 0usize;
        let mut closed = false;
        while i < bytes.len() {
            let b = bytes[i];
            if b == b'_' {
                closed = digits > 0;
                i += 1;
                break;
            }
            if digits >= 6 {
                return Cow::Borrowed(name);
            }
            let hex = match b {
                b'0'..=b'9' => (b - b'0') as u32,
                b'a'..=b'f' => (b - b'a' + 10) as u32,
                b'A'..=b'F' => (b - b'A' + 10) as u32,
                _ => return Cow::Borrowed(name),
            };
            code = (code << 4) | hex;
            digits += 1;
            i += 1;
        }
        if !closed {
            return Cow::Borrowed(name);
        }
        let Some(ch) = char::from_u32(code) else {
            return Cow::Borrowed(name);
        };
        out.push(ch);
    }
    Cow::Owned(out)
}

pub(super) async fn format_query(RawQuery(raw): RawQuery, body: Bytes) -> Response {
    let p = Params::parse(raw, body);
    let query = p.get("query").unwrap_or("");
    match zm_promql::parse_expr(query) {
        Ok(expr) => success(format_expr(&expr)),
        Err(e) => error(
            StatusCode::BAD_REQUEST,
            "bad_data",
            format!("invalid parameter \"query\": {e}"),
        ),
    }
}

pub(super) async fn parse_query(RawQuery(raw): RawQuery, body: Bytes) -> Response {
    let p = Params::parse(raw, body);
    let query = p.get("query").unwrap_or("");
    match zm_promql::parse_expr(query) {
        Ok(expr) => success(translate_ast(&expr)),
        Err(e) => error(
            StatusCode::BAD_REQUEST,
            "bad_data",
            format!("invalid parameter \"query\": {e}"),
        ),
    }
}

fn is_legacy_metric_name(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_' || first == ':')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == ':')
}

fn is_legacy_label_name(s: &str) -> bool {
    let mut chars = s.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn quote_promql_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if c.is_control() => {
                use std::fmt::Write;
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn format_label_name(name: &str) -> Cow<'_, str> {
    if is_legacy_label_name(name) {
        Cow::Borrowed(name)
    } else {
        Cow::Owned(quote_promql_string(name))
    }
}

fn format_duration_ms(ms: i64) -> String {
    if ms == 0 {
        return "0s".into();
    }
    let neg = ms < 0;
    let mut rem = ms.unsigned_abs();
    let mut out = String::new();
    if neg {
        out.push('-');
    }
    const UNITS: &[(u64, &str)] = &[
        (365 * 24 * 3600 * 1000, "y"),
        (7 * 24 * 3600 * 1000, "w"),
        (24 * 3600 * 1000, "d"),
        (3600 * 1000, "h"),
        (60 * 1000, "m"),
        (1000, "s"),
        (1, "ms"),
    ];
    for &(unit_ms, suffix) in UNITS {
        if rem >= unit_ms {
            use std::fmt::Write;
            let _ = write!(out, "{}{suffix}", rem / unit_ms);
            rem %= unit_ms;
        }
    }
    out
}

fn dur_op_prec(op: DurOp) -> u8 {
    match op {
        DurOp::Add | DurOp::Sub => 1,
        DurOp::Mul | DurOp::Div | DurOp::Mod => 2,
        DurOp::Pow => 3,
    }
}

fn format_dur_node(node: &DurNode, outer_prec: u8) -> String {
    match node {
        DurNode::ConstSecs(v) => {
            let ms = (*v * 1000.0).round() as i64;
            format_duration_ms(ms)
        }
        DurNode::Step => "step()".into(),
        DurNode::Range => "range()".into(),
        DurNode::Neg(inner) => match inner.as_ref() {
            DurNode::Bin { .. } | DurNode::Neg(_) => format!("-({})", format_dur_node(inner, 0)),
            _ => format!("-{}", format_dur_node(inner, 0)),
        },
        DurNode::MinOf(args) => format!(
            "min_of({})",
            args.iter()
                .map(|a| format_dur_node(a, 0))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        DurNode::MaxOf(args) => format!(
            "max_of({})",
            args.iter()
                .map(|a| format_dur_node(a, 0))
                .collect::<Vec<_>>()
                .join(", ")
        ),
        DurNode::Bin { op, lhs, rhs } => {
            let prec = dur_op_prec(*op);
            let op_s = match op {
                DurOp::Add => "+",
                DurOp::Sub => "-",
                DurOp::Mul => "*",
                DurOp::Div => "/",
                DurOp::Mod => "%",
                DurOp::Pow => "^",
            };
            let lhs_prec = if *op == DurOp::Pow { prec + 1 } else { prec };
            let rhs_prec = match op {
                DurOp::Sub | DurOp::Div | DurOp::Mod => prec + 1,
                _ => prec,
            };
            let body = format!(
                "{} {op_s} {}",
                format_dur_node(lhs, lhs_prec),
                format_dur_node(rhs, rhs_prec)
            );
            if prec < outer_prec {
                format!("({body})")
            } else {
                body
            }
        }
    }
}

fn format_duration_expr(ms: i64, expr: Option<&DurationExpr>, is_offset: bool) -> String {
    match expr {
        Some(DurationExpr::Dynamic(node)) => format_dur_node(node, if is_offset { 4 } else { 0 }),
        _ => format_duration_ms(ms),
    }
}

fn format_modifiers(
    out: &mut String,
    timestamp_ms: Option<i64>,
    start_or_end: Option<StartOrEnd>,
    offset_ms: i64,
    offset_expr: Option<&DurationExpr>,
) {
    if let Some(soe) = start_or_end {
        out.push_str(match soe {
            StartOrEnd::Start => " @ start()",
            StartOrEnd::End => " @ end()",
        });
    } else if let Some(ts) = timestamp_ms {
        use std::fmt::Write;
        let _ = write!(out, " @ {:.3}", ts as f64 / 1000.0);
    }
    if offset_ms != 0 || offset_expr.is_some() {
        out.push_str(" offset ");
        out.push_str(&format_duration_expr(offset_ms, offset_expr, true));
    }
}

fn format_vector_selector_core(vs: &VectorSelector) -> String {
    let mut out = String::new();
    let inline_name = !vs.name.is_empty() && is_legacy_metric_name(&vs.name);
    if inline_name {
        out.push_str(&vs.name);
    }
    let mut parts = Vec::new();
    if !inline_name && !vs.name.is_empty() {
        parts.push(quote_promql_string(&vs.name));
    }
    for m in &vs.matchers {
        if m.name == crate::model::NAME
            && m.op == MatchOp::Equal as u8
            && !m.value.is_empty()
            && m.value == vs.name
        {
            continue;
        }
        let op = MatchOp::from_u8(m.op).map_or("=", MatchOp::as_str);
        parts.push(format!(
            "{}{op}{}",
            format_label_name(&m.name),
            quote_promql_string(&m.value)
        ));
    }
    if !parts.is_empty() || !inline_name {
        out.push('{');
        out.push_str(&parts.join(", "));
        out.push('}');
    }
    out
}

fn prints_with_sign(expr: &Expr) -> bool {
    match expr {
        Expr::NumberLiteral(v, _) => v.is_sign_negative() || (*v == f64::INFINITY),
        Expr::Unary { .. } => true,
        _ => false,
    }
}

pub(super) fn format_expr(expr: &Expr) -> String {
    match expr {
        Expr::NumberLiteral(v, _) => format_float_fixed_go(*v),
        Expr::StringLiteral(s, _, _) => quote_promql_string(s),
        Expr::Paren(inner, _) => format!("({})", format_expr(inner)),
        Expr::Unary { op, expr, .. } => {
            if let Expr::NumberLiteral(v, _) = expr.as_ref()
                && *v == f64::INFINITY
            {
                return match op {
                    UnaryOp::Add => "+Inf".into(),
                    UnaryOp::Sub => "-Inf".into(),
                };
            }
            let sym = match op {
                UnaryOp::Add => "+",
                UnaryOp::Sub => "-",
            };
            format!("{sym}{}", format_expr(expr))
        }
        Expr::VectorSelector(vs) => {
            let mut out = format_vector_selector_core(vs);
            if vs.anchored {
                out.push_str(" anchored");
            }
            if vs.smoothed {
                out.push_str(" smoothed");
            }
            format_modifiers(
                &mut out,
                vs.timestamp_ms,
                vs.start_or_end,
                vs.offset_ms,
                vs.offset_expr.as_ref(),
            );
            out
        }
        Expr::MatrixSelector(MatrixSelector {
            vector,
            range_ms,
            range_expr,
            ..
        }) => {
            let mut out = format_vector_selector_core(vector);
            out.push('[');
            out.push_str(&format_duration_expr(*range_ms, range_expr.as_ref(), false));
            out.push(']');
            if vector.anchored {
                out.push_str(" anchored");
            }
            if vector.smoothed {
                out.push_str(" smoothed");
            }
            format_modifiers(
                &mut out,
                vector.timestamp_ms,
                vector.start_or_end,
                vector.offset_ms,
                vector.offset_expr.as_ref(),
            );
            out
        }
        Expr::Subquery(SubqueryExpr {
            expr,
            range_ms,
            range_expr,
            step_ms,
            step_expr,
            offset_ms,
            offset_expr,
            timestamp_ms,
            start_or_end,
            ..
        }) => {
            let mut out = format!(
                "{}[{}:",
                format_expr(expr),
                format_duration_expr(*range_ms, range_expr.as_ref(), false)
            );
            if *step_ms != 0 || step_expr.is_some() {
                out.push_str(&format_duration_expr(*step_ms, step_expr.as_ref(), false));
            }
            out.push(']');
            format_modifiers(
                &mut out,
                *timestamp_ms,
                *start_or_end,
                *offset_ms,
                offset_expr.as_ref(),
            );
            out
        }
        Expr::Binary {
            op,
            lhs,
            rhs,
            matching,
            return_bool,
            ..
        } => {
            let lhs_str = if *op == BinOp::Pow && prints_with_sign(lhs) {
                format!("({})", format_expr(lhs))
            } else {
                format_expr(lhs)
            };
            let mut out = format!("{lhs_str} {}", op.as_str());
            if *return_bool {
                out.push_str(" bool");
            }
            if lhs.value_type() == ValueType::Vector
                && rhs.value_type() == ValueType::Vector
                && let Some(VectorMatching {
                    card,
                    matching_labels,
                    on,
                    include,
                    ..
                }) = matching
            {
                let labels_str = matching_labels
                    .iter()
                    .map(|l| format_label_name(l).into_owned())
                    .collect::<Vec<_>>()
                    .join(", ");
                if *on
                    || !matching_labels.is_empty()
                    || matches!(
                        card,
                        MatchCardinality::ManyToOne | MatchCardinality::OneToMany
                    )
                {
                    let clause = if *on { "on" } else { "ignoring" };
                    out.push_str(&format!(" {clause} ({labels_str})"));
                }
                let inc_str = include
                    .iter()
                    .map(|l| format_label_name(l).into_owned())
                    .collect::<Vec<_>>()
                    .join(", ");
                match card {
                    MatchCardinality::ManyToOne => {
                        out.push_str(&format!(" group_left ({inc_str})"));
                    }
                    MatchCardinality::OneToMany => {
                        out.push_str(&format!(" group_right ({inc_str})"));
                    }
                    MatchCardinality::OneToOne | MatchCardinality::ManyToMany => {}
                }
            }
            out.push(' ');
            out.push_str(&format_expr(rhs));
            out
        }
        Expr::Aggregate {
            op,
            expr,
            param,
            grouping,
            without,
            ..
        } => {
            let mut out = op.as_str().to_owned();
            if *without || !grouping.is_empty() {
                let clause = if *without { "without" } else { "by" };
                let labels = grouping
                    .iter()
                    .map(|l| format_label_name(l).into_owned())
                    .collect::<Vec<_>>()
                    .join(", ");
                out.push_str(&format!(" {clause} ({labels}) "));
            }
            out.push('(');
            if let Some(p) = param {
                out.push_str(&format_expr(p));
                out.push_str(", ");
            }
            out.push_str(&format_expr(expr));
            out.push(')');
            out
        }
        Expr::Call { func, args, .. } => {
            let formatted = args.iter().map(format_expr).collect::<Vec<_>>().join(", ");
            format!("{func}({formatted})")
        }
    }
}

fn translate_matchers(matchers: &[Matcher]) -> Value {
    Value::Array(
        matchers
            .iter()
            .map(|m| {
                let op = MatchOp::from_u8(m.op).map_or("=", MatchOp::as_str);
                json!({
                    "name": m.name,
                    "value": m.value,
                    "type": op,
                })
            })
            .collect(),
    )
}

fn translate_start_or_end(soe: Option<StartOrEnd>) -> Value {
    match soe {
        None => Value::Null,
        Some(StartOrEnd::Start) => Value::String("start".into()),
        Some(StartOrEnd::End) => Value::String("end".into()),
    }
}

fn translate_dur_node(node: &DurNode) -> Value {
    match node {
        DurNode::ConstSecs(v) => json!({
            "type": "numberLiteral",
            "val": format_float_fixed_go(*v),
            "duration": true,
        }),
        DurNode::Step => json!({
            "type": "durationExpr",
            "op": "step",
            "lhs": Value::Null,
            "rhs": Value::Null,
            "wrapped": false,
        }),
        DurNode::Range => json!({
            "type": "durationExpr",
            "op": "range",
            "lhs": Value::Null,
            "rhs": Value::Null,
            "wrapped": false,
        }),
        DurNode::Neg(inner) => json!({
            "type": "durationExpr",
            "op": "-",
            "lhs": Value::Null,
            "rhs": translate_dur_node(inner),
            "wrapped": false,
        }),
        DurNode::MinOf(args) => translate_dur_minmax("min_of", args),
        DurNode::MaxOf(args) => translate_dur_minmax("max_of", args),
        DurNode::Bin { op, lhs, rhs } => {
            let op_s = match op {
                DurOp::Add => "+",
                DurOp::Sub => "-",
                DurOp::Mul => "*",
                DurOp::Div => "/",
                DurOp::Mod => "%",
                DurOp::Pow => "^",
            };
            json!({
                "type": "durationExpr",
                "op": op_s,
                "lhs": translate_dur_node(lhs),
                "rhs": translate_dur_node(rhs),
                "wrapped": false,
            })
        }
    }
}

fn translate_dur_minmax(op: &str, args: &[DurNode]) -> Value {
    let mut it = args.iter().map(translate_dur_node);
    let Some(first) = it.next() else {
        return json!({
            "type": "durationExpr",
            "op": op,
            "lhs": Value::Null,
            "rhs": Value::Null,
            "wrapped": false,
        });
    };
    let Some(second) = it.next() else {
        return json!({
            "type": "durationExpr",
            "op": op,
            "lhs": first,
            "rhs": Value::Null,
            "wrapped": false,
        });
    };
    it.fold(
        json!({
            "type": "durationExpr",
            "op": op,
            "lhs": first,
            "rhs": second,
            "wrapped": false,
        }),
        |acc, next| {
            json!({
                "type": "durationExpr",
                "op": op,
                "lhs": acc,
                "rhs": next,
                "wrapped": false,
            })
        },
    )
}

fn translate_duration_expr(expr: Option<&DurationExpr>) -> Value {
    match expr {
        Some(DurationExpr::Dynamic(node)) => translate_dur_node(node),
        _ => Value::Null,
    }
}

fn cardinality_str(card: MatchCardinality) -> &'static str {
    match card {
        MatchCardinality::OneToOne => "one-to-one",
        MatchCardinality::ManyToOne => "many-to-one",
        MatchCardinality::OneToMany => "one-to-many",
        MatchCardinality::ManyToMany => "many-to-many",
    }
}

pub(super) fn translate_ast(expr: &Expr) -> Value {
    match expr {
        Expr::Aggregate {
            op,
            expr,
            param,
            grouping,
            without,
            ..
        } => json!({
            "type": "aggregation",
            "op": op.as_str(),
            "expr": translate_ast(expr),
            "param": param.as_deref().map_or(Value::Null, translate_ast),
            "grouping": grouping,
            "without": without,
        }),
        Expr::Binary {
            op,
            lhs,
            rhs,
            matching,
            return_bool,
            ..
        } => {
            let matching_json =
                if lhs.value_type() == ValueType::Vector && rhs.value_type() == ValueType::Vector {
                    match matching {
                        Some(VectorMatching {
                            card,
                            matching_labels,
                            on,
                            include,
                            ..
                        }) => json!({
                            "card": cardinality_str(*card),
                            "labels": matching_labels,
                            "on": on,
                            "include": include,
                            "fillValues": {
                                "lhs": Value::Null,
                                "rhs": Value::Null,
                            },
                        }),
                        None => {
                            let card = if matches!(op, BinOp::And | BinOp::Or | BinOp::Unless) {
                                "many-to-many"
                            } else {
                                "one-to-one"
                            };
                            json!({
                                "card": card,
                                "labels": [],
                                "on": false,
                                "include": [],
                                "fillValues": {
                                    "lhs": Value::Null,
                                    "rhs": Value::Null,
                                },
                            })
                        }
                    }
                } else {
                    Value::Null
                };
            json!({
                "type": "binaryExpr",
                "op": op.as_str(),
                "lhs": translate_ast(lhs),
                "rhs": translate_ast(rhs),
                "matching": matching_json,
                "bool": return_bool,
            })
        }
        Expr::Call { func, args, .. } => {
            let func_meta = if let Some(spec) = lookup_function(func) {
                json!({
                    "name": spec.name,
                    "argTypes": spec.arg_types.iter().map(|t| t.as_str()).collect::<Vec<_>>(),
                    "variadic": spec.variadic,
                    "returnType": spec.return_type.as_str(),
                })
            } else {
                json!({
                    "name": func,
                    "argTypes": [],
                    "variadic": 0,
                    "returnType": "vector",
                })
            };
            json!({
                "type": "call",
                "func": func_meta,
                "args": args.iter().map(translate_ast).collect::<Vec<_>>(),
            })
        }
        Expr::MatrixSelector(MatrixSelector {
            vector,
            range_ms,
            range_expr,
            ..
        }) => json!({
            "type": "matrixSelector",
            "name": vector.name,
            "range": range_ms,
            "rangeExpr": translate_duration_expr(range_expr.as_ref()),
            "offset": vector.offset_ms,
            "offsetExpr": translate_duration_expr(vector.offset_expr.as_ref()),
            "matchers": translate_matchers(&vector.matchers),
            "timestamp": vector.timestamp_ms,
            "startOrEnd": translate_start_or_end(vector.start_or_end),
            "anchored": vector.anchored,
            "smoothed": vector.smoothed,
        }),
        Expr::Subquery(SubqueryExpr {
            expr,
            range_ms,
            range_expr,
            step_ms,
            step_expr,
            offset_ms,
            offset_expr,
            timestamp_ms,
            start_or_end,
            ..
        }) => json!({
            "type": "subquery",
            "expr": translate_ast(expr),
            "range": range_ms,
            "rangeExpr": translate_duration_expr(range_expr.as_ref()),
            "offset": offset_ms,
            "offsetExpr": translate_duration_expr(offset_expr.as_ref()),
            "step": step_ms,
            "stepExpr": translate_duration_expr(step_expr.as_ref()),
            "timestamp": timestamp_ms,
            "startOrEnd": translate_start_or_end(*start_or_end),
        }),
        Expr::NumberLiteral(v, _) => json!({
            "type": "numberLiteral",
            "val": format_float_fixed_go(*v),
        }),
        Expr::Paren(inner, _) => json!({
            "type": "parenExpr",
            "expr": translate_ast(inner),
        }),
        Expr::StringLiteral(s, _, _) => json!({
            "type": "stringLiteral",
            "val": s,
        }),
        Expr::Unary { op, expr, .. } => json!({
            "type": "unaryExpr",
            "op": match op { UnaryOp::Add => "+", UnaryOp::Sub => "-" },
            "expr": translate_ast(expr),
        }),
        Expr::VectorSelector(vs) => json!({
            "type": "vectorSelector",
            "name": vs.name,
            "offset": vs.offset_ms,
            "offsetExpr": translate_duration_expr(vs.offset_expr.as_ref()),
            "matchers": translate_matchers(&vs.matchers),
            "timestamp": vs.timestamp_ms,
            "startOrEnd": translate_start_or_end(vs.start_or_end),
            "anchored": vs.anchored,
            "smoothed": vs.smoothed,
        }),
    }
}

/// Validate and normalize a `/label/{name}/values` path parameter per Prometheus 3.17.0.
pub(super) fn normalize_label_name(raw: &str) -> Result<String> {
    let name = unescape_label_name(raw);
    ensure!(!name.is_empty(), "invalid label name: {raw:?}");
    Ok(name.into_owned())
}

/// Validate optional `limit_per_metric` parameter on `/api/v1/metadata`.
pub(super) fn parse_metadata_limit(val: Option<&str>, param: &str) -> Result<Option<i64>> {
    match val {
        None | Some("") => Ok(None),
        Some(s) => match s.parse::<i64>() {
            Ok(n) => Ok(Some(n)),
            Err(_) => bail!("{param} must be a number"),
        },
    }
}
