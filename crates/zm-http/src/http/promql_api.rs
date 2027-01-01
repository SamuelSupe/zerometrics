//! Prometheus 3.17.0 HTTP API v1: `/format_query`, `/parse_query`, `U__`, timestamps.
use super::{api::Params, *};
use std::{borrow::Cow, fmt::Write};
use zm_promql::{ast::*, format::format_float_fixed_go as fmt_f, matcher::MatchOp};

const DUR_OPS: [&str; 6] = ["+", "-", "*", "/", "%", "^"];

pub(super) fn parse_http_timestamp(v: &str) -> Result<i64> {
    match v {
        "-292273086-05-16T16:47:06Z" => Ok(-9_223_309_901_257_974_000),
        "292277025-08-18T07:12:54.999999999Z" => Ok(9_223_309_901_257_974_999),
        _ => {
            let ns = zm_promql::options::parse_http_time_ns(v)?.div_euclid(1_000_000);
            i64::try_from(ns)
                .map_err(|_| anyhow::anyhow!("cannot parse {v:?} to a valid timestamp"))
        }
    }
}
pub(super) fn unescape_label_name(name: &str) -> Cow<'_, str> {
    let Some(mut r) = name.strip_prefix("U__") else {
        return Cow::Borrowed(name);
    };
    let mut o = String::with_capacity(r.len());
    while let Some(i) = r.find('_') {
        o.push_str(&r[..i]);
        r = &r[i + 1..];
        if let Some(a) = r.strip_prefix('_') {
            o.push('_');
            r = a;
        } else if let Some((h, a)) = r.split_once('_')
            && (1..=6).contains(&h.len())
            && h.bytes().all(|b| b.is_ascii_hexdigit())
            && let Some(c) = u32::from_str_radix(h, 16).ok().and_then(char::from_u32)
        {
            o.push(c);
            r = a;
        } else {
            return Cow::Borrowed(name);
        }
    }
    o.push_str(r);
    Cow::Owned(o)
}
pub(super) fn normalize_label_name(raw: &str) -> Result<String> {
    let n = unescape_label_name(raw);
    ensure!(!n.is_empty(), "invalid label name: {raw:?}");
    Ok(n.into_owned())
}
fn eval_query<T: Serialize>(r: Option<String>, b: Bytes, f: fn(&Expr) -> T) -> Response {
    let q = Params::parse(r, b);
    match zm_promql::parse_expr(q.get("query").unwrap_or("")) {
        Ok(e) => success(f(&e)),
        Err(e) => bad(format!("invalid parameter \"query\": {e}")),
    }
}
pub(super) async fn format_query(RawQuery(r): RawQuery, b: Bytes) -> Response {
    eval_query(r, b, format_expr)
}
pub(super) async fn parse_query(RawQuery(r): RawQuery, b: Bytes) -> Response {
    eval_query(r, b, translate_ast)
}

fn legacy(s: &str, col: bool) -> bool {
    let ok = |(i, b): (usize, u8)| {
        b.is_ascii_alphabetic() || b == b'_' || (col && b == b':') || (i > 0 && b.is_ascii_digit())
    };
    !s.is_empty() && s.bytes().enumerate().all(ok)
}
fn quote(s: &str) -> String {
    let mut o = String::from('"');
    for c in s.chars() {
        if let Some(i) = "\\\"\n\r\t".find(c) {
            let _ = write!(o, "\\{}", ['\\', '"', 'n', 'r', 't'][i]);
        } else if c.is_control() {
            let _ = write!(o, "\\x{:02x}", c as u32);
        } else {
            o.push(c);
        }
    }
    o.push('"');
    o
}
fn join<T>(xs: &[T], f: impl Fn(&T) -> String) -> String {
    xs.iter().map(f).collect::<Vec<_>>().join(", ")
}
fn lbl(n: &str) -> String {
    if legacy(n, false) { n.into() } else { quote(n) }
}
fn lbls(xs: &[String]) -> String {
    join(xs, |s| lbl(s))
}
fn mop(op: u8) -> &'static str {
    MatchOp::from_u8(op).map_or("=", MatchOp::as_str)
}
fn is_vv(l: &Expr, r: &Expr) -> bool {
    l.value_type() == ValueType::Vector && r.value_type() == ValueType::Vector
}

fn dur_ms(ms: i64) -> String {
    let mut r = ms.unsigned_abs();
    let mut o = String::from(if ms < 0 { "-" } else { "" });
    let us = [31_536_000u64, 604_800, 86_400, 3_600, 60, 1];
    for (u, s) in us.into_iter().zip(["y", "w", "d", "h", "m", "s"]) {
        if r >= u * 1000 {
            let _ = write!(o, "{}{s}", r / (u * 1000));
            r %= u * 1000;
        }
    }
    if r > 0 {
        let _ = write!(o, "{r}ms");
    }
    if o.is_empty() { "0s".into() } else { o }
}
fn fmt_dn(n: &DurNode, outer: u8) -> String {
    match n {
        DurNode::ConstSecs(v) => dur_ms((*v * 1000.0).round() as i64),
        DurNode::Step => "step()".into(),
        DurNode::Range => "range()".into(),
        DurNode::Neg(i) => {
            let s = fmt_dn(i, 0);
            let p = matches!(i.as_ref(), DurNode::Bin { .. } | DurNode::Neg(_));
            format!("-{}", if p { format!("({s})") } else { s })
        }
        DurNode::MinOf(a) | DurNode::MaxOf(a) => {
            let tag = ["max_of", "min_of"][matches!(n, DurNode::MinOf(_)) as usize];
            format!("{tag}({})", join(a, |x| fmt_dn(x, 0)))
        }
        DurNode::Bin { op, lhs, rhs } => {
            let (p, sym) = ([1, 1, 2, 2, 2, 3][*op as usize], DUR_OPS[*op as usize]);
            let lp = p + u8::from(*op == DurOp::Pow);
            let rp = p + u8::from(matches!(op, DurOp::Sub | DurOp::Div | DurOp::Mod));
            let s = format!("{} {sym} {}", fmt_dn(lhs, lp), fmt_dn(rhs, rp));
            if p < outer { format!("({s})") } else { s }
        }
    }
}
fn dur(ms: i64, e: &Option<DurationExpr>, off: bool) -> String {
    if let Some(DurationExpr::Dynamic(n)) = e {
        fmt_dn(n, if off { 4 } else { 0 })
    } else {
        dur_ms(ms)
    }
}
fn mods(ts: Option<i64>, soe: Option<StartOrEnd>, off: i64, oe: &Option<DurationExpr>) -> String {
    let mut o = match (soe, ts) {
        (Some(s), _) => format!(" @ {}()", ["start", "end"][s as usize]),
        (None, Some(t)) => format!(" @ {:.3}", t as f64 / 1000.0),
        _ => String::new(),
    };
    if off != 0 || oe.is_some() {
        let _ = write!(o, " offset {}", dur(off, oe, true));
    }
    o
}
fn fmt_sel(vs: &VectorSelector, range: Option<(i64, &Option<DurationExpr>)>) -> String {
    let inl = !vs.name.is_empty() && legacy(&vs.name, true);
    let mut ps = Vec::new();
    if !inl && !vs.name.is_empty() {
        ps.push(quote(&vs.name));
    }
    for m in &vs.matchers {
        let eq = m.op == MatchOp::Equal as u8 && !m.value.is_empty() && m.value == vs.name;
        if !(m.name == model::NAME && eq) {
            ps.push(format!("{}{}{}", lbl(&m.name), mop(m.op), quote(&m.value)));
        }
    }
    let h = if inl { vs.name.as_str() } else { "" };
    let b = if !ps.is_empty() || !inl {
        format!("{{{}}}", ps.join(", "))
    } else {
        String::new()
    };
    let r = range.map_or(String::new(), |(ms, e)| format!("[{}]", dur(ms, e, false)));
    let a = ["", " anchored"][vs.anchored as usize];
    let s = ["", " smoothed"][vs.smoothed as usize];
    let (ts, soe, off) = (vs.timestamp_ms, vs.start_or_end, vs.offset_ms);
    let m = mods(ts, soe, off, &vs.offset_expr);
    format!("{h}{b}{r}{a}{s}{m}")
}
pub(super) fn format_expr(e: &Expr) -> String {
    use {Expr::*, MatchCardinality as C};
    let f = format_expr;
    match e {
        NumberLiteral(v, _) => fmt_f(*v),
        StringLiteral(s, _, _) => quote(s),
        Paren(i, _) => format!("({})", f(i)),
        Unary { op, expr, .. } => {
            let inf = matches!(expr.as_ref(), NumberLiteral(v, _) if *v == f64::INFINITY);
            let s = ["+", "-"][*op as usize];
            format!("{s}{}", if inf { "Inf".into() } else { f(expr) })
        }
        VectorSelector(vs) => fmt_sel(vs, None),
        MatrixSelector(ms) => fmt_sel(&ms.vector, Some((ms.range_ms, &ms.range_expr))),
        Subquery(sq) => {
            let r = dur(sq.range_ms, &sq.range_expr, false);
            let st = if sq.step_ms != 0 || sq.step_expr.is_some() {
                dur(sq.step_ms, &sq.step_expr, false)
            } else {
                String::new()
            };
            let (ts, soe, off) = (sq.timestamp_ms, sq.start_or_end, sq.offset_ms);
            let m = mods(ts, soe, off, &sq.offset_expr);
            format!("{}[{r}:{st}]{m}", f(&sq.expr))
        }
        Binary {
            op,
            lhs: l,
            rhs: r,
            matching: mg,
            return_bool: rb,
            ..
        } => {
            let neg = matches!(l.as_ref(), NumberLiteral(v, _) if v.is_sign_negative() || *v == f64::INFINITY);
            let wrap = *op == BinOp::Pow && (neg || matches!(l.as_ref(), Unary { .. }));
            let s = f(l);
            let ls = if wrap { format!("({s})") } else { s };
            let mut m = String::new();
            if is_vv(l, r)
                && let Some(v) = mg
            {
                let kw = ["ignoring", "on"][v.on as usize];
                let need = v.on
                    || !v.matching_labels.is_empty()
                    || matches!(v.card, C::ManyToOne | C::OneToMany);
                if need {
                    let _ = write!(m, " {kw} ({})", lbls(&v.matching_labels));
                }
                let g = ["", "group_left", "group_right", ""][v.card as usize];
                if !g.is_empty() {
                    let _ = write!(m, " {g} ({})", lbls(&v.include));
                }
            }
            let b = ["", " bool"][*rb as usize];
            format!("{ls} {}{b}{m} {}", op.as_str(), f(r))
        }
        Aggregate {
            op,
            expr: x,
            param: p,
            grouping: g,
            without: w,
            ..
        } => {
            let kw = ["by", "without"][*w as usize];
            let gs = if *w || !g.is_empty() {
                format!(" {kw} ({}) ", lbls(g))
            } else {
                String::new()
            };
            let ps = p
                .as_deref()
                .map_or(String::new(), |v| format!("{}, ", f(v)));
            format!("{}{gs}({ps}{})", op.as_str(), f(x))
        }
        Call { func, args, .. } => format!("{func}({})", join(args, f)),
    }
}
fn dobj(op: &str, l: Value, r: Value) -> Value {
    json!({"type": "durationExpr", "op": op, "lhs": l, "rhs": r, "wrapped": false})
}
fn tr_dn(n: &DurNode) -> Value {
    match n {
        DurNode::ConstSecs(v) => {
            json!({"type": "numberLiteral", "val": fmt_f(*v), "duration": true})
        }
        DurNode::Step => dobj("step", Value::Null, Value::Null),
        DurNode::Range => dobj("range", Value::Null, Value::Null),
        DurNode::Neg(i) => dobj("-", Value::Null, tr_dn(i)),
        DurNode::MinOf(a) | DurNode::MaxOf(a) => {
            let op = ["max_of", "min_of"][matches!(n, DurNode::MinOf(_)) as usize];
            if a.len() <= 1 {
                dobj(op, a.first().map_or(Value::Null, tr_dn), Value::Null)
            } else {
                a.iter().map(tr_dn).reduce(|l, r| dobj(op, l, r)).unwrap()
            }
        }
        DurNode::Bin { op, lhs, rhs } => dobj(DUR_OPS[*op as usize], tr_dn(lhs), tr_dn(rhs)),
    }
}
fn tr_dur(e: &Option<DurationExpr>) -> Value {
    if let Some(DurationExpr::Dynamic(n)) = e {
        tr_dn(n)
    } else {
        Value::Null
    }
}
fn tr_soe(s: Option<StartOrEnd>) -> Value {
    s.map_or(Value::Null, |x| ["start", "end"][x as usize].into())
}
fn tr_sel(vs: &VectorSelector, range: Option<(i64, &Option<DurationExpr>)>) -> Value {
    let m = |m: &zm_promql::matcher::Matcher| json!({"name": m.name, "value": m.value, "type": mop(m.op)});
    let ms: Vec<_> = vs.matchers.iter().map(m).collect();
    let ty = ["vectorSelector", "matrixSelector"][range.is_some() as usize];
    let mut v = json!({"type": ty, "name": vs.name, "offset": vs.offset_ms, "offsetExpr": tr_dur(&vs.offset_expr), "matchers": ms, "timestamp": vs.timestamp_ms, "startOrEnd": tr_soe(vs.start_or_end), "anchored": vs.anchored, "smoothed": vs.smoothed});
    if let Some((r, re)) = range {
        (v["range"], v["rangeExpr"]) = (json!(r), tr_dur(re));
    }
    v
}
pub(super) fn translate_ast(e: &Expr) -> Value {
    use Expr::*;
    let tr = translate_ast;
    match e {
        Aggregate {
            op,
            expr: x,
            param: p,
            grouping: g,
            without: w,
            ..
        } => {
            json!({"type": "aggregation", "op": op.as_str(), "expr": tr(x), "param": p.as_deref().map_or(Value::Null, tr), "grouping": g, "without": w})
        }
        Binary {
            op,
            lhs: l,
            rhs: r,
            matching: mg,
            return_bool: rb,
            ..
        } => {
            let cs = ["one-to-one", "many-to-one", "one-to-many", "many-to-many"];
            let m = is_vv(l, r).then(|| {
                let (c, ls, on, inc) = mg.as_ref().map_or_else(
                    || (cs[if op.is_set() { 3 } else { 0 }], &[][..], false, &[][..]),
                    |v| (cs[v.card as usize], &v.matching_labels[..], v.on, &v.include[..]),
                );
                json!({"card": c, "labels": ls, "on": on, "include": inc, "fillValues": {"lhs": null, "rhs": null}})
            });
            json!({"type": "binaryExpr", "op": op.as_str(), "lhs": tr(l), "rhs": tr(r), "matching": m, "bool": rb})
        }
        Call { func, args, .. } => {
            let f = lookup_function(func).map_or_else(
                || json!({"name": func, "argTypes": [], "variadic": 0, "returnType": "vector"}),
                |s| json!({"name": s.name, "argTypes": s.arg_types.iter().map(|t| t.as_str()).collect::<Vec<_>>(), "variadic": s.variadic, "returnType": s.return_type.as_str()}),
            );
            json!({"type": "call", "func": f, "args": args.iter().map(tr).collect::<Vec<_>>()})
        }
        VectorSelector(vs) => tr_sel(vs, None),
        MatrixSelector(ms) => tr_sel(&ms.vector, Some((ms.range_ms, &ms.range_expr))),
        Subquery(sq) => {
            json!({"type": "subquery", "expr": tr(&sq.expr), "range": sq.range_ms, "rangeExpr": tr_dur(&sq.range_expr), "offset": sq.offset_ms, "offsetExpr": tr_dur(&sq.offset_expr), "step": sq.step_ms, "stepExpr": tr_dur(&sq.step_expr), "timestamp": sq.timestamp_ms, "startOrEnd": tr_soe(sq.start_or_end)})
        }
        NumberLiteral(v, _) => json!({"type": "numberLiteral", "val": fmt_f(*v)}),
        Paren(i, _) => json!({"type": "parenExpr", "expr": tr(i)}),
        StringLiteral(s, _, _) => json!({"type": "stringLiteral", "val": s}),
        Unary { op, expr, .. } => {
            json!({"type": "unaryExpr", "op": (["+", "-"][*op as usize]), "expr": tr(expr)})
        }
    }
}
