//! PromQL 3.17.0 recursive-descent + Pratt parser, static type-checker, and cluster batch plan extractor.
use crate::{
    aggregators::MAX_INT64_F64,
    ast::*,
    lexer::{Token, TokenKind as T, tokenize},
    matcher::{CompiledSelector, MatchOp, Matcher},
    options::{DEFAULT_LOOKBACK_MS, SAMPLE_LIMIT},
    value::WindowOp as W,
};
use anyhow::{Result, anyhow, bail, ensure};
use std::collections::HashSet;

pub const MAX_AST_DEPTH: usize = 128;

pub fn parse_expr(input: &str) -> Result<Expr> {
    let mut p = Parser::start(input)?;
    let mut expr = p.parse_expr(0)?;
    p.ensure_eof()?;
    check_node(input, &mut expr)?;
    Ok(expr)
}
pub fn parse_metric_selector(input: &str) -> Result<CompiledSelector> {
    let mut p = Parser::start(input)?;
    let vs = p.parse_selector_start(true)?;
    p.ensure_eof()?;
    let sel = CompiledSelector::from_matchers(vs.matchers)?;
    if !sel.has_non_empty_matcher() {
        bail!("vector selector must contain at least one non-empty matcher");
    }
    Ok(sel)
}
fn empty_selector(name: String, pos: usize) -> VectorSelector {
    let mut matchers = Vec::new();
    if !name.is_empty() {
        matchers.push(Matcher::new("__name__", MatchOp::Equal, name.clone()));
    }
    VectorSelector {
        name,
        matchers,
        pos,
        ..Default::default()
    }
}
pub(crate) fn line_col(src: &str, pos: usize) -> (usize, usize) {
    let p = &src[..pos.min(src.len())];
    let tail = p.rfind('\n').map_or(p, |i| &p[i + 1..]);
    let line = p.bytes().filter(|&b| b == b'\n').count() + 1;
    (line, tail.chars().count() + 1)
}

struct Parser<'a> {
    input: &'a str,
    tokens: Vec<Token>,
    pos: usize,
    depth: usize,
}
impl<'a> Parser<'a> {
    fn start(input: &'a str) -> Result<Self> {
        let p = Self {
            input,
            tokens: tokenize(input)?,
            pos: 0,
            depth: 0,
        };
        if p.at_eof() {
            bail!("unknown position: parse error: no expression found in input");
        }
        Ok(p)
    }
    fn err_at(&self, pos: usize, msg: impl std::fmt::Display) -> anyhow::Error {
        let (l, c) = line_col(self.input, pos);
        anyhow!("{l}:{c}: parse error: {msg}")
    }
    fn check_depth(&self, extra: usize, pos: usize) -> Result<()> {
        if self.depth + extra > MAX_AST_DEPTH {
            return Err(self.err_at(pos, "expression exceeds maximum nesting depth"));
        }
        Ok(())
    }
    fn with_depth<R>(&mut self, f: impl FnOnce(&mut Self) -> Result<R>) -> Result<R> {
        self.depth += 1;
        self.check_depth(0, self.peek().pos)?;
        let res = f(self);
        self.depth = self.depth.saturating_sub(1);
        res
    }
    fn peek(&self) -> &Token {
        &self.tokens[self.pos.min(self.tokens.len() - 1)]
    }
    fn peek_n(&self, n: usize) -> &Token {
        &self.tokens[(self.pos + n).min(self.tokens.len() - 1)]
    }
    fn at_eof(&self) -> bool {
        self.peek().kind == T::Eof
    }
    fn ensure_eof(&self) -> Result<()> {
        if !self.at_eof() {
            let (k, p) = (&self.peek().kind, self.peek().pos);
            return Err(self.err_at(p, format_args!("unexpected token {k:?}")));
        }
        Ok(())
    }
    fn next(&mut self) -> Token {
        let tok = self.peek().clone();
        self.pos += usize::from(self.pos + 1 < self.tokens.len());
        tok
    }
    fn expect(&mut self, exp: T) -> Result<()> {
        let t = self.next();
        let (k, p) = (t.kind, t.pos);
        ensure!(k == exp, "expected {exp:?}, got {k:?} at position {p}");
        Ok(())
    }
    fn eat_if(&mut self, hit: bool) -> bool {
        if hit {
            self.next();
        }
        hit
    }
    fn eat(&mut self, kind: T) -> bool {
        self.eat_if(self.peek().kind == kind)
    }
    fn expect_rparen(&mut self) -> Result<()> {
        if !self.eat(T::RParen) {
            return Err(self.err_at(self.peek().pos, "unclosed left parenthesis"));
        }
        Ok(())
    }
    fn kw_at(&self, n: usize, kw: &str) -> bool {
        matches!(&self.peek_n(n).kind, T::Ident(s) if s.eq_ignore_ascii_case(kw))
    }
    fn eat_kw(&mut self, kw: &str) -> bool {
        self.eat_if(self.kw_at(0, kw))
    }
    fn eat_pair(&mut self, a: &str, b: &str) -> Option<bool> {
        self.eat_kw(a)
            .then_some(true)
            .or_else(|| self.eat_kw(b).then_some(false))
    }
    fn eat_sign(&mut self) -> Option<bool> {
        let neg = match self.peek().kind {
            T::Sub => true,
            T::Add => false,
            _ => return None,
        };
        self.next();
        Some(neg)
    }
    fn parse_selector_start(&mut self, strict: bool) -> Result<VectorSelector> {
        let pos = self.peek().pos;
        match self.peek().kind.clone() {
            T::LBrace => self.parse_brace_selector(None, pos),
            T::Ident(name) => {
                const KWS: &str = "bool on ignoring group_left group_right atan2";
                if KWS.split(' ').any(|k| k.eq_ignore_ascii_case(&name)) {
                    ensure!(!strict, "invalid metric name {name:?}");
                    bail!("unexpected keyword {name:?} at position {pos}");
                }
                self.next();
                match self.peek().kind {
                    T::LBrace => self.parse_brace_selector(Some(name), pos),
                    _ => Ok(empty_selector(name, pos)),
                }
            }
            other => bail!("expected metric selector, got {other:?}"),
        }
    }
    fn parse_label(&mut self, grouping: bool) -> Result<String> {
        let pos = self.peek().pos;
        match self.next().kind {
            T::String(s, raw) => {
                if s.is_empty() || std::str::from_utf8(&raw).is_err() {
                    if grouping {
                        let m = format_args!("invalid label name for grouping: {s:?}");
                        return Err(self.err_at(pos, m));
                    }
                    bail!("invalid label name {s:?}");
                }
                Ok(s)
            }
            T::Ident(s) => {
                if grouping && s.eq_ignore_ascii_case("without") {
                    let m = "unexpected <without> in grouping opts, expected label";
                    return Err(self.err_at(pos, m));
                }
                ensure!(grouping || !s.contains(':'), "invalid label name {s:?}");
                Ok(s)
            }
            other => bail!("expected label name, got {other:?} at position {pos}"),
        }
    }
    fn parse_label_list(&mut self) -> Result<Vec<String>> {
        self.expect(T::LParen)?;
        let mut labels = Vec::new();
        while self.peek().kind != T::RParen {
            labels.push(self.parse_label(true)?);
            if !self.eat(T::Comma) {
                break;
            }
        }
        self.expect(T::RParen)?;
        Ok(labels)
    }
    fn parse_expr(&mut self, min_prec: u8) -> Result<Expr> {
        self.with_depth(|p| {
            let mut lhs = p.parse_unary()?;
            let mut chain = 0usize;
            while let Some((op, prec, ra)) = p.peek_binop() {
                if prec < min_prec {
                    break;
                }
                chain += 1;
                p.check_depth(chain, p.peek().pos)?;
                p.next();
                let (return_bool, matching) = p.parse_bin_modifier(op)?;
                let rhs = p.parse_expr(prec + u8::from(!ra))?;
                let pos = lhs.pos();
                lhs = Expr::Binary {
                    op,
                    lhs: Box::new(lhs),
                    rhs: Box::new(rhs),
                    matching,
                    return_bool,
                    pos,
                };
            }
            Ok(lhs)
        })
    }
    fn peek_binop(&self) -> Option<(BinOp, u8, bool)> {
        use BinOp as B;
        match &self.peek().kind {
            T::Ident(s) => match s.to_ascii_lowercase().as_str() {
                "or" => Some((B::Or, 1, false)),
                "and" => Some((B::And, 2, false)),
                "unless" => Some((B::Unless, 2, false)),
                "atan2" => Some((B::Atan2, 5, false)),
                "bitand" => Some((B::BitAnd, 5, false)),
                "bitor" => Some((B::BitOr, 5, false)),
                "bitxor" => Some((B::BitXor, 5, false)),
                _ => None,
            },
            T::Eql => Some((B::Eq, 3, false)),
            T::Neq => Some((B::Neq, 3, false)),
            T::Lt => Some((B::Lt, 3, false)),
            T::Lte => Some((B::Lte, 3, false)),
            T::Gt => Some((B::Gt, 3, false)),
            T::Gte => Some((B::Gte, 3, false)),
            T::TrimLower => Some((B::TrimLower, 3, false)),
            T::TrimUpper => Some((B::TrimUpper, 3, false)),
            T::Add => Some((B::Add, 4, false)),
            T::Sub => Some((B::Sub, 4, false)),
            T::Mul => Some((B::Mul, 5, false)),
            T::Div => Some((B::Div, 5, false)),
            T::Mod => Some((B::Mod, 5, false)),
            T::Pow => Some((B::Pow, 6, true)),
            _ => None,
        }
    }
    fn parse_bin_modifier(&mut self, op: BinOp) -> Result<(bool, Option<VectorMatching>)> {
        use MatchCardinality as MC;
        let ret_bool = self.eat_kw("bool");
        if ret_bool && !op.is_comparison() {
            bail!("bool modifier can only be used on comparison operators");
        }
        let om = self.eat_pair("on", "ignoring");
        let (on, has_m) = (om == Some(true), om.is_some());
        let mut matching_labels = Vec::new();
        if has_m {
            matching_labels = self.parse_label_list()?;
        }
        let set = op.is_set();
        let mut card = if set { MC::ManyToMany } else { MC::OneToOne };
        let mut include = Vec::new();
        let gp = self.peek().pos;
        if let Some(left) = self.eat_pair("group_left", "group_right") {
            if !has_m {
                let side = if left { "left" } else { "right" };
                return Err(self.err_at(gp, format_args!("unexpected <group_{side}>")));
            }
            ensure!(!set, "no grouping allowed for set operations");
            card = if left { MC::ManyToOne } else { MC::OneToMany };
            if self.peek().kind == T::LParen {
                include = self.parse_label_list()?;
            }
        }
        let fill =
            self.kw_at(0, "fill") || self.kw_at(0, "fill_left") || self.kw_at(0, "fill_right");
        if fill && self.peek_n(1).kind == T::LParen {
            return Err(self.err_at(0, "binop fill modifiers are experimental and not enabled"));
        }
        let vm = (has_m || set).then_some(VectorMatching {
            card,
            matching_labels,
            on,
            include,
        });
        Ok((ret_bool, vm))
    }
    fn parse_unary(&mut self) -> Result<Expr> {
        let pos = self.peek().pos;
        let Some(neg) = self.eat_sign() else {
            return self.parse_postfix();
        };
        let op = if neg { UnaryOp::Sub } else { UnaryOp::Add };
        let expr = Box::new(self.parse_expr(6)?);
        Ok(Expr::Unary { op, expr, pos })
    }
    fn parse_postfix(&mut self) -> Result<Expr> {
        use StartOrEnd as SE;
        let (mut expr, mut chain) = (self.parse_primary()?, 0usize);
        loop {
            if self.peek().kind == T::LBracket {
                chain += 1;
                self.check_depth(chain, self.peek().pos)?;
                expr = self.parse_bracket_suffix(expr)?;
            } else if self.eat(T::At) {
                let m = if let Some(s) = self.eat_pair("start", "end") {
                    self.expect(T::LParen)?;
                    self.expect(T::RParen)?;
                    SelMod::At(None, Some(if s { SE::Start } else { SE::End }))
                } else {
                    SelMod::At(Some(self.parse_at_timestamp()?), None)
                };
                apply_sel_mod(&mut expr, m)?;
            } else if self.eat_kw("offset") {
                let m = match self.parse_dur(true)?.0 {
                    DurationExpr::ConstMs(ms) => SelMod::Off(ms, None),
                    other => SelMod::Off(0, Some(other)),
                };
                apply_sel_mod(&mut expr, m)?;
            } else if let Some(anc) = self.eat_pair("anchored", "smoothed") {
                let vs = match &mut expr {
                    Expr::MatrixSelector(ms) => &mut ms.vector,
                    Expr::VectorSelector(vs) => vs,
                    _ => bail!("anchored/smoothed modifier is only allowed on selectors"),
                };
                if vs.anchored || vs.smoothed {
                    bail!("anchored and smoothed modifiers cannot be used together");
                }
                let (a, s) = (&mut vs.anchored, &mut vs.smoothed);
                *if anc { a } else { s } = true;
            } else {
                break;
            }
        }
        Ok(expr)
    }
    fn parse_pos_dur(&mut self, msg: &str) -> Result<(i64, Option<DurationExpr>, bool)> {
        let (d, dyn_flag) = self.parse_dur(false)?;
        match d {
            DurationExpr::ConstMs(ms) => {
                ensure!(ms > 0, "{msg}");
                Ok((ms, None, dyn_flag))
            }
            other => Ok((0, Some(other), dyn_flag)),
        }
    }
    fn parse_bracket_suffix(&mut self, mut expr: Expr) -> Result<Expr> {
        self.expect(T::LBracket)?;
        let (range_ms, range_expr, has_duration_expr) =
            self.parse_pos_dur("duration must be greater than 0")?;
        if self.eat(T::Colon) {
            let (step_ms, step_expr) = if self.peek().kind == T::RBracket {
                (0, None)
            } else {
                let (s, e, _) = self.parse_pos_dur("subquery step must be greater than 0")?;
                (s, e)
            };
            self.expect(T::RBracket)?;
            let ty = expr.value_type().as_str();
            if expr.value_type() != ValueType::Vector {
                bail!("expected type instant vector in subquery expression, got {ty}");
            }
            return Ok(Expr::Subquery(SubqueryExpr {
                expr: Box::new(expr),
                range_ms,
                range_expr,
                step_ms,
                step_expr,
                offset_ms: 0,
                offset_expr: None,
                has_offset: false,
                timestamp_ms: None,
                start_or_end: None,
            }));
        }
        self.expect(T::RBracket)?;
        let Expr::VectorSelector(vs) = &mut expr else {
            bail!("ranges only allowed for vector selectors");
        };
        if vs.has_offset || vs.timestamp_ms.is_some() || vs.start_or_end.is_some() {
            bail!("offset or @ modifier must be placed after range selector");
        }
        let vector = std::mem::take(vs);
        Ok(Expr::MatrixSelector(MatrixSelector {
            vector,
            range_ms,
            range_expr,
            has_duration_expr,
        }))
    }
    fn parse_at_timestamp(&mut self) -> Result<i64> {
        let (neg, pos) = (self.eat_sign().unwrap_or(false), self.peek().pos);
        let secs = match self.next().kind {
            T::Number(v, _) => v,
            T::Duration(ms, _) => ms as f64 / 1000.0,
            other => {
                let msg = format_args!("unexpected {other:?} in @, expected timestamp");
                return Err(self.err_at(pos, msg));
            }
        };
        let secs = if neg { -secs } else { secs };
        ensure!(secs.is_finite(), "invalid @ timestamp value");
        let ms = (secs * 1000.0).round();
        let ok = ms >= i64::MIN as f64 && ms < MAX_INT64_F64;
        ensure!(ok, "@ timestamp out of int64 range");
        Ok(ms as i64)
    }
    fn parse_dur(&mut self, signed_atom: bool) -> Result<(DurationExpr, bool)> {
        let neg = signed_atom && self.eat_sign().unwrap_or(false);
        if let T::Duration(ms, _) = self.peek().kind
            && (signed_atom || dur_op_prec(&self.peek_n(1).kind).is_none())
        {
            self.next();
            let v = if neg { ms.checked_neg() } else { Some(ms) };
            let v = v.ok_or_else(|| anyhow!("duration out of range"))?;
            return Ok((DurationExpr::ConstMs(v), false));
        }
        let sp = self.peek().pos;
        let (mut node, is_expr, has_step) = match signed_atom {
            true => self.parse_dur_atom()?,
            false => self.parse_dur_pratt(1)?,
        };
        if neg {
            node = DurNode::Neg(Box::new(node));
        }
        if has_step {
            return Ok((DurationExpr::Dynamic(Box::new(node)), true));
        }
        let secs = node.eval_secs(0, 0)?;
        let ep = self.peek().pos;
        ensure!(secs.is_finite(), "{sp}:{ep}: duration is NaN or infinite");
        let ok = (-MAX_DURATION_SECS..=MAX_DURATION_SECS).contains(&secs);
        ensure!(ok, "duration out of range");
        Ok((DurationExpr::ConstMs((secs * 1000.0) as i64), is_expr))
    }
    fn parse_dur_pratt(&mut self, min_prec: u8) -> Result<(DurNode, bool, bool)> {
        self.with_depth(|p| {
            let sign = p.eat_sign();
            let (mut lhs, mut is_expr, mut has_step) = p.parse_dur_atom()?;
            is_expr |= sign.is_some();
            if sign.is_some() && p.eat(T::Pow) {
                let (rhs, _, rs) = p.parse_dur_pratt(3)?;
                (lhs, is_expr, has_step) = (dur_bin(DurOp::Pow, lhs, rhs), true, has_step | rs);
            }
            if sign == Some(true) {
                lhs = DurNode::Neg(Box::new(lhs));
            }
            let mut chain = 0usize;
            while let Some((op, prec, ra)) = dur_op_prec(&p.peek().kind) {
                if prec < min_prec {
                    break;
                }
                chain += 1;
                p.check_depth(chain, p.peek().pos)?;
                p.next();
                let (rhs, _, rs) = p.parse_dur_pratt(prec + u8::from(!ra))?;
                (lhs, is_expr, has_step) = (dur_bin(op, lhs, rhs), true, has_step | rs);
            }
            Ok((lhs, is_expr, has_step))
        })
    }
    fn parse_dur_atom(&mut self) -> Result<(DurNode, bool, bool)> {
        use DurNode as D;
        let (pos, is_call) = (self.peek().pos, self.peek_n(1).kind == T::LParen);
        match self.next().kind {
            T::Duration(ms, _) => Ok((D::ConstSecs(ms as f64 / 1000.0), false, false)),
            T::Number(v, _) => {
                ensure!(v.is_finite(), "invalid duration factor");
                let ok = (-MAX_DURATION_SECS..=MAX_DURATION_SECS).contains(&v);
                ensure!(ok, "duration out of range");
                Ok((D::ConstSecs(v), true, false))
            }
            T::Ident(s) if is_call => match s.to_ascii_lowercase().as_str() {
                "step" | "range" => {
                    let st = s.eq_ignore_ascii_case("step");
                    self.expect(T::LParen)?;
                    self.expect(T::RParen)?;
                    Ok((if st { D::Step } else { D::Range }, true, true))
                }
                "min_of" | "max_of" => {
                    let m = s.eq_ignore_ascii_case("min_of");
                    self.expect(T::LParen)?;
                    let (a1, _, h1) = self.parse_dur_pratt(1)?;
                    self.expect(T::Comma)?;
                    let (a2, _, h2) = self.parse_dur_pratt(1)?;
                    self.expect(T::RParen)?;
                    let c = if m { D::MinOf } else { D::MaxOf };
                    Ok((c(vec![a1, a2]), true, h1 || h2))
                }
                _ => bail!("expected duration, got {:?} at position {pos}", T::Ident(s)),
            },
            T::LParen => {
                let (v, _, hs) = self.parse_dur_pratt(1)?;
                self.expect(T::RParen)?;
                Ok((v, true, hs))
            }
            other => bail!("expected duration, got {other:?} at position {pos}"),
        }
    }
    fn parse_primary(&mut self) -> Result<Expr> {
        let pos = self.peek().pos;
        if let Some(e) = match &self.peek().kind {
            T::Number(v, _) => Some(Expr::NumberLiteral(*v, pos)),
            T::Duration(ms, _) => Some(Expr::NumberLiteral(*ms as f64 / 1000.0, pos)),
            T::String(s, raw) => Some(Expr::StringLiteral(s.clone(), raw.clone(), pos)),
            _ => None,
        } {
            self.next();
            return Ok(e);
        }
        match self.peek().kind.clone() {
            T::LParen => {
                self.next();
                let inner = self.parse_expr(0)?;
                self.expect(T::RParen)?;
                Ok(Expr::Paren(Box::new(inner), pos))
            }
            T::LBrace => Ok(Expr::VectorSelector(self.parse_brace_selector(None, pos)?)),
            T::Ident(func) => {
                let call = self.peek_n(1).kind == T::LParen;
                if call || self.kw_at(1, "by") || self.kw_at(1, "without") {
                    if let Some(op) = parse_agg_op(&func) {
                        return self.parse_aggregate(op);
                    }
                    let lc = func.to_ascii_lowercase();
                    if matches!(lc.as_str(), "limitk" | "limit_ratio") {
                        let m = format_args!(
                            "{lc}() is experimental and must be enabled with --enable-feature=promql-experimental-functions"
                        );
                        return Err(self.err_at(pos, m));
                    }
                }
                if !call {
                    return Ok(Expr::VectorSelector(self.parse_selector_start(false)?));
                }
                self.next();
                self.expect(T::LParen)?;
                let mut args = Vec::new();
                while self.peek().kind != T::RParen {
                    if self.at_eof() {
                        return Err(self.err_at(self.peek().pos, "unclosed left parenthesis"));
                    }
                    args.push(self.parse_expr(0)?);
                    let cp = self.peek().pos;
                    if !self.eat(T::Comma) {
                        break;
                    }
                    if self.peek().kind == T::RParen {
                        return Err(
                            self.err_at(cp, "trailing commas not allowed in function call args")
                        );
                    }
                }
                self.expect_rparen()?;
                const DISABLED: &str = "info integral histogram_quantiles min_of max_of mad_over_time sort_by_label sort_by_label_desc end start range step double_exponential_smoothing ts_of_first_over_time ts_of_last_over_time ts_of_max_over_time ts_of_min_over_time start_timestamp holt_winters";
                if DISABLED.split(' ').any(|f| f == func) {
                    return Err(self.err_at(pos, format_args!("function {func:?} is not enabled")));
                }
                if lookup_function(&func).is_none() {
                    return Err(
                        self.err_at(pos, format_args!("unknown function with name {func:?}"))
                    );
                }
                Ok(Expr::Call { func, args, pos })
            }
            other => bail!("unexpected token {other:?} at position {pos}"),
        }
    }
    fn parse_opt_grouping(&mut self) -> Result<Option<(Vec<String>, bool)>> {
        let Some(without) = self.eat_pair("without", "by") else {
            return Ok(None);
        };
        Ok(Some((self.parse_label_list()?, without)))
    }
    fn parse_aggregate(&mut self, op: AggOp) -> Result<Expr> {
        let pos = self.peek().pos;
        self.next();
        let pre = self.parse_opt_grouping()?;
        self.expect(T::LParen)?;
        if self.at_eof() {
            return Err(self.err_at(self.peek().pos, "unclosed left parenthesis"));
        }
        let param = if op.takes_param() {
            let p = self.parse_expr(0)?;
            self.expect(T::Comma)?;
            Some(Box::new(p))
        } else {
            None
        };
        let expr = Box::new(self.parse_expr(0)?);
        self.expect_rparen()?;
        let (grouping, without) = match pre {
            Some(g) => g,
            None => self.parse_opt_grouping()?.unwrap_or_default(),
        };
        Ok(Expr::Aggregate {
            op,
            expr,
            param,
            grouping,
            without,
            pos,
        })
    }
    fn parse_brace_selector(&mut self, pfx: Option<String>, pos: usize) -> Result<VectorSelector> {
        self.expect(T::LBrace)?;
        let mut vs = empty_selector(pfx.unwrap_or_default(), pos);
        while self.peek().kind != T::RBrace {
            let k1 = &self.peek_n(1).kind;
            let is_op = matches!(k1, T::Eq | T::Neq | T::EqlRegex | T::NeqRegex);
            let (label, op, val) = if let T::String(s, _) = &self.peek().kind
                && !is_op
            {
                let mn = s.clone();
                self.next();
                ensure!(!mn.is_empty() || !vs.name.is_empty(), "empty metric name");
                ("__name__".to_owned(), MatchOp::Equal, mn)
            } else {
                let label = self.parse_label(false)?;
                let op = match self.next().kind {
                    T::Eq => MatchOp::Equal,
                    T::Neq => MatchOp::NotEqual,
                    T::EqlRegex => MatchOp::Regexp,
                    T::NeqRegex => MatchOp::NotRegexp,
                    other => bail!("expected label match operator, got {other:?}"),
                };
                let T::String(val, _) = self.next().kind else {
                    bail!("expected string value in label matcher");
                };
                (label, op, val)
            };
            if label == "__name__" && !vs.name.is_empty() {
                let cur = &vs.name;
                bail!("metric name must not be set twice: {cur:?} or {val:?}");
            }
            vs.matchers.push(Matcher::new(label, op, val));
            if !self.eat(T::Comma) {
                break;
            }
        }
        self.expect(T::RBrace)?;
        Ok(vs)
    }
}
enum SelMod {
    At(Option<i64>, Option<StartOrEnd>),
    Off(i64, Option<DurationExpr>),
}
fn dur_bin(op: DurOp, lhs: DurNode, rhs: DurNode) -> DurNode {
    let (lhs, rhs) = (Box::new(lhs), Box::new(rhs));
    DurNode::Bin { op, lhs, rhs }
}
fn dur_op_prec(kind: &T) -> Option<(DurOp, u8, bool)> {
    match kind {
        T::Add => Some((DurOp::Add, 1, false)),
        T::Sub => Some((DurOp::Sub, 1, false)),
        T::Mul => Some((DurOp::Mul, 2, false)),
        T::Div => Some((DurOp::Div, 2, false)),
        T::Mod => Some((DurOp::Mod, 2, false)),
        T::Pow => Some((DurOp::Pow, 3, true)),
        _ => None,
    }
}
fn apply_sel_mod(expr: &mut Expr, m: SelMod) -> Result<()> {
    let at = matches!(m, SelMod::At(..));
    let k = if at { "@" } else { "offset" };
    let (om, oe, ho, ts, soe) = match expr {
        Expr::VectorSelector(v) | Expr::MatrixSelector(MatrixSelector { vector: v, .. }) => (
            &mut v.offset_ms,
            &mut v.offset_expr,
            &mut v.has_offset,
            &mut v.timestamp_ms,
            &mut v.start_or_end,
        ),
        Expr::Subquery(s) => (
            &mut s.offset_ms,
            &mut s.offset_expr,
            &mut s.has_offset,
            &mut s.timestamp_ms,
            &mut s.start_or_end,
        ),
        _ => bail!(
            "{k} modifier must be preceded by an instant vector selector or range vector selector or a subquery"
        ),
    };
    match m {
        SelMod::At(t, s) => {
            let ok = ts.is_none() && soe.is_none();
            ensure!(ok, "@ modifier cannot be set twice");
            (*ts, *soe) = (t, s);
        }
        SelMod::Off(ms, e) => {
            // Matches Prometheus `promql/parser/parse.go:1058` (verified live by `differential.py:550-551`).
            ensure!(*om == 0 && oe.is_none(), "offset may not be set twice");
            (*om, *oe, *ho) = (ms, e, true);
        }
    }
    Ok(())
}
fn parse_agg_op(s: &str) -> Option<AggOp> {
    use AggOp as A;
    [
        A::Sum,
        A::Min,
        A::Max,
        A::Avg,
        A::Group,
        A::Stddev,
        A::Stdvar,
        A::Count,
        A::CountValues,
        A::Bottomk,
        A::Topk,
        A::Quantile,
    ]
    .into_iter()
    .find(|o| o.as_str().eq_ignore_ascii_case(s))
}
fn check_unique<'a>(labels: &'a [String], msg: &str) -> Result<HashSet<&'a str>> {
    let mut seen = HashSet::with_capacity(labels.len());
    for lbl in labels {
        ensure!(seen.insert(lbl.as_str()), "label {lbl:?} {msg}");
    }
    Ok(seen)
}
fn check_node(input: &str, expr: &mut Expr) -> Result<()> {
    use {Expr as E, ValueType as V};
    match expr {
        E::NumberLiteral(..) | E::StringLiteral(..) => Ok(()),
        E::VectorSelector(vs) | E::MatrixSelector(MatrixSelector { vector: vs, .. }) => {
            if !CompiledSelector::from_matchers(vs.matchers.clone())?.has_non_empty_matcher() {
                bail!("vector selector must contain at least one non-empty matcher");
            }
            Ok(())
        }
        E::Subquery(sq) => {
            check_node(input, &mut sq.expr)?;
            if sq.expr.value_type() != V::Vector {
                bail!("subquery requires instant vector");
            }
            Ok(())
        }
        E::Paren(inner, _) => check_node(input, inner),
        E::Unary { expr, .. } => {
            check_node(input, expr)?;
            let ty = expr.value_type();
            if !matches!(ty, V::Scalar | V::Vector) {
                let ts = ty.as_str();
                bail!(
                    "unary expression only allowed on expressions of type scalar or instant vector, got {ts:?}"
                );
            }
            Ok(())
        }
        E::Binary {
            op,
            lhs,
            rhs,
            matching,
            return_bool,
            ..
        } => {
            check_node(input, lhs)?;
            check_node(input, rhs)?;
            let (lt, rt) = (lhs.value_type(), rhs.value_type());
            for (ty, side) in [(lt, lhs.as_ref()), (rt, rhs.as_ref())] {
                if !matches!(ty, V::Scalar | V::Vector) {
                    let (l, c) = line_col(input, side.pos());
                    bail!(
                        "{l}:{c}: parse error: binary expression must contain only scalar and instant vector types"
                    );
                }
            }
            let os = op.as_str();
            if op.is_set() && (lt != V::Vector || rt != V::Vector) {
                bail!("set operator {os:?} only allowed between instant vectors");
            }
            if op.is_trim() && (lt != V::Vector || !matches!(rt, V::Scalar | V::Vector)) {
                bail!("operator {os:?} only allowed between vector and scalar or vector");
            }
            if lt != V::Vector || rt != V::Vector {
                if let Some(m) = matching {
                    // Matches Prometheus `promql/parser/parse.go:828-837`, plus rejects non-empty `group_left(lbl)`.
                    if !m.matching_labels.is_empty() || !m.include.is_empty() {
                        bail!("vector matching only allowed between instant vectors");
                    }
                    *matching = None;
                }
                if lt == V::Scalar && rt == V::Scalar && op.is_comparison() && !*return_bool {
                    bail!("comparisons between scalars must use BOOL modifier");
                }
            } else if let Some(m) = matching {
                let seen = check_unique(&m.matching_labels, "must not occur twice in on/ignoring")?;
                for lbl in check_unique(&m.include, "must not occur twice in group modifier")? {
                    if m.on && seen.contains(lbl) {
                        bail!("label {lbl:?} must not occur in ON and GROUP clause at once");
                    }
                }
            }
            Ok(())
        }
        E::Aggregate {
            op,
            expr,
            param,
            grouping,
            ..
        } => {
            check_node(input, expr)?;
            if expr.value_type() != V::Vector {
                let ts = expr.value_type().as_str();
                bail!("expected type instant vector in aggregation expression, got {ts}");
            }
            if let Some(p) = param {
                check_node(input, p)?;
                if p.value_type() != op.param_type() {
                    let (e, g) = (op.param_type().as_str(), p.value_type().as_str());
                    bail!("expected type {e} in aggregation expression, got {g}");
                }
            }
            check_unique(grouping, "duplicate grouping label")?;
            Ok(())
        }
        E::Call { func, args, .. } => {
            let Some(spec) = lookup_function(func) else {
                bail!("unknown function with name {func:?}");
            };
            let (n, got) = (spec.arg_types.len(), args.len());
            let (min_a, max_a) = match spec.variadic {
                0 => (n, Some(n)),
                v if v > 0 => (n.saturating_sub(1), Some(n.saturating_sub(1) + v as usize)),
                _ => (n.saturating_sub(1), None),
            };
            if got < min_a || max_a.is_some_and(|mx| got > mx) {
                bail!("expected {n} argument(s) in call to {func:?}, got {got}");
            }
            for (i, arg) in args.iter_mut().enumerate() {
                check_node(input, arg)?;
                let exp = spec.arg_types[i.min(n - 1)];
                if arg.value_type() != exp {
                    let (es, gs) = (exp.as_str(), arg.value_type().as_str());
                    bail!("expected type {es} in call to function {func:?}, got {gs}");
                }
            }
            Ok(())
        }
    }
}
fn unwrap_parens(mut expr: &Expr) -> &Expr {
    while let Expr::Paren(inner, _) = expr {
        expr = inner;
    }
    expr
}
fn is_plain_selector(vs: &VectorSelector) -> bool {
    !vs.name.is_empty()
        && vs.timestamp_ms.is_none()
        && vs.start_or_end.is_none()
        && !vs.has_offset
        && !vs.anchored
        && !vs.smoothed
}
type SimpleAgg<'a> = (AggOp, &'a [String], bool);
fn peel_simple_agg(expr: &Expr) -> Option<(&Expr, Option<SimpleAgg<'_>>)> {
    use AggOp as A;
    let e = unwrap_parens(expr);
    let Expr::Aggregate {
        op,
        expr: inner,
        grouping,
        without,
        ..
    } = e
    else {
        return Some((e, None));
    };
    if !matches!(op, A::Sum | A::Min | A::Max | A::Avg | A::Count | A::Group) {
        return None;
    }
    Some((unwrap_parens(inner), Some((*op, grouping, *without))))
}
pub fn can_slide(expr: &Expr, step_ms: i64) -> bool {
    const SLIDABLE: &str = "rate irate increase delta idelta resets changes count_over_time min_over_time max_over_time sum_over_time avg_over_time last_over_time present_over_time";
    let Some((Expr::Call { func, args, .. }, _)) =
        (step_ms > 0).then(|| peel_simple_agg(expr)).flatten()
    else {
        return false;
    };
    let [arg] = args.as_slice() else { return false };
    let Expr::MatrixSelector(ms) = unwrap_parens(arg) else {
        return false;
    };
    SLIDABLE.split(' ').any(|f| f == func)
        && !ms.has_duration_expr
        && ms.range_ms >= step_ms
        && is_plain_selector(&ms.vector)
}
pub(crate) fn cluster_window_plan(e: &Expr, a: i64, b: i64, s: i64, l: i64) -> Option<BatchPlan> {
    let step = (s % 1_000_000 == 0).then_some(s / 1_000_000)?;
    if step < 0 || b < a || a < 0 || b >= i64::MAX - step {
        return None;
    }
    let (e, agg) = peel_simple_agg(e)?;
    let (aggregate, grouping, without) = agg.map_or_else(Default::default, |(op, g, w)| {
        (op.as_str().to_owned(), g.to_vec(), w)
    });
    let num = |e| match unwrap_parens(e) {
        Expr::NumberLiteral(v, _) if v.is_finite() => Some(*v),
        _ => None,
    };
    let (vs, function, window, param) = match e {
        Expr::Call { func, args, .. } => {
            let (ms_arg, param) = match (func.as_str(), args.as_slice()) {
                ("predict_linear", [x, y]) => (x, Some(num(y)?)),
                ("quantile_over_time", [x, y]) => {
                    (y, Some(num(x).filter(|v| (0.0..=1.0).contains(v))?))
                }
                (_, [x]) => (x, None),
                _ => return None,
            };
            let Expr::MatrixSelector(ms) = unwrap_parens(ms_arg) else {
                return None;
            };
            let wop = W::from_matrix_func(func, param).filter(|_| !ms.has_duration_expr)?;
            const SFX: [&str; 4] = ["_total", "_count", "_sum", "_bucket"];
            let ctr = !wop.is_counter_rate() || SFX.iter().any(|s| ms.vector.name.ends_with(s));
            let bad = matches!(wop, W::Irate | W::Idelta | W::FirstOverTime);
            if bad || !wop.supports_span() || !ctr {
                return None;
            }
            (&ms.vector, func.clone(), ms.range_ms, param)
        }
        Expr::VectorSelector(vs) if !aggregate.is_empty() && l % 1_000_000 == 0 => {
            const DLB: i64 = DEFAULT_LOOKBACK_MS;
            let lb = if l > 0 { l / 1_000_000 } else { DLB };
            (vs, "selector".to_owned(), lb, None)
        }
        _ => return None,
    };
    if !is_plain_selector(vs) || vs.name.contains(":zm:") || window <= 0 {
        return None;
    }
    Some(BatchPlan {
        matchers: vs.matchers.clone(),
        function,
        aggregate,
        grouping,
        without,
        start: a,
        end: b,
        step,
        window,
        max_samples: SAMPLE_LIMIT,
        param,
    })
}
