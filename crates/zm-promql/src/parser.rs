//! Complete PromQL 3.17.0 recursive-descent + Pratt parser, static type-checker,
//! selector parser, sliding-cache eligibility check, and batch plan extractor.
use crate::{
    ast::*,
    lexer::{Token, TokenKind, tokenize},
    matcher::{CompiledSelector, MatchOp, Matcher},
    options::SAMPLE_LIMIT,
};
use anyhow::{Result, bail, ensure};

pub fn parse_expr(input: &str) -> Result<Expr> {
    let tokens = tokenize(input)?;
    let mut p = Parser::new(input, tokens);
    if p.at_eof() {
        bail!("unknown position: parse error: no expression found in input");
    }
    let mut expr = p.parse_expr(0)?;
    if !p.at_eof() {
        let (line, col) = line_col(input, p.peek().pos);
        bail!(
            "{line}:{col}: parse error: unexpected token {:?}",
            p.peek().kind
        );
    }
    check_ast(input, &mut expr)?;
    Ok(expr)
}

pub fn parse_metric_selector(input: &str) -> Result<CompiledSelector> {
    let tokens = tokenize(input)?;
    let mut p = Parser::new(input, tokens);
    if p.at_eof() {
        bail!("unknown position: parse error: no expression found in input");
    }
    let vs = p.parse_vector_selector_only()?;
    if !p.at_eof() {
        let (line, col) = line_col(input, p.peek().pos);
        bail!(
            "{line}:{col}: parse error: unexpected token {:?}",
            p.peek().kind
        );
    }
    let sel = CompiledSelector::from_matchers(vs.matchers)?;
    ensure!(
        sel.has_non_empty_matcher(),
        "vector selector must contain at least one non-empty matcher"
    );
    Ok(sel)
}

pub(crate) fn line_col(src: &str, pos: usize) -> (usize, usize) {
    let prefix = &src[..pos.min(src.len())];
    let line = prefix.bytes().filter(|&b| b == b'\n').count() + 1;
    let col = match prefix.rfind('\n') {
        Some(idx) => prefix[idx + 1..].chars().count() + 1,
        None => prefix.chars().count() + 1,
    };
    (line, col)
}

fn is_disabled_experimental_fn(name: &str) -> bool {
    matches!(
        name,
        "info"
            | "integral"
            | "histogram_quantiles"
            | "min_of"
            | "max_of"
            | "mad_over_time"
            | "sort_by_label"
            | "sort_by_label_desc"
            | "end"
            | "start"
            | "range"
            | "step"
            | "double_exponential_smoothing"
            | "ts_of_first_over_time"
            | "ts_of_last_over_time"
            | "ts_of_max_over_time"
            | "ts_of_min_over_time"
            | "start_timestamp"
            | "holt_winters"
    )
}

/// Maximum allowed AST nesting / chain depth to guarantee stack safety during
/// parsing, type checking, evaluation, and formatting (even on 2 MiB debug stacks).
pub const MAX_AST_DEPTH: usize = 128;

struct Parser<'a> {
    input: &'a str,
    tokens: Vec<Token>,
    pos: usize,
    depth: usize,
}

impl<'a> Parser<'a> {
    fn new(input: &'a str, tokens: Vec<Token>) -> Self {
        Self {
            input,
            tokens,
            pos: 0,
            depth: 0,
        }
    }

    fn enter_depth(&mut self, pos: usize) -> Result<()> {
        self.depth += 1;
        if self.depth > MAX_AST_DEPTH {
            return Err(self.err_at(pos, "expression exceeds maximum nesting depth"));
        }
        Ok(())
    }

    fn leave_depth(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn err_at(&self, pos: usize, msg: impl std::fmt::Display) -> anyhow::Error {
        let (line, col) = line_col(self.input, pos);
        anyhow::anyhow!("{line}:{col}: parse error: {msg}")
    }

    fn peek(&self) -> &Token {
        &self.tokens[self.pos.min(self.tokens.len() - 1)]
    }

    fn peek_n(&self, n: usize) -> &Token {
        &self.tokens[(self.pos + n).min(self.tokens.len() - 1)]
    }

    fn at_eof(&self) -> bool {
        self.peek().kind == TokenKind::Eof
    }

    fn next(&mut self) -> Token {
        let tok = self.peek().clone();
        if self.pos + 1 < self.tokens.len() {
            self.pos += 1;
        }
        tok
    }

    fn expect(&mut self, expected: TokenKind) -> Result<()> {
        let tok = self.next();
        if tok.kind != expected {
            bail!(
                "expected {:?}, got {:?} at position {}",
                expected,
                tok.kind,
                tok.pos
            );
        }
        Ok(())
    }

    fn ident_eq(&self, kw: &str) -> bool {
        matches!(&self.peek().kind, TokenKind::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn ident_n_eq(&self, n: usize, kw: &str) -> bool {
        matches!(&self.peek_n(n).kind, TokenKind::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn parse_matcher_label(&mut self) -> Result<String> {
        match &self.peek().kind {
            TokenKind::String(s, raw) => {
                let s = s.clone();
                let valid_utf8 = std::str::from_utf8(raw).is_ok();
                self.next();
                ensure!(!s.is_empty() && valid_utf8, "invalid label name {s:?}");
                Ok(s)
            }
            TokenKind::Ident(s) => {
                ensure!(!s.contains(':'), "invalid label name {s:?}");
                let s = s.clone();
                self.next();
                Ok(s)
            }
            other => bail!(
                "expected label name, got {other:?} at position {}",
                self.peek().pos
            ),
        }
    }

    fn parse_grouping_label(&mut self) -> Result<String> {
        let pos = self.peek().pos;
        match &self.peek().kind {
            TokenKind::String(s, raw) => {
                let s = s.clone();
                let valid_utf8 = std::str::from_utf8(raw).is_ok();
                self.next();
                if s.is_empty() || !valid_utf8 {
                    return Err(self.err_at(pos, format!("invalid label name for grouping: {s:?}")));
                }
                Ok(s)
            }
            TokenKind::Ident(s) => {
                // `without` is excluded from Prometheus `maybe_label`; unquoted colons are allowed.
                if s.eq_ignore_ascii_case("without") {
                    return Err(
                        self.err_at(pos, "unexpected <without> in grouping opts, expected label")
                    );
                }
                let s = s.clone();
                self.next();
                Ok(s)
            }
            other => bail!(
                "expected label name, got {other:?} at position {}",
                self.peek().pos
            ),
        }
    }

    fn parse_label_list(&mut self) -> Result<Vec<String>> {
        self.expect(TokenKind::LParen)?;
        let mut labels = Vec::new();
        while self.peek().kind != TokenKind::RParen {
            labels.push(self.parse_grouping_label()?);
            if self.peek().kind == TokenKind::Comma {
                self.next();
            } else {
                break;
            }
        }
        self.expect(TokenKind::RParen)?;
        Ok(labels)
    }

    fn parse_expr(&mut self, min_prec: u8) -> Result<Expr> {
        self.enter_depth(self.peek().pos)?;
        let res = self.parse_expr_inner(min_prec);
        self.leave_depth();
        res
    }

    fn parse_expr_inner(&mut self, min_prec: u8) -> Result<Expr> {
        let mut lhs = self.parse_unary()?;
        let mut chain = 0usize;
        while let Some((op, prec, right_assoc)) = self.peek_binop() {
            if prec < min_prec {
                break;
            }
            chain += 1;
            if self.depth + chain > MAX_AST_DEPTH {
                return Err(
                    self.err_at(self.peek().pos, "expression exceeds maximum nesting depth")
                );
            }
            self.next(); // consume operator
            let (return_bool, matching) = self.parse_bin_modifier(op)?;
            let next_min = if right_assoc { prec } else { prec + 1 };
            let rhs = self.parse_expr(next_min)?;
            let bin_pos = lhs.pos();
            lhs = Expr::Binary {
                op,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
                matching,
                return_bool,
                pos: bin_pos,
            };
        }
        Ok(lhs)
    }

    fn peek_binop(&self) -> Option<(BinOp, u8, bool)> {
        match &self.peek().kind {
            TokenKind::Ident(s) => match s.to_ascii_lowercase().as_str() {
                "or" => Some((BinOp::Or, 1, false)),
                "and" => Some((BinOp::And, 2, false)),
                "unless" => Some((BinOp::Unless, 2, false)),
                "atan2" => Some((BinOp::Atan2, 5, false)),
                "bitand" => Some((BinOp::BitAnd, 5, false)),
                "bitor" => Some((BinOp::BitOr, 5, false)),
                "bitxor" => Some((BinOp::BitXor, 5, false)),
                _ => None,
            },
            TokenKind::Eql => Some((BinOp::Eq, 3, false)),
            TokenKind::Neq => Some((BinOp::Neq, 3, false)),
            TokenKind::Lt => Some((BinOp::Lt, 3, false)),
            TokenKind::Lte => Some((BinOp::Lte, 3, false)),
            TokenKind::Gt => Some((BinOp::Gt, 3, false)),
            TokenKind::Gte => Some((BinOp::Gte, 3, false)),
            TokenKind::TrimLower => Some((BinOp::TrimLower, 3, false)),
            TokenKind::TrimUpper => Some((BinOp::TrimUpper, 3, false)),
            TokenKind::Add => Some((BinOp::Add, 4, false)),
            TokenKind::Sub => Some((BinOp::Sub, 4, false)),
            TokenKind::Mul => Some((BinOp::Mul, 5, false)),
            TokenKind::Div => Some((BinOp::Div, 5, false)),
            TokenKind::Mod => Some((BinOp::Mod, 5, false)),
            TokenKind::Pow => Some((BinOp::Pow, 6, true)),
            _ => None,
        }
    }

    fn parse_bin_modifier(&mut self, op: BinOp) -> Result<(bool, Option<VectorMatching>)> {
        let mut return_bool = false;
        if self.ident_eq("bool") {
            ensure!(
                op.is_comparison(),
                "bool modifier can only be used on comparison operators"
            );
            self.next();
            return_bool = true;
        }
        let mut on = false;
        let mut has_matching = false;
        let mut matching_labels = Vec::new();
        if self.ident_eq("on") {
            self.next();
            on = true;
            has_matching = true;
            matching_labels = self.parse_label_list()?;
        } else if self.ident_eq("ignoring") {
            self.next();
            on = false;
            has_matching = true;
            matching_labels = self.parse_label_list()?;
        }
        let mut card = if op.is_set() {
            MatchCardinality::ManyToMany
        } else {
            MatchCardinality::OneToOne
        };
        let mut include = Vec::new();
        if self.ident_eq("group_left") {
            let pos = self.peek().pos;
            if !has_matching {
                return Err(self.err_at(pos, "unexpected <group_left>"));
            }
            ensure!(!op.is_set(), "no grouping allowed for set operations");
            self.next();
            card = MatchCardinality::ManyToOne;
            if self.peek().kind == TokenKind::LParen {
                include = self.parse_label_list()?;
            }
        } else if self.ident_eq("group_right") {
            let pos = self.peek().pos;
            if !has_matching {
                return Err(self.err_at(pos, "unexpected <group_right>"));
            }
            ensure!(!op.is_set(), "no grouping allowed for set operations");
            self.next();
            card = MatchCardinality::OneToMany;
            if self.peek().kind == TokenKind::LParen {
                include = self.parse_label_list()?;
            }
        }
        // Reject disabled fill / fill_left / fill_right modifiers in Prom 3.17.0 default mode,
        // ONLY when followed by `(` so bare metric names like `other + fill` remain valid!
        if (self.ident_eq("fill") || self.ident_eq("fill_left") || self.ident_eq("fill_right"))
            && self.peek_n(1).kind == TokenKind::LParen
        {
            return Err(self.err_at(0, "binop fill modifiers are experimental and not enabled"));
        }
        let matching = if has_matching || op.is_set() {
            Some(VectorMatching {
                card,
                matching_labels,
                on,
                include,
            })
        } else {
            None
        };
        Ok((return_bool, matching))
    }

    fn parse_unary(&mut self) -> Result<Expr> {
        match self.peek().kind {
            TokenKind::Add => {
                let pos = self.peek().pos;
                self.next();
                // Unary +/- has precedence 5 (tighter than +, -, *; looser than ^ so `-a^2 == -(a^2)`).
                let inner = self.parse_expr(6)?;
                Ok(Expr::Unary {
                    op: UnaryOp::Add,
                    expr: Box::new(inner),
                    pos,
                })
            }
            TokenKind::Sub => {
                let pos = self.peek().pos;
                self.next();
                let inner = self.parse_expr(6)?;
                Ok(Expr::Unary {
                    op: UnaryOp::Sub,
                    expr: Box::new(inner),
                    pos,
                })
            }
            _ => self.parse_postfix(),
        }
    }

    fn parse_postfix(&mut self) -> Result<Expr> {
        let mut expr = self.parse_primary()?;
        let mut chain = 0usize;
        loop {
            match self.peek().kind {
                TokenKind::LBracket => {
                    chain += 1;
                    if self.depth + chain > MAX_AST_DEPTH {
                        return Err(self
                            .err_at(self.peek().pos, "expression exceeds maximum nesting depth"));
                    }
                    expr = self.parse_bracket_suffix(expr)?;
                }
                TokenKind::At => {
                    expr = self.parse_at_modifier(expr)?;
                }
                TokenKind::Ident(ref s) if s.eq_ignore_ascii_case("offset") => {
                    expr = self.parse_offset_modifier(expr)?;
                }
                TokenKind::Ident(ref s)
                    if s.eq_ignore_ascii_case("anchored") || s.eq_ignore_ascii_case("smoothed") =>
                {
                    let is_anchored = s.eq_ignore_ascii_case("anchored");
                    self.next();
                    match &mut expr {
                        Expr::MatrixSelector(ms) => {
                            ensure!(
                                !ms.vector.anchored && !ms.vector.smoothed,
                                "anchored and smoothed modifiers cannot be used together"
                            );
                            if is_anchored {
                                ms.vector.anchored = true;
                            } else {
                                ms.vector.smoothed = true;
                            }
                        }
                        Expr::VectorSelector(vs) => {
                            ensure!(
                                !vs.anchored && !vs.smoothed,
                                "anchored and smoothed modifiers cannot be used together"
                            );
                            if is_anchored {
                                vs.anchored = true;
                            } else {
                                vs.smoothed = true;
                            }
                        }
                        _ => bail!("anchored/smoothed modifier is only allowed on selectors"),
                    }
                }
                _ => break,
            }
        }
        Ok(expr)
    }

    fn parse_bracket_suffix(&mut self, expr: Expr) -> Result<Expr> {
        self.expect(TokenKind::LBracket)?;
        let (range_expr, has_duration_expr) = self.parse_duration_expr()?;
        let range_ms = match &range_expr {
            DurationExpr::ConstMs(ms) => {
                ensure!(*ms > 0, "duration must be greater than 0");
                *ms
            }
            DurationExpr::Dynamic(_) => 0,
        };
        let dyn_range = matches!(range_expr, DurationExpr::Dynamic(_)).then_some(range_expr);
        if self.peek().kind == TokenKind::Colon {
            self.next();
            let (step_ms, step_expr) = if self.peek().kind == TokenKind::RBracket {
                (0, None)
            } else {
                let (s_expr, _) = self.parse_duration_expr()?;
                match &s_expr {
                    DurationExpr::ConstMs(s) => {
                        ensure!(*s > 0, "subquery step must be greater than 0");
                        (*s, None)
                    }
                    DurationExpr::Dynamic(_) => (0, Some(s_expr)),
                }
            };
            self.expect(TokenKind::RBracket)?;
            ensure!(
                expr.value_type() == ValueType::Vector,
                "expected type instant vector in subquery expression, got {}",
                expr.value_type().as_str()
            );
            Ok(Expr::Subquery(SubqueryExpr {
                expr: Box::new(expr),
                range_ms,
                range_expr: dyn_range,
                step_ms,
                step_expr,
                offset_ms: 0,
                offset_expr: None,
                has_offset: false,
                timestamp_ms: None,
                start_or_end: None,
            }))
        } else {
            self.expect(TokenKind::RBracket)?;
            let mut expr = expr;
            match &mut expr {
                Expr::VectorSelector(vs) => {
                    ensure!(
                        !vs.has_offset && vs.timestamp_ms.is_none() && vs.start_or_end.is_none(),
                        "offset or @ modifier must be placed after range selector"
                    );
                    let vector = std::mem::replace(
                        vs,
                        VectorSelector {
                            name: String::new(),
                            matchers: Vec::new(),
                            offset_ms: 0,
                            offset_expr: None,
                            has_offset: false,
                            timestamp_ms: None,
                            start_or_end: None,
                            anchored: false,
                            smoothed: false,
                            pos: 0,
                        },
                    );
                    Ok(Expr::MatrixSelector(MatrixSelector {
                        vector,
                        range_ms,
                        range_expr: dyn_range,
                        has_duration_expr,
                    }))
                }
                _ => bail!("ranges only allowed for vector selectors"),
            }
        }
    }

    fn parse_at_modifier(&mut self, mut expr: Expr) -> Result<Expr> {
        self.expect(TokenKind::At)?;
        let (ts, soe) = if self.ident_eq("start") {
            self.next();
            self.expect(TokenKind::LParen)?;
            self.expect(TokenKind::RParen)?;
            (None, Some(StartOrEnd::Start))
        } else if self.ident_eq("end") {
            self.next();
            self.expect(TokenKind::LParen)?;
            self.expect(TokenKind::RParen)?;
            (None, Some(StartOrEnd::End))
        } else {
            let (ms, _) = self.parse_at_timestamp()?;
            (Some(ms), None)
        };
        match &mut expr {
            Expr::VectorSelector(vs) => {
                ensure!(
                    vs.timestamp_ms.is_none() && vs.start_or_end.is_none(),
                    "@ modifier cannot be set twice"
                );
                vs.timestamp_ms = ts;
                vs.start_or_end = soe;
            }
            Expr::MatrixSelector(ms) => {
                ensure!(
                    ms.vector.timestamp_ms.is_none() && ms.vector.start_or_end.is_none(),
                    "@ modifier cannot be set twice"
                );
                ms.vector.timestamp_ms = ts;
                ms.vector.start_or_end = soe;
            }
            Expr::Subquery(sq) => {
                ensure!(
                    sq.timestamp_ms.is_none() && sq.start_or_end.is_none(),
                    "@ modifier cannot be set twice"
                );
                sq.timestamp_ms = ts;
                sq.start_or_end = soe;
            }
            _ => bail!(
                "@ modifier must be preceded by an instant vector selector or range vector selector or a subquery"
            ),
        }
        Ok(expr)
    }

    fn parse_offset_modifier(&mut self, mut expr: Expr) -> Result<Expr> {
        self.next(); // consume "offset"
        let (dur_expr, _) = self.parse_signed_duration_expr()?;
        let (dur_ms, dyn_expr) = match dur_expr {
            DurationExpr::ConstMs(ms) => (ms, None),
            other => (0, Some(other)),
        };
        match &mut expr {
            Expr::VectorSelector(vs) => {
                ensure!(
                    vs.offset_ms == 0 && vs.offset_expr.is_none(),
                    "offset may not be set twice"
                );
                vs.offset_ms = dur_ms;
                vs.offset_expr = dyn_expr;
                vs.has_offset = true;
            }
            Expr::MatrixSelector(ms) => {
                ensure!(
                    ms.vector.offset_ms == 0 && ms.vector.offset_expr.is_none(),
                    "offset may not be set twice"
                );
                ms.vector.offset_ms = dur_ms;
                ms.vector.offset_expr = dyn_expr;
                ms.vector.has_offset = true;
            }
            Expr::Subquery(sq) => {
                ensure!(
                    sq.offset_ms == 0 && sq.offset_expr.is_none(),
                    "offset may not be set twice"
                );
                sq.offset_ms = dur_ms;
                sq.offset_expr = dyn_expr;
                sq.has_offset = true;
            }
            _ => bail!(
                "offset modifier must be preceded by an instant vector selector or range vector selector or a subquery"
            ),
        }
        Ok(expr)
    }

    /// Parse `@` modifier timestamp: strictly `(+|-)? <number|duration>` (matches `signed_or_unsigned_number`).
    fn parse_at_timestamp(&mut self) -> Result<(i64, bool)> {
        let mut neg = false;
        if self.peek().kind == TokenKind::Sub {
            self.next();
            neg = true;
        } else if self.peek().kind == TokenKind::Add {
            self.next();
        }
        let pos = self.peek().pos;
        let mut secs = match self.peek().kind.clone() {
            TokenKind::Number(v, _) => {
                self.next();
                v
            }
            TokenKind::Duration(ms, _) => {
                self.next();
                (ms as f64) / 1000.0
            }
            other => {
                return Err(self.err_at(
                    pos,
                    format!("unexpected {other:?} in @, expected timestamp"),
                ));
            }
        };
        if neg {
            secs = -secs;
        }
        ensure!(secs.is_finite(), "invalid @ timestamp value");
        let ms = (secs * 1000.0).round();
        ensure!(
            ms >= i64::MIN as f64 && ms <= i64::MAX as f64,
            "@ timestamp out of int64 range"
        );
        Ok((ms as i64, false))
    }

    /// Parse Prometheus 3.17.0 duration expressions (`5m`, `1m+4m`, `step()`, `range()`, `min_of(...)`, `max_of(...)`).
    fn parse_signed_duration_expr(&mut self) -> Result<(DurationExpr, bool)> {
        let mut neg = false;
        if self.peek().kind == TokenKind::Sub {
            self.next();
            neg = true;
        } else if self.peek().kind == TokenKind::Add {
            self.next();
        }
        // Fast path for plain duration literals (e.g. `1001ms`, `-1001ms`): preserve exact integer ms.
        if let TokenKind::Duration(ms, _) = self.peek().kind {
            self.next();
            let signed_ms = if neg {
                ms.checked_neg()
                    .ok_or_else(|| anyhow::anyhow!("duration out of range"))?
            } else {
                ms
            };
            return Ok((DurationExpr::ConstMs(signed_ms), false));
        }
        let start_pos = self.peek().pos;
        let (mut node, is_expr, has_step) = self.parse_dur_atom()?;
        let end_pos = self.peek().pos;
        if neg {
            node = DurNode::Neg(Box::new(node));
        }
        if has_step {
            Ok((DurationExpr::Dynamic(Box::new(node)), true))
        } else {
            let secs = node.eval_secs(0, 0)?;
            ensure!(
                secs.is_finite(),
                "{start_pos}:{end_pos}: duration is NaN or infinite"
            );
            ensure!(
                (-MAX_DURATION_SECS..=MAX_DURATION_SECS).contains(&secs),
                "duration out of range"
            );
            Ok((DurationExpr::ConstMs((secs * 1000.0) as i64), is_expr))
        }
    }

    fn parse_duration_expr(&mut self) -> Result<(DurationExpr, bool)> {
        // Fast path for plain duration literals (`metric[1001ms]`, `metric[1001ms:1003ms]`):
        // Prometheus `parseDuration` computes exact integer milliseconds without f64 seconds round-trip.
        if let TokenKind::Duration(ms, _) = self.peek().kind
            && !matches!(
                self.peek_n(1).kind,
                TokenKind::Add
                    | TokenKind::Sub
                    | TokenKind::Mul
                    | TokenKind::Div
                    | TokenKind::Mod
                    | TokenKind::Pow
            )
        {
            self.next();
            return Ok((DurationExpr::ConstMs(ms), false));
        }
        let start_pos = self.peek().pos;
        let (node, is_expr, has_step) = self.parse_dur_add(true)?;
        let end_pos = self.peek().pos;
        if has_step {
            Ok((DurationExpr::Dynamic(Box::new(node)), true))
        } else {
            let secs = node.eval_secs(0, 0)?;
            ensure!(
                secs.is_finite(),
                "{start_pos}:{end_pos}: duration is NaN or infinite"
            );
            ensure!(
                (-MAX_DURATION_SECS..=MAX_DURATION_SECS).contains(&secs),
                "duration out of range"
            );
            Ok((DurationExpr::ConstMs((secs * 1000.0) as i64), is_expr))
        }
    }

    fn parse_dur_add(&mut self, allow_unary: bool) -> Result<(DurNode, bool, bool)> {
        self.enter_depth(self.peek().pos)?;
        let res = self.parse_dur_add_inner(allow_unary);
        self.leave_depth();
        res
    }

    fn parse_dur_add_inner(&mut self, allow_unary: bool) -> Result<(DurNode, bool, bool)> {
        let (mut lhs, mut is_expr, mut has_step) = self.parse_dur_mul(allow_unary)?;
        let mut chain = 0usize;
        while matches!(self.peek().kind, TokenKind::Add | TokenKind::Sub) {
            chain += 1;
            if self.depth + chain > MAX_AST_DEPTH {
                return Err(
                    self.err_at(self.peek().pos, "expression exceeds maximum nesting depth")
                );
            }
            let op = if self.next().kind == TokenKind::Add {
                DurOp::Add
            } else {
                DurOp::Sub
            };
            let (rhs, _, rs) = self.parse_dur_mul(true)?;
            lhs = DurNode::Bin {
                op,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
            };
            is_expr = true;
            has_step |= rs;
        }
        Ok((lhs, is_expr, has_step))
    }

    fn parse_dur_mul(&mut self, allow_unary: bool) -> Result<(DurNode, bool, bool)> {
        let (mut lhs, mut is_expr, mut has_step) = self.parse_dur_pow(allow_unary)?;
        let mut chain = 0usize;
        while matches!(
            self.peek().kind,
            TokenKind::Mul | TokenKind::Div | TokenKind::Mod
        ) {
            chain += 1;
            if self.depth + chain > MAX_AST_DEPTH {
                return Err(
                    self.err_at(self.peek().pos, "expression exceeds maximum nesting depth")
                );
            }
            let op = match self.next().kind {
                TokenKind::Mul => DurOp::Mul,
                TokenKind::Div => DurOp::Div,
                TokenKind::Mod => DurOp::Mod,
                _ => unreachable!(),
            };
            let (rhs, _, rs) = self.parse_dur_pow(true)?;
            lhs = DurNode::Bin {
                op,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
            };
            is_expr = true;
            has_step |= rs;
        }
        Ok((lhs, is_expr, has_step))
    }

    fn parse_dur_pow(&mut self, allow_unary: bool) -> Result<(DurNode, bool, bool)> {
        self.enter_depth(self.peek().pos)?;
        let res = self.parse_dur_pow_inner(allow_unary);
        self.leave_depth();
        res
    }

    fn parse_dur_pow_inner(&mut self, allow_unary: bool) -> Result<(DurNode, bool, bool)> {
        let (mut neg, mut unary_used) = (false, false);
        if allow_unary {
            if self.peek().kind == TokenKind::Sub {
                self.next();
                neg = true;
                unary_used = true;
            } else if self.peek().kind == TokenKind::Add {
                self.next();
                unary_used = true;
            }
        }
        let (mut lhs, mut is_expr, mut has_step) = self.parse_dur_atom()?;
        if self.peek().kind == TokenKind::Pow {
            self.next();
            let (rhs, _, rs) = self.parse_dur_pow(true)?;
            lhs = DurNode::Bin {
                op: DurOp::Pow,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
            };
            is_expr = true;
            has_step |= rs;
        }
        if neg {
            lhs = DurNode::Neg(Box::new(lhs));
        }
        Ok((lhs, is_expr || unary_used, has_step))
    }

    fn parse_dur_atom(&mut self) -> Result<(DurNode, bool, bool)> {
        match self.peek().kind.clone() {
            TokenKind::Duration(ms, _) => {
                self.next();
                Ok((DurNode::ConstSecs((ms as f64) / 1000.0), false, false))
            }
            TokenKind::Number(v, _) => {
                self.next();
                ensure!(v.is_finite(), "invalid duration factor");
                ensure!(
                    (-MAX_DURATION_SECS..=MAX_DURATION_SECS).contains(&v),
                    "duration out of range"
                );
                Ok((DurNode::ConstSecs(v), true, false))
            }
            TokenKind::Ident(ref s)
                if s.eq_ignore_ascii_case("step") && self.peek_n(1).kind == TokenKind::LParen =>
            {
                self.next();
                self.expect(TokenKind::LParen)?;
                self.expect(TokenKind::RParen)?;
                Ok((DurNode::Step, true, true))
            }
            TokenKind::Ident(ref s)
                if s.eq_ignore_ascii_case("range") && self.peek_n(1).kind == TokenKind::LParen =>
            {
                self.next();
                self.expect(TokenKind::LParen)?;
                self.expect(TokenKind::RParen)?;
                Ok((DurNode::Range, true, true))
            }
            TokenKind::Ident(ref s)
                if (s.eq_ignore_ascii_case("min_of") || s.eq_ignore_ascii_case("max_of"))
                    && self.peek_n(1).kind == TokenKind::LParen =>
            {
                let is_min = s.eq_ignore_ascii_case("min_of");
                self.next();
                self.expect(TokenKind::LParen)?;
                let (arg1, _, hs1) = self.parse_dur_add(true)?;
                self.expect(TokenKind::Comma)?;
                let (arg2, _, hs2) = self.parse_dur_add(true)?;
                self.expect(TokenKind::RParen)?;
                let args = vec![arg1, arg2];
                let node = if is_min {
                    DurNode::MinOf(args)
                } else {
                    DurNode::MaxOf(args)
                };
                Ok((node, true, hs1 || hs2))
            }
            TokenKind::LParen => {
                self.next();
                let (v, _, has_step) = self.parse_dur_add(true)?;
                self.expect(TokenKind::RParen)?;
                Ok((v, true, has_step))
            }
            other => bail!(
                "expected duration, got {other:?} at position {}",
                self.peek().pos
            ),
        }
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        let tok_pos = self.peek().pos;
        match self.peek().kind.clone() {
            TokenKind::Number(v, _) => {
                self.next();
                Ok(Expr::NumberLiteral(v, tok_pos))
            }
            TokenKind::Duration(ms, _) => {
                self.next();
                Ok(Expr::NumberLiteral((ms as f64) / 1000.0, tok_pos))
            }
            TokenKind::String(s, raw) => {
                self.next();
                Ok(Expr::StringLiteral(s, raw, tok_pos))
            }
            TokenKind::LParen => {
                self.next();
                let inner = self.parse_expr(0)?;
                self.expect(TokenKind::RParen)?;
                Ok(Expr::Paren(Box::new(inner), tok_pos))
            }
            TokenKind::LBrace => {
                let pos = self.peek().pos;
                let vs = self.parse_brace_selector(None, pos)?;
                Ok(Expr::VectorSelector(vs))
            }
            TokenKind::Ident(name) => {
                // Check for aggregator: `<agg> ( ... )` or `<agg> by (...) (...)` or `<agg> without (...) (...)`
                if let Some(op) = parse_agg_op(&name)
                    && (self.peek_n(1).kind == TokenKind::LParen
                        || self.ident_n_eq(1, "by")
                        || self.ident_n_eq(1, "without"))
                {
                    return self.parse_aggregate(op);
                }
                // Reject disabled experimental aggregators (limitk, limit_ratio) when used as aggregators.
                if (name.eq_ignore_ascii_case("limitk") || name.eq_ignore_ascii_case("limit_ratio"))
                    && (self.peek_n(1).kind == TokenKind::LParen
                        || self.ident_n_eq(1, "by")
                        || self.ident_n_eq(1, "without"))
                {
                    let pos = self.peek().pos;
                    return Err(self.err_at(
                        pos,
                        format!(
                            "{}() is experimental and must be enabled with --enable-feature=promql-experimental-functions",
                            name.to_ascii_lowercase()
                        ),
                    ));
                }
                // Check for function call: `ident(...)`
                if self.peek_n(1).kind == TokenKind::LParen {
                    let fn_pos = self.peek().pos;
                    self.next(); // name
                    self.expect(TokenKind::LParen)?;
                    let mut args = Vec::new();
                    if self.peek().kind != TokenKind::RParen {
                        loop {
                            if self.at_eof() {
                                return Err(
                                    self.err_at(self.peek().pos, "unclosed left parenthesis")
                                );
                            }
                            args.push(self.parse_expr(0)?);
                            if self.peek().kind == TokenKind::Comma {
                                let comma_pos = self.peek().pos;
                                self.next();
                                if self.peek().kind == TokenKind::RParen {
                                    return Err(self.err_at(
                                        comma_pos,
                                        "trailing commas not allowed in function call args",
                                    ));
                                }
                            } else {
                                break;
                            }
                        }
                    }
                    if self.peek().kind != TokenKind::RParen {
                        return Err(self.err_at(self.peek().pos, "unclosed left parenthesis"));
                    }
                    self.next();
                    if is_disabled_experimental_fn(&name) {
                        return Err(
                            self.err_at(fn_pos, format!("function {name:?} is not enabled"))
                        );
                    }
                    if lookup_function(&name).is_none() {
                        return Err(
                            self.err_at(fn_pos, format!("unknown function with name {name:?}"))
                        );
                    }
                    return Ok(Expr::Call {
                        func: name,
                        args,
                        pos: fn_pos,
                    });
                }
                // Otherwise, metric selector (possibly followed by `{...}`)
                let pos = self.peek().pos;
                ensure!(
                    is_valid_metric_ident(&name),
                    "unexpected keyword {name:?} at position {pos}"
                );
                self.next();
                if self.peek().kind == TokenKind::LBrace {
                    let vs = self.parse_brace_selector(Some(name), pos)?;
                    Ok(Expr::VectorSelector(vs))
                } else {
                    Ok(Expr::VectorSelector(VectorSelector {
                        matchers: vec![Matcher::new("__name__", MatchOp::Equal, name.clone())],
                        name,
                        pos,
                        offset_ms: 0,
                        offset_expr: None,
                        has_offset: false,
                        timestamp_ms: None,
                        start_or_end: None,
                        anchored: false,
                        smoothed: false,
                    }))
                }
            }
            other => bail!("unexpected token {other:?} at position {}", self.peek().pos),
        }
    }

    fn parse_aggregate(&mut self, op: AggOp) -> Result<Expr> {
        let agg_pos = self.peek().pos;
        self.next(); // consume aggregator keyword
        let mut grouping = Vec::new();
        let mut without = false;
        let mut has_clause = false;
        if self.ident_eq("by") {
            self.next();
            grouping = self.parse_label_list()?;
            has_clause = true;
        } else if self.ident_eq("without") {
            self.next();
            grouping = self.parse_label_list()?;
            without = true;
            has_clause = true;
        }
        self.expect(TokenKind::LParen)?;
        let (param, expr) = if op.takes_param() {
            if self.at_eof() {
                return Err(self.err_at(self.peek().pos, "unclosed left parenthesis"));
            }
            let param = self.parse_expr(0)?;
            self.expect(TokenKind::Comma)?;
            let expr = self.parse_expr(0)?;
            (Some(Box::new(param)), Box::new(expr))
        } else {
            if self.at_eof() {
                return Err(self.err_at(self.peek().pos, "unclosed left parenthesis"));
            }
            let expr = self.parse_expr(0)?;
            (None, Box::new(expr))
        };
        if self.peek().kind != TokenKind::RParen {
            return Err(self.err_at(self.peek().pos, "unclosed left parenthesis"));
        }
        self.next();
        if !has_clause {
            if self.ident_eq("by") {
                self.next();
                grouping = self.parse_label_list()?;
            } else if self.ident_eq("without") {
                self.next();
                grouping = self.parse_label_list()?;
                without = true;
            }
        }
        Ok(Expr::Aggregate {
            op,
            expr,
            param,
            grouping,
            without,
            pos: agg_pos,
        })
    }

    fn parse_vector_selector_only(&mut self) -> Result<VectorSelector> {
        let pos = self.peek().pos;
        match self.peek().kind.clone() {
            TokenKind::LBrace => self.parse_brace_selector(None, pos),
            TokenKind::Ident(name) => {
                ensure!(is_valid_metric_ident(&name), "invalid metric name {name:?}");
                self.next();
                if self.peek().kind == TokenKind::LBrace {
                    self.parse_brace_selector(Some(name), pos)
                } else {
                    Ok(VectorSelector {
                        matchers: vec![Matcher::new("__name__", MatchOp::Equal, name.clone())],
                        name,
                        pos,
                        offset_ms: 0,
                        offset_expr: None,
                        has_offset: false,
                        timestamp_ms: None,
                        start_or_end: None,
                        anchored: false,
                        smoothed: false,
                    })
                }
            }
            other => bail!("expected metric selector, got {other:?}"),
        }
    }

    fn parse_brace_selector(
        &mut self,
        prefix_name: Option<String>,
        pos: usize,
    ) -> Result<VectorSelector> {
        self.expect(TokenKind::LBrace)?;
        let mut matchers = Vec::new();
        let name = prefix_name.unwrap_or_default();
        if !name.is_empty() {
            matchers.push(Matcher::new("__name__", MatchOp::Equal, name.clone()));
        }
        while self.peek().kind != TokenKind::RBrace {
            // Check for UTF-8 quoted metric name shorthand: `{"metric.name"}` or `{"metric.name", a="1"}`
            if let TokenKind::String(s, _) = &self.peek().kind
                && !matches!(
                    self.peek_n(1).kind,
                    TokenKind::Eq | TokenKind::Neq | TokenKind::EqlRegex | TokenKind::NeqRegex
                )
            {
                let metric_name = s.clone();
                self.next();
                // Match Prometheus `checkAST`: only unquoted prefix metric names forbid `__name__` inside braces.
                ensure!(
                    name.is_empty(),
                    "metric name must not be set twice: {name:?} or {metric_name:?}"
                );
                ensure!(!metric_name.is_empty(), "empty metric name");
                matchers.push(Matcher::new("__name__", MatchOp::Equal, metric_name));
            } else {
                let label = self.parse_matcher_label()?;
                let op = match self.next().kind {
                    TokenKind::Eq => MatchOp::Equal,
                    TokenKind::Neq => MatchOp::NotEqual,
                    TokenKind::EqlRegex => MatchOp::Regexp,
                    TokenKind::NeqRegex => MatchOp::NotRegexp,
                    other => bail!("expected label match operator, got {other:?}"),
                };
                let TokenKind::String(val, _) = self.next().kind else {
                    bail!("expected string value in label matcher");
                };
                if label == "__name__" && !name.is_empty() {
                    bail!("metric name must not be set twice: {name:?} or {val:?}");
                }
                matchers.push(Matcher::new(label, op, val));
            }
            if self.peek().kind == TokenKind::Comma {
                self.next();
            } else {
                break;
            }
        }
        self.expect(TokenKind::RBrace)?;
        Ok(VectorSelector {
            name,
            matchers,
            pos,
            offset_ms: 0,
            offset_expr: None,
            has_offset: false,
            timestamp_ms: None,
            start_or_end: None,
            anchored: false,
            smoothed: false,
        })
    }
}

fn parse_agg_op(s: &str) -> Option<AggOp> {
    match s.to_ascii_lowercase().as_str() {
        "sum" => Some(AggOp::Sum),
        "min" => Some(AggOp::Min),
        "max" => Some(AggOp::Max),
        "avg" => Some(AggOp::Avg),
        "group" => Some(AggOp::Group),
        "stddev" => Some(AggOp::Stddev),
        "stdvar" => Some(AggOp::Stdvar),
        "count" => Some(AggOp::Count),
        "count_values" => Some(AggOp::CountValues),
        "bottomk" => Some(AggOp::Bottomk),
        "topk" => Some(AggOp::Topk),
        "quantile" => Some(AggOp::Quantile),
        _ => None,
    }
}

fn is_valid_metric_ident(s: &str) -> bool {
    !matches!(
        s.to_ascii_lowercase().as_str(),
        "bool" | "on" | "ignoring" | "group_left" | "group_right" | "atan2"
    )
}

/// Static AST validation & type-checking matching Prometheus 3.17.0 `parser.checkAST`.
fn check_ast(input: &str, expr: &mut Expr) -> Result<()> {
    check_node(input, expr)?;
    Ok(())
}

fn expr_start_pos(expr: &Expr) -> usize {
    expr.pos()
}

fn check_node(input: &str, expr: &mut Expr) -> Result<()> {
    match expr {
        Expr::NumberLiteral(_, _) | Expr::StringLiteral(_, _, _) => Ok(()),
        Expr::VectorSelector(vs) => {
            let sel = CompiledSelector::from_matchers(vs.matchers.clone())?;
            ensure!(
                sel.has_non_empty_matcher(),
                "vector selector must contain at least one non-empty matcher"
            );
            Ok(())
        }
        Expr::MatrixSelector(ms) => {
            let sel = CompiledSelector::from_matchers(ms.vector.matchers.clone())?;
            ensure!(
                sel.has_non_empty_matcher(),
                "vector selector must contain at least one non-empty matcher"
            );
            Ok(())
        }
        Expr::Subquery(sq) => {
            check_node(input, &mut sq.expr)?;
            ensure!(
                sq.expr.value_type() == ValueType::Vector,
                "subquery requires instant vector"
            );
            Ok(())
        }
        Expr::Paren(inner, _) => check_node(input, inner),
        Expr::Unary { expr, .. } => {
            check_node(input, expr)?;
            ensure!(
                matches!(expr.value_type(), ValueType::Scalar | ValueType::Vector),
                "unary expression only allowed on expressions of type scalar or instant vector, got {:?}",
                expr.value_type().as_str()
            );
            Ok(())
        }
        Expr::Binary {
            op,
            lhs,
            rhs,
            matching,
            return_bool,
            ..
        } => {
            check_node(input, lhs)?;
            check_node(input, rhs)?;
            let lt = lhs.value_type();
            let rt = rhs.value_type();
            if !matches!(lt, ValueType::Scalar | ValueType::Vector) {
                let (l, c) = line_col(input, expr_start_pos(lhs));
                bail!(
                    "{l}:{c}: parse error: binary expression must contain only scalar and instant vector types"
                );
            }
            if !matches!(rt, ValueType::Scalar | ValueType::Vector) {
                let (l, c) = line_col(input, expr_start_pos(rhs));
                bail!(
                    "{l}:{c}: parse error: binary expression must contain only scalar and instant vector types"
                );
            }
            if op.is_set() {
                ensure!(
                    lt == ValueType::Vector && rt == ValueType::Vector,
                    "set operator {:?} only allowed between instant vectors",
                    op.as_str()
                );
            }
            if op.is_trim() {
                ensure!(
                    lt == ValueType::Vector && matches!(rt, ValueType::Scalar | ValueType::Vector),
                    "operator {:?} only allowed between vector and scalar or vector",
                    op.as_str()
                );
            }
            if lt != ValueType::Vector || rt != ValueType::Vector {
                if let Some(m) = matching {
                    if !m.matching_labels.is_empty() {
                        bail!("vector matching only allowed between instant vectors");
                    }
                    // Matches Prometheus `promql/parser/parse.go:836` (`n.VectorMatching = nil`).
                    *matching = None;
                }
                if lt == ValueType::Scalar
                    && rt == ValueType::Scalar
                    && op.is_comparison()
                    && !*return_bool
                {
                    bail!("comparisons between scalars must use BOOL modifier");
                }
            }
            if let Some(m) = matching {
                let mut seen = std::collections::HashSet::new();
                for lbl in &m.matching_labels {
                    ensure!(
                        seen.insert(lbl),
                        "label {lbl:?} must not occur twice in on/ignoring"
                    );
                }
                let mut inc = std::collections::HashSet::new();
                for lbl in &m.include {
                    ensure!(
                        inc.insert(lbl),
                        "label {lbl:?} must not occur twice in group modifier"
                    );
                    if m.on {
                        ensure!(
                            !seen.contains(lbl),
                            "label {lbl:?} must not occur in ON and GROUP clause at once"
                        );
                    }
                }
            }
            Ok(())
        }
        Expr::Aggregate {
            op,
            expr,
            param,
            grouping,
            ..
        } => {
            check_node(input, expr)?;
            ensure!(
                expr.value_type() == ValueType::Vector,
                "expected type instant vector in aggregation expression, got {}",
                expr.value_type().as_str()
            );
            if let Some(p) = param {
                check_node(input, p)?;
                ensure!(
                    p.value_type() == op.param_type(),
                    "expected type {} in aggregation expression, got {}",
                    op.param_type().as_str(),
                    p.value_type().as_str()
                );
            }
            let mut seen = std::collections::HashSet::new();
            for lbl in grouping.iter() {
                ensure!(seen.insert(lbl), "duplicate grouping label {lbl:?}");
            }
            Ok(())
        }
        Expr::Call { func, args, .. } => {
            let Some(spec) = lookup_function(func) else {
                bail!("unknown function with name {func:?}");
            };
            let nargs = spec.arg_types.len();
            if spec.variadic == 0 {
                ensure!(
                    args.len() == nargs,
                    "expected {nargs} argument(s) in call to {func:?}, got {}",
                    args.len()
                );
            } else if spec.variadic > 0 {
                let min_args = nargs.saturating_sub(1);
                let max_args = min_args + spec.variadic as usize;
                ensure!(
                    args.len() >= min_args && args.len() <= max_args,
                    "expected between {min_args} and {max_args} argument(s) in call to {func:?}, got {}",
                    args.len()
                );
            } else {
                let min_args = nargs.saturating_sub(1);
                ensure!(
                    args.len() >= min_args,
                    "expected at least {min_args} argument(s) in call to {func:?}, got {}",
                    args.len()
                );
            }
            for (i, arg) in args.iter_mut().enumerate() {
                check_node(input, arg)?;
                let expected = if i < nargs {
                    spec.arg_types[i]
                } else {
                    *spec.arg_types.last().unwrap()
                };
                ensure!(
                    arg.value_type() == expected,
                    "expected type {} in call to function {func:?}, got {}",
                    expected.as_str(),
                    arg.value_type().as_str()
                );
            }
            Ok(())
        }
    }
}

/// Strip outer parentheses for batch/slide pattern matching.
fn unwrap_parens(mut expr: &Expr) -> &Expr {
    while let Expr::Paren(inner, _) = expr {
        expr = inner;
    }
    expr
}

/// Matches `promql/engine.go:canSlide`.
pub fn can_slide(expr: &Expr, step_ms: i64) -> bool {
    if step_ms <= 0 {
        return false;
    }
    let mut e = unwrap_parens(expr);
    if let Expr::Aggregate {
        op, expr: inner, ..
    } = e
    {
        if !matches!(
            op,
            AggOp::Sum | AggOp::Min | AggOp::Max | AggOp::Avg | AggOp::Count | AggOp::Group
        ) {
            return false;
        }
        e = unwrap_parens(inner);
    }
    let Expr::Call { func, args, .. } = e else {
        return false;
    };
    if args.len() != 1 {
        return false;
    }
    if !matches!(
        func.as_str(),
        "rate"
            | "irate"
            | "increase"
            | "delta"
            | "idelta"
            | "resets"
            | "changes"
            | "count_over_time"
            | "min_over_time"
            | "max_over_time"
            | "sum_over_time"
            | "avg_over_time"
            | "last_over_time"
            | "present_over_time"
    ) {
        return false;
    }
    let Expr::MatrixSelector(ms) = unwrap_parens(&args[0]) else {
        return false;
    };
    if ms.has_duration_expr || ms.range_ms < step_ms {
        return false;
    }
    let vs = &ms.vector;
    !vs.name.is_empty()
        && vs.timestamp_ms.is_none()
        && vs.start_or_end.is_none()
        && !vs.has_offset
        && !vs.anchored
        && !vs.smoothed
}

/// Build a `BatchPlan` wire payload ONLY for distributed cluster `Scan::Window` RPC pushdown
/// (`Source::Cluster` gateway -> storage shard replicas). Never invoked on local storage, which
/// executes every PromQL expression through the unified general-purpose physical engine.
pub(crate) fn cluster_window_plan(
    expr: &Expr,
    start_ms: i64,
    end_ms: i64,
    step_ns: i64,
    lookback_ns: i64,
) -> Option<BatchPlan> {
    if step_ns % 1_000_000 != 0 {
        return None;
    }
    let step = step_ns / 1_000_000;
    if step < 0 || end_ms < start_ms || start_ms < 0 || end_ms >= i64::MAX - step {
        return None;
    }
    let mut e = expr;
    while let Expr::Paren(p, _) = e {
        e = p;
    }
    let mut aggregate = String::new();
    let mut grouping = Vec::new();
    let mut without = false;
    if let Expr::Aggregate {
        op,
        expr: inner,
        grouping: g,
        without: w,
        ..
    } = e
    {
        if !matches!(
            op,
            AggOp::Sum | AggOp::Count | AggOp::Max | AggOp::Min | AggOp::Avg | AggOp::Group
        ) {
            return None;
        }
        aggregate = op.as_str().to_owned();
        grouping = g.clone();
        without = *w;
        e = inner;
        while let Expr::Paren(p, _) = e {
            e = p;
        }
    }
    let (vs, function, window, param) = match e {
        Expr::Call { func, args, .. } => {
            let (ms_arg, param) = if func == "predict_linear" {
                if args.len() != 2 {
                    return None;
                }
                let mut p_arg = &args[1];
                while let Expr::Paren(p, _) = p_arg {
                    p_arg = p;
                }
                let Expr::NumberLiteral(v, _) = p_arg else {
                    return None;
                };
                if !v.is_finite() {
                    return None;
                }
                (&args[0], Some(*v))
            } else if func == "quantile_over_time" {
                if args.len() != 2 {
                    return None;
                }
                let mut p_arg = &args[0];
                while let Expr::Paren(p, _) = p_arg {
                    p_arg = p;
                }
                let Expr::NumberLiteral(v, _) = p_arg else {
                    return None;
                };
                // Out-of-range or NaN quantiles emit Prometheus warnings; keep on general path.
                if !v.is_finite() || !(0.0..=1.0).contains(v) {
                    return None;
                }
                (&args[1], Some(*v))
            } else {
                if args.len() != 1 {
                    return None;
                }
                (&args[0], None)
            };
            let mut inner_ms = ms_arg;
            while let Expr::Paren(p, _) = inner_ms {
                inner_ms = p;
            }
            let Expr::MatrixSelector(ms) = inner_ms else {
                return None;
            };
            if ms.has_duration_expr {
                return None;
            }
            match func.as_str() {
                "rate" | "increase" => {
                    let n = &ms.vector.name;
                    if !n.ends_with("_total")
                        && !n.ends_with("_count")
                        && !n.ends_with("_sum")
                        && !n.ends_with("_bucket")
                    {
                        return None;
                    }
                }
                "delta" | "max_over_time" | "min_over_time" | "count_over_time"
                | "present_over_time" | "last_over_time" | "resets" | "changes"
                | "sum_over_time" | "avg_over_time" | "deriv" | "predict_linear"
                | "stddev_over_time" | "stdvar_over_time" | "quantile_over_time" => {}
                _ => return None,
            }
            (&ms.vector, func.clone(), ms.range_ms, param)
        }
        Expr::VectorSelector(vs) => {
            if aggregate.is_empty() || lookback_ns % 1_000_000 != 0 {
                return None;
            }
            let lb = if lookback_ns > 0 {
                lookback_ns / 1_000_000
            } else {
                crate::options::DEFAULT_LOOKBACK_MS
            };
            (vs, "selector".to_owned(), lb, None)
        }
        _ => return None,
    };
    if vs.name.is_empty()
        || vs.name.contains(":zm:")
        || vs.timestamp_ms.is_some()
        || vs.start_or_end.is_some()
        || vs.anchored
        || vs.smoothed
        || vs.has_offset
        || window <= 0
    {
        return None;
    }
    Some(BatchPlan {
        matchers: vs.matchers.clone(),
        function,
        aggregate,
        grouping,
        without,
        start: start_ms,
        end: end_ms,
        step,
        window,
        max_samples: SAMPLE_LIMIT,
        param,
    })
}
