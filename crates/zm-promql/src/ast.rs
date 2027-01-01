//! PromQL 3.17.0 AST, operator definitions, and built-in function registry.
use crate::matcher::Matcher;
use ValueType as V;
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueType {
    None,
    Vector,
    Scalar,
    Matrix,
    String,
}
impl ValueType {
    pub fn as_str(self) -> &'static str {
        ["none", "vector", "scalar", "matrix", "string"][self as usize]
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnaryOp {
    Add,
    Sub,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
    Atan2,
    BitAnd,
    BitOr,
    BitXor,
    Eq,
    Neq,
    Lt,
    Lte,
    Gt,
    Gte,
    TrimLower,
    TrimUpper,
    And,
    Or,
    Unless,
}
impl BinOp {
    pub fn is_comparison(self) -> bool {
        (self as u8) >= (Self::Eq as u8) && (self as u8) <= (Self::Gte as u8)
    }
    pub fn is_set(self) -> bool {
        matches!(self, Self::And | Self::Or | Self::Unless)
    }
    pub fn is_trim(self) -> bool {
        matches!(self, Self::TrimLower | Self::TrimUpper)
    }
    pub fn as_str(self) -> &'static str {
        [
            "+", "-", "*", "/", "%", "^", "atan2", "bitand", "bitor", "bitxor", "==", "!=", "<",
            "<=", ">", ">=", ">/", "</", "and", "or", "unless",
        ][self as usize]
    }
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MatchCardinality {
    #[default]
    OneToOne,
    ManyToOne,
    OneToMany,
    ManyToMany,
}
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VectorMatching {
    pub card: MatchCardinality,
    pub matching_labels: Vec<String>,
    pub on: bool,
    pub include: Vec<String>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggOp {
    Sum,
    Min,
    Max,
    Avg,
    Group,
    Stddev,
    Stdvar,
    Count,
    CountValues,
    Bottomk,
    Topk,
    Quantile,
}
impl AggOp {
    pub fn as_str(self) -> &'static str {
        if matches!(self, Self::CountValues) {
            return "count_values";
        }
        [
            "sum", "min", "max", "avg", "group", "stddev", "stdvar", "count", "", "bottomk",
            "topk", "quantile",
        ][self as usize]
    }
    pub fn takes_param(self) -> bool {
        (self as u8) >= (Self::CountValues as u8)
    }
    pub fn param_type(self) -> ValueType {
        match self {
            Self::CountValues => V::String,
            Self::Topk | Self::Bottomk | Self::Quantile => V::Scalar,
            _ => V::None,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartOrEnd {
    Start,
    End,
}
#[derive(Clone, Debug, PartialEq)]
pub enum DurationExpr {
    ConstMs(i64),
    Dynamic(Box<DurNode>),
}
#[derive(Clone, Debug, PartialEq)]
pub enum DurNode {
    ConstSecs(f64),
    Step,
    Range,
    Neg(Box<DurNode>),
    MinOf(Vec<DurNode>),
    MaxOf(Vec<DurNode>),
    Bin {
        op: DurOp,
        lhs: Box<DurNode>,
        rhs: Box<DurNode>,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DurOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Pow,
}
pub const MAX_DURATION_SECS: f64 = (1u64 << 63) as f64 / 1e9;
impl DurNode {
    pub fn eval_secs(&self, step_ms: i64, range_ms: i64) -> Result<f64> {
        let ev = |n: &Self| n.eval_secs(step_ms, range_ms);
        match self {
            Self::ConstSecs(v) => Ok(*v),
            Self::Step => Ok(step_ms as f64 / 1000.0),
            Self::Range => Ok(range_ms as f64 / 1000.0),
            Self::Neg(i) => Ok(-ev(i)?),
            Self::MinOf(args) | Self::MaxOf(args) => {
                let min = matches!(self, Self::MinOf(_));
                let mut best: Option<f64> = None;
                for a in args {
                    let v = ev(a)?;
                    if !v.is_nan() && best.is_none_or(|b| if min { v < b } else { v > b }) {
                        best = Some(v);
                    }
                }
                Ok(best.unwrap_or(f64::NAN))
            }
            Self::Bin { op, lhs, rhs } => {
                let (l, r) = (ev(lhs)?, ev(rhs)?);
                match op {
                    DurOp::Add => Ok(l + r),
                    DurOp::Sub => Ok(l - r),
                    DurOp::Mul => Ok(l * r),
                    DurOp::Div if r == 0.0 => bail!("division by zero"),
                    DurOp::Mod if r == 0.0 => bail!("modulo by zero"),
                    DurOp::Div => Ok(l / r),
                    DurOp::Mod => Ok(l % r),
                    DurOp::Pow => Ok(l.powf(r)),
                }
            }
        }
    }
}
impl DurationExpr {
    pub fn eval_ms(&self, step_ms: i64, range_ms: i64) -> Result<i64> {
        match self {
            Self::ConstMs(ms) => Ok(*ms),
            Self::Dynamic(n) => {
                let s = n.eval_secs(step_ms, range_ms)?;
                ensure!(s.is_finite(), "duration is NaN or infinite");
                let ok = (-MAX_DURATION_SECS..=MAX_DURATION_SECS).contains(&s);
                ensure!(ok, "duration out of range");
                Ok((s * 1000.0) as i64)
            }
        }
    }
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct VectorSelector {
    pub name: String,
    pub matchers: Vec<Matcher>,
    pub pos: usize,
    pub offset_ms: i64,
    pub offset_expr: Option<DurationExpr>,
    pub has_offset: bool,
    pub timestamp_ms: Option<i64>,
    pub start_or_end: Option<StartOrEnd>,
    pub anchored: bool,
    pub smoothed: bool,
}
#[derive(Clone, Debug, PartialEq)]
pub struct MatrixSelector {
    pub vector: VectorSelector,
    pub range_ms: i64,
    pub range_expr: Option<DurationExpr>,
    pub has_duration_expr: bool,
}
#[derive(Clone, Debug, PartialEq)]
pub struct SubqueryExpr {
    pub expr: Box<Expr>,
    pub range_ms: i64,
    pub range_expr: Option<DurationExpr>,
    pub step_ms: i64,
    pub step_expr: Option<DurationExpr>,
    pub offset_ms: i64,
    pub offset_expr: Option<DurationExpr>,
    pub has_offset: bool,
    pub timestamp_ms: Option<i64>,
    pub start_or_end: Option<StartOrEnd>,
}
#[derive(Clone, Debug, PartialEq)]
pub enum Expr {
    NumberLiteral(f64, usize),
    StringLiteral(String, Vec<u8>, usize),
    VectorSelector(VectorSelector),
    MatrixSelector(MatrixSelector),
    Subquery(SubqueryExpr),
    Paren(Box<Expr>, usize),
    Unary {
        op: UnaryOp,
        expr: Box<Expr>,
        pos: usize,
    },
    Binary {
        op: BinOp,
        lhs: Box<Expr>,
        rhs: Box<Expr>,
        matching: Option<VectorMatching>,
        return_bool: bool,
        pos: usize,
    },
    Aggregate {
        op: AggOp,
        expr: Box<Expr>,
        param: Option<Box<Expr>>,
        grouping: Vec<String>,
        without: bool,
        pos: usize,
    },
    Call {
        func: String,
        args: Vec<Expr>,
        pos: usize,
    },
}
impl Expr {
    pub fn pos(&self) -> usize {
        match self {
            Self::NumberLiteral(_, p) | Self::StringLiteral(_, _, p) | Self::Paren(_, p) => *p,
            Self::VectorSelector(vs) => vs.pos,
            Self::MatrixSelector(ms) => ms.vector.pos,
            Self::Subquery(sq) => sq.expr.pos(),
            Self::Unary { pos, .. }
            | Self::Binary { pos, .. }
            | Self::Aggregate { pos, .. }
            | Self::Call { pos, .. } => *pos,
        }
    }
    pub fn value_type(&self) -> ValueType {
        match self {
            Self::NumberLiteral(..) => V::Scalar,
            Self::StringLiteral(..) => V::String,
            Self::VectorSelector(_) | Self::Aggregate { .. } => V::Vector,
            Self::MatrixSelector(_) | Self::Subquery(_) => V::Matrix,
            Self::Paren(i, _) | Self::Unary { expr: i, .. } => i.value_type(),
            Self::Binary { lhs, rhs, .. } => {
                let both_s = lhs.value_type() == V::Scalar && rhs.value_type() == V::Scalar;
                if both_s { V::Scalar } else { V::Vector }
            }
            Self::Call { func, .. } => lookup_function(func).map_or(V::Vector, |f| f.return_type),
        }
    }
}
#[derive(Clone, Copy, Debug)]
pub struct FuncSpec {
    pub name: &'static str,
    pub arg_types: &'static [ValueType],
    /// 0 = exact, >0 = last arg optional up to N times, -1 = unlimited variadic last arg.
    pub variadic: i32,
    pub return_type: ValueType,
}
const V1: &[V] = &[V::Vector];
const M1: &[V] = &[V::Matrix];
const VS: &[V] = &[V::Vector, V::Scalar];
const SS: &[V] = &[V::Scalar, V::Scalar, V::Vector];
const LJ: &[V] = &[V::Vector, V::String, V::String, V::String];
const LR: &[V] = &[V::Vector, V::String, V::String, V::String, V::String];
const fn fs(name: &'static str, args: &'static [V], variadic: i32, ret: V) -> FuncSpec {
    FuncSpec {
        name,
        arg_types: args,
        variadic,
        return_type: ret,
    }
}
pub const FUNCTIONS: &[FuncSpec] = &[
    fs("abs", V1, 0, V::Vector),
    fs("absent", V1, 0, V::Vector),
    fs("absent_over_time", M1, 0, V::Vector),
    fs("acos", V1, 0, V::Vector),
    fs("acosh", V1, 0, V::Vector),
    fs("asin", V1, 0, V::Vector),
    fs("asinh", V1, 0, V::Vector),
    fs("atan", V1, 0, V::Vector),
    fs("atanh", V1, 0, V::Vector),
    fs("avg_over_time", M1, 0, V::Vector),
    fs("ceil", V1, 0, V::Vector),
    fs("changes", M1, 0, V::Vector),
    fs("clamp", &[V::Vector, V::Scalar, V::Scalar], 0, V::Vector),
    fs("clamp_max", VS, 0, V::Vector),
    fs("clamp_min", VS, 0, V::Vector),
    fs("cos", V1, 0, V::Vector),
    fs("cosh", V1, 0, V::Vector),
    fs("count_over_time", M1, 0, V::Vector),
    fs("day_of_month", V1, 1, V::Vector),
    fs("day_of_week", V1, 1, V::Vector),
    fs("day_of_year", V1, 1, V::Vector),
    fs("days_in_month", V1, 1, V::Vector),
    fs("deg", V1, 0, V::Vector),
    fs("delta", M1, 0, V::Vector),
    fs("deriv", M1, 0, V::Vector),
    fs("exp", V1, 0, V::Vector),
    fs("first_over_time", M1, 0, V::Vector),
    fs("floor", V1, 0, V::Vector),
    fs("histogram_avg", V1, 0, V::Vector),
    fs("histogram_count", V1, 0, V::Vector),
    fs("histogram_fraction", SS, 0, V::Vector),
    fs("histogram_quantile", &[V::Scalar, V::Vector], 0, V::Vector),
    fs("histogram_stddev", V1, 0, V::Vector),
    fs("histogram_stdvar", V1, 0, V::Vector),
    fs("histogram_sum", V1, 0, V::Vector),
    fs("hour", V1, 1, V::Vector),
    fs("idelta", M1, 0, V::Vector),
    fs("increase", M1, 0, V::Vector),
    fs("irate", M1, 0, V::Vector),
    fs("label_join", LJ, -1, V::Vector),
    fs("label_replace", LR, 0, V::Vector),
    fs("last_over_time", M1, 0, V::Vector),
    fs("ln", V1, 0, V::Vector),
    fs("log10", V1, 0, V::Vector),
    fs("log2", V1, 0, V::Vector),
    fs("max_over_time", M1, 0, V::Vector),
    fs("min_over_time", M1, 0, V::Vector),
    fs("minute", V1, 1, V::Vector),
    fs("month", V1, 1, V::Vector),
    fs("pi", &[], 0, V::Scalar),
    fs("predict_linear", &[V::Matrix, V::Scalar], 0, V::Vector),
    fs("present_over_time", M1, 0, V::Vector),
    fs("quantile_over_time", &[V::Scalar, V::Matrix], 0, V::Vector),
    fs("rad", V1, 0, V::Vector),
    fs("rate", M1, 0, V::Vector),
    fs("resets", M1, 0, V::Vector),
    fs("round", VS, 1, V::Vector),
    fs("scalar", V1, 0, V::Scalar),
    fs("sgn", V1, 0, V::Vector),
    fs("sin", V1, 0, V::Vector),
    fs("sinh", V1, 0, V::Vector),
    fs("sort", V1, 0, V::Vector),
    fs("sort_desc", V1, 0, V::Vector),
    fs("sqrt", V1, 0, V::Vector),
    fs("stddev_over_time", M1, 0, V::Vector),
    fs("stdvar_over_time", M1, 0, V::Vector),
    fs("sum_over_time", M1, 0, V::Vector),
    fs("tan", V1, 0, V::Vector),
    fs("tanh", V1, 0, V::Vector),
    fs("time", &[], 0, V::Scalar),
    fs("timestamp", V1, 0, V::Vector),
    fs("vector", &[V::Scalar], 0, V::Vector),
    fs("year", V1, 1, V::Vector),
];
pub fn lookup_function(name: &str) -> Option<&'static FuncSpec> {
    let i = FUNCTIONS.binary_search_by_key(&name, |f| f.name).ok()?;
    Some(&FUNCTIONS[i])
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub struct BatchPlan {
    pub matchers: Vec<Matcher>,
    pub function: String,
    pub aggregate: String,
    pub grouping: Vec<String>,
    pub without: bool,
    pub start: i64,
    pub end: i64,
    pub step: i64,
    pub window: i64,
    pub max_samples: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub param: Option<f64>,
}
