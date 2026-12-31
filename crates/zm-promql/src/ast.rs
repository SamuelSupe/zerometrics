//! PromQL 3.17.0 AST, operator definitions, and built-in function registry.
use crate::matcher::Matcher;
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
        match self {
            Self::None => "none",
            Self::Vector => "vector",
            Self::Scalar => "scalar",
            Self::Matrix => "matrix",
            Self::String => "string",
        }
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
    TrimLower, // >/
    TrimUpper, // </
    And,
    Or,
    Unless,
}

impl BinOp {
    pub fn is_comparison(self) -> bool {
        matches!(
            self,
            Self::Eq | Self::Neq | Self::Lt | Self::Lte | Self::Gt | Self::Gte
        )
    }
    pub fn is_set(self) -> bool {
        matches!(self, Self::And | Self::Or | Self::Unless)
    }
    pub fn is_trim(self) -> bool {
        matches!(self, Self::TrimLower | Self::TrimUpper)
    }
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Add => "+",
            Self::Sub => "-",
            Self::Mul => "*",
            Self::Div => "/",
            Self::Mod => "%",
            Self::Pow => "^",
            Self::Atan2 => "atan2",
            Self::BitAnd => "bitand",
            Self::BitOr => "bitor",
            Self::BitXor => "bitxor",
            Self::Eq => "==",
            Self::Neq => "!=",
            Self::Lt => "<",
            Self::Lte => "<=",
            Self::Gt => ">",
            Self::Gte => ">=",
            Self::TrimLower => ">/",
            Self::TrimUpper => "</",
            Self::And => "and",
            Self::Or => "or",
            Self::Unless => "unless",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MatchCardinality {
    OneToOne,
    ManyToOne,
    OneToMany,
    ManyToMany,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VectorMatching {
    pub card: MatchCardinality,
    pub matching_labels: Vec<String>,
    pub on: bool,
    pub include: Vec<String>,
}

impl Default for VectorMatching {
    fn default() -> Self {
        Self {
            card: MatchCardinality::OneToOne,
            matching_labels: Vec::new(),
            on: false,
            include: Vec::new(),
        }
    }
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
        match self {
            Self::Sum => "sum",
            Self::Min => "min",
            Self::Max => "max",
            Self::Avg => "avg",
            Self::Group => "group",
            Self::Stddev => "stddev",
            Self::Stdvar => "stdvar",
            Self::Count => "count",
            Self::CountValues => "count_values",
            Self::Bottomk => "bottomk",
            Self::Topk => "topk",
            Self::Quantile => "quantile",
        }
    }
    pub fn takes_param(self) -> bool {
        matches!(
            self,
            Self::Topk | Self::Bottomk | Self::Quantile | Self::CountValues
        )
    }
    pub fn param_type(self) -> ValueType {
        match self {
            Self::CountValues => ValueType::String,
            Self::Topk | Self::Bottomk | Self::Quantile => ValueType::Scalar,
            _ => ValueType::None,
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
    pub fn eval_secs(&self, step_ms: i64, range_ms: i64) -> anyhow::Result<f64> {
        match self {
            Self::ConstSecs(v) => Ok(*v),
            Self::Step => Ok((step_ms as f64) / 1000.0),
            Self::Range => Ok((range_ms as f64) / 1000.0),
            Self::Neg(inner) => Ok(-inner.eval_secs(step_ms, range_ms)?),
            Self::MinOf(args) => {
                let mut best: Option<f64> = None;
                for a in args {
                    let v = a.eval_secs(step_ms, range_ms)?;
                    if v.is_nan() {
                        continue;
                    }
                    best = Some(match best {
                        Some(b) if b <= v => b,
                        _ => v,
                    });
                }
                Ok(best.unwrap_or(f64::NAN))
            }
            Self::MaxOf(args) => {
                let mut best: Option<f64> = None;
                for a in args {
                    let v = a.eval_secs(step_ms, range_ms)?;
                    if v.is_nan() {
                        continue;
                    }
                    best = Some(match best {
                        Some(b) if b >= v => b,
                        _ => v,
                    });
                }
                Ok(best.unwrap_or(f64::NAN))
            }
            Self::Bin { op, lhs, rhs } => {
                let l = lhs.eval_secs(step_ms, range_ms)?;
                let r = rhs.eval_secs(step_ms, range_ms)?;
                match op {
                    DurOp::Add => Ok(l + r),
                    DurOp::Sub => Ok(l - r),
                    DurOp::Mul => Ok(l * r),
                    DurOp::Div => {
                        anyhow::ensure!(r != 0.0, "division by zero");
                        Ok(l / r)
                    }
                    DurOp::Mod => {
                        anyhow::ensure!(r != 0.0, "modulo by zero");
                        Ok(l % r)
                    }
                    DurOp::Pow => Ok(l.powf(r)),
                }
            }
        }
    }
}

impl Drop for DurNode {
    fn drop(&mut self) {
        let mut stack: Vec<DurNode> = Vec::new();
        let push_children = |node: &mut DurNode, stack: &mut Vec<DurNode>| match node {
            DurNode::Neg(inner) => {
                stack.push(std::mem::replace(inner.as_mut(), DurNode::Step));
            }
            DurNode::MinOf(args) | DurNode::MaxOf(args) => {
                stack.append(args);
            }
            DurNode::Bin { lhs, rhs, .. } => {
                stack.push(std::mem::replace(lhs.as_mut(), DurNode::Step));
                stack.push(std::mem::replace(rhs.as_mut(), DurNode::Step));
            }
            DurNode::ConstSecs(_) | DurNode::Step | DurNode::Range => {}
        };
        push_children(self, &mut stack);
        while let Some(mut node) = stack.pop() {
            push_children(&mut node, &mut stack);
        }
    }
}

impl DurationExpr {
    pub fn eval_ms(&self, step_ms: i64, range_ms: i64) -> anyhow::Result<i64> {
        match self {
            Self::ConstMs(ms) => Ok(*ms),
            Self::Dynamic(node) => {
                let secs = node.eval_secs(step_ms, range_ms)?;
                anyhow::ensure!(secs.is_finite(), "duration is NaN or infinite");
                anyhow::ensure!(
                    (-MAX_DURATION_SECS..=MAX_DURATION_SECS).contains(&secs),
                    "duration out of range"
                );
                Ok((secs * 1000.0) as i64)
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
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
    pub step_ms: i64, // 0 means default (60s)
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
            Self::NumberLiteral(_, _) => ValueType::Scalar,
            Self::StringLiteral(_, _, _) => ValueType::String,
            Self::VectorSelector(_) => ValueType::Vector,
            Self::MatrixSelector(_) | Self::Subquery(_) => ValueType::Matrix,
            Self::Paren(inner, _) | Self::Unary { expr: inner, .. } => inner.value_type(),
            Self::Binary { lhs, rhs, .. } => {
                if lhs.value_type() == ValueType::Scalar && rhs.value_type() == ValueType::Scalar {
                    ValueType::Scalar
                } else {
                    ValueType::Vector
                }
            }
            Self::Aggregate { .. } => ValueType::Vector,
            Self::Call { func, .. } => lookup_function(func)
                .map(|f| f.return_type)
                .unwrap_or(ValueType::Vector),
        }
    }
}

impl Drop for Expr {
    fn drop(&mut self) {
        let mut stack: Vec<Expr> = Vec::new();
        let push_children = |node: &mut Expr, stack: &mut Vec<Expr>| match node {
            Expr::Paren(inner, _) | Expr::Unary { expr: inner, .. } => {
                stack.push(std::mem::replace(
                    inner.as_mut(),
                    Expr::NumberLiteral(0.0, 0),
                ));
            }
            Expr::Subquery(sq) => {
                stack.push(std::mem::replace(
                    sq.expr.as_mut(),
                    Expr::NumberLiteral(0.0, 0),
                ));
            }
            Expr::Binary { lhs, rhs, .. } => {
                stack.push(std::mem::replace(lhs.as_mut(), Expr::NumberLiteral(0.0, 0)));
                stack.push(std::mem::replace(rhs.as_mut(), Expr::NumberLiteral(0.0, 0)));
            }
            Expr::Aggregate { expr, param, .. } => {
                stack.push(std::mem::replace(
                    expr.as_mut(),
                    Expr::NumberLiteral(0.0, 0),
                ));
                if let Some(p) = param {
                    stack.push(std::mem::replace(p.as_mut(), Expr::NumberLiteral(0.0, 0)));
                }
            }
            Expr::Call { args, .. } => {
                stack.append(args);
            }
            Expr::NumberLiteral(_, _)
            | Expr::StringLiteral(_, _, _)
            | Expr::VectorSelector(_)
            | Expr::MatrixSelector(_) => {}
        };
        push_children(self, &mut stack);
        while let Some(mut node) = stack.pop() {
            push_children(&mut node, &mut stack);
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct FuncSpec {
    pub name: &'static str,
    pub arg_types: &'static [ValueType],
    /// 0 = exact, >0 = last arg optional up to N times (or 1 = optional), -1 = unlimited variadic last arg
    pub variadic: i32,
    pub return_type: ValueType,
}

use ValueType as V;

pub const FUNCTIONS: &[FuncSpec] = &[
    FuncSpec {
        name: "abs",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "absent",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "absent_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "acos",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "acosh",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "asin",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "asinh",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "atan",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "atanh",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "avg_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "ceil",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "changes",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "clamp",
        arg_types: &[V::Vector, V::Scalar, V::Scalar],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "clamp_max",
        arg_types: &[V::Vector, V::Scalar],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "clamp_min",
        arg_types: &[V::Vector, V::Scalar],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "cos",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "cosh",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "count_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "day_of_month",
        arg_types: &[V::Vector],
        variadic: 1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "day_of_week",
        arg_types: &[V::Vector],
        variadic: 1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "day_of_year",
        arg_types: &[V::Vector],
        variadic: 1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "days_in_month",
        arg_types: &[V::Vector],
        variadic: 1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "deg",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "delta",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "deriv",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "exp",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "first_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "floor",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "histogram_avg",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "histogram_count",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "histogram_fraction",
        arg_types: &[V::Scalar, V::Scalar, V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "histogram_quantile",
        arg_types: &[V::Scalar, V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "histogram_stddev",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "histogram_stdvar",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "histogram_sum",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "hour",
        arg_types: &[V::Vector],
        variadic: 1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "idelta",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "increase",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "irate",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "label_join",
        arg_types: &[V::Vector, V::String, V::String, V::String],
        variadic: -1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "label_replace",
        arg_types: &[V::Vector, V::String, V::String, V::String, V::String],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "last_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "ln",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "log10",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "log2",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "max_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "min_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "minute",
        arg_types: &[V::Vector],
        variadic: 1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "month",
        arg_types: &[V::Vector],
        variadic: 1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "pi",
        arg_types: &[],
        variadic: 0,
        return_type: V::Scalar,
    },
    FuncSpec {
        name: "predict_linear",
        arg_types: &[V::Matrix, V::Scalar],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "present_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "quantile_over_time",
        arg_types: &[V::Scalar, V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "rad",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "rate",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "resets",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "round",
        arg_types: &[V::Vector, V::Scalar],
        variadic: 1,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "scalar",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Scalar,
    },
    FuncSpec {
        name: "sgn",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "sin",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "sinh",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "sort",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "sort_desc",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "sqrt",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "stddev_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "stdvar_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "sum_over_time",
        arg_types: &[V::Matrix],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "tan",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "tanh",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "time",
        arg_types: &[],
        variadic: 0,
        return_type: V::Scalar,
    },
    FuncSpec {
        name: "timestamp",
        arg_types: &[V::Vector],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "vector",
        arg_types: &[V::Scalar],
        variadic: 0,
        return_type: V::Vector,
    },
    FuncSpec {
        name: "year",
        arg_types: &[V::Vector],
        variadic: 1,
        return_type: V::Vector,
    },
];

pub fn lookup_function(name: &str) -> Option<&'static FuncSpec> {
    FUNCTIONS
        .binary_search_by_key(&name, |f| f.name)
        .ok()
        .map(|i| &FUNCTIONS[i])
}

/// Fast-path batch plan extracted directly from the parsed AST.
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
