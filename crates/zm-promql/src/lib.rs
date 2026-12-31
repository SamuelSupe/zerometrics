//! Pure-Rust Prometheus 3.17.0 compatible PromQL parser, evaluator, and Remote Read codec.
pub mod aggregators;
pub mod ast;
pub mod eval;
pub mod format;
pub mod functions;
pub mod histogram;
pub mod lexer;
pub mod matcher;
pub mod options;
pub mod parser;
pub mod remote_read;
pub mod value;

#[cfg(test)]
mod tests;

pub use ast::BatchPlan;
pub use eval::{EvalOutput, evaluate_http};
pub use format::{encode_batch_floats_json, format_expr};
pub use histogram::{CounterResetHint, FloatHistogram};
pub use matcher::{CompiledMatcher, CompiledSelector, MatchOp, Matcher};
pub use options::{EvalParams, SAMPLE_LIMIT};
pub use parser::{parse_expr, parse_metric_selector};
pub use remote_read::{RemoteReadStatus, execute_remote_read};
pub use value::{
    BatchMatrix, FPoint, HPoint, Labels, Queryable, STALE_NAN_BITS, SelectedSeries, Series,
    is_stale_nan,
};

/// Validate PromQL expression syntax and static types.
pub fn validate_expr(expr: &str) -> anyhow::Result<()> {
    parse_expr(expr)?;
    Ok(())
}
