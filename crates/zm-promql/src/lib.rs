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
pub mod rbac;
pub mod remote_read;
pub mod value;

#[cfg(test)]
mod tests;

pub use ast::BatchPlan;
pub use eval::{EvalOutput, evaluate_http, matrix_window_bounds, pack_step_rows_auto};
pub use format::{compare_canonical_keys, encode_batch_floats_json, format_expr};
pub use histogram::{CounterResetHint, FloatHistogram};
pub use matcher::{CompiledMatcher, CompiledSelector, MatchOp, Matcher};
pub use options::{EvalParams, SAMPLE_LIMIT};
pub use parser::{parse_expr, parse_metric_selector};
pub use rbac::{
    RbacMatcher, enforce_match_params_rbac, enforce_promql_rbac, enforce_selector_matchers,
};
pub use remote_read::{RemoteReadStatus, execute_remote_read, execute_remote_read_scoped};
pub use value::{
    BatchMatrix, BatchValues, CatalogView, ExtractedLabels, FPoint, HPoint, HistOverlay, KeyArena,
    Labels, MorselEval, MorselSource, MorselStats, Queryable, STALE_NAN_BITS, SelectedSeries,
    Series, SeriesKey, StepGrid, WindowMorselReq, WindowOp, canonical_drop_name,
    canonical_format_prom, canonical_from_labels, canonical_has_metadata_labels, canonical_iter,
    canonical_label, canonical_project, canonical_set_label, decode_canonical_entry, is_stale_nan,
    push_canonical_entry,
};

/// Validate PromQL expression syntax and static types.
pub fn validate_expr(expr: &str) -> anyhow::Result<()> {
    parse_expr(expr)?;
    Ok(())
}
