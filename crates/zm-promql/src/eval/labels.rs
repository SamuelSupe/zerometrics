//! Deduplicated `LabelTransform` operator (`label_replace` / `label_join`) over `SeriesBatch`.
//! Compiles regex & validates label names ONCE, transforms each unique series ONCE (never per step),
//! memoizes `label_replace` regex captures by distinct source label value, and moves values zero-copy.
use super::{EvalError, Evaluator, batch::EvalBatchOut};
use crate::{
    ast::Expr,
    functions::{expand_go_replacement, is_valid_utf8_label_name, raw_string_bytes},
    matcher::normalize_re2_pattern,
    value::{ExtractedLabels, KeyArena, SeriesKey, StepGrid, canonical_label, canonical_set_label},
};
use hashbrown::HashMap;
use regex::Regex;

fn unwrap_const_string(expr: &Expr) -> Option<&str> {
    let mut e = expr;
    while let Expr::Paren(inner, _) = e {
        e = inner;
    }
    match e {
        Expr::StringLiteral(s, _, _) => Some(s.as_str()),
        _ => None,
    }
}

impl<'a> Evaluator<'a> {
    pub(super) fn eval_batch_label_transform(
        &mut self,
        func: &str,
        args: &[Expr],
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        match func {
            "label_replace" if args.len() == 5 => self.eval_batch_label_replace(args, grid),
            "label_join" if args.len() >= 3 => self.eval_batch_label_join(args, grid),
            _ => Ok(None),
        }
    }

    fn eval_batch_label_replace(
        &mut self,
        args: &[Expr],
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        let Some(dst) = unwrap_const_string(&args[1]) else {
            return Ok(None);
        };
        let Some(repl) = unwrap_const_string(&args[2]) else {
            return Ok(None);
        };
        let Some(src) = unwrap_const_string(&args[3]) else {
            return Ok(None);
        };
        let Some(regex_str) = unwrap_const_string(&args[4]) else {
            return Ok(None);
        };

        let Some(EvalBatchOut::Batch(mut batch)) = self.eval_expr_batch(&args[0], grid)? else {
            return Ok(None);
        };

        // Validate regex & dst label name BEFORE empty-input early exit (matches Prometheus 3.17.0).
        let normalized = normalize_re2_pattern(regex_str);
        let re = Regex::new(&normalized).map_err(|_| {
            EvalError::Execution(format!(
                "invalid regular expression in label_replace(): {regex_str}"
            ))
        })?;
        if !is_valid_utf8_label_name(dst, raw_string_bytes(args.get(1))) {
            return Err(EvalError::Execution(format!(
                "invalid destination label name in label_replace(): {dst}"
            )));
        }
        if batch.is_empty() {
            return Ok(Some(EvalBatchOut::Batch(batch)));
        }

        let catalog = self.db.catalog_view();
        let n = batch.len();

        // Extract ONLY `src` label values for Storage keys in ONE catalog batch read,
        // so we can memoize regex evaluation per unique source value!
        let mut storage_positions = Vec::new();
        let mut storage_ids = Vec::new();
        for (si, &k) in batch.keys.iter().enumerate() {
            if let SeriesKey::Storage { id, drop_name } = k {
                // If `drop_name` is set and `src` is a dropped metadata label, its value is "".
                if !(drop_name && matches!(src, "__name__" | "__type__" | "__unit__")) {
                    storage_positions.push(si);
                    storage_ids.push(id);
                }
            }
        }
        let mut extracted = ExtractedLabels::default();
        if !storage_ids.is_empty()
            && let Some(cat) = catalog
        {
            cat.extract_labels_batch(&storage_ids, &[src], &mut extracted);
        }
        // Pre-map each distinct extracted value ID -> Option<String> replacement ONCE!
        let mut storage_val_repl: Vec<Option<String>> = Vec::new();
        if !storage_ids.is_empty() {
            let max_id = extracted.ids.iter().copied().max().unwrap_or(0) as usize;
            storage_val_repl.resize(max_id + 1, None);
            // Evaluate empty string once (id == 0).
            if let Some(caps) = re.captures("") {
                storage_val_repl[0] = Some(expand_go_replacement(repl, &caps));
            }
            for (vid, slot) in storage_val_repl
                .iter_mut()
                .enumerate()
                .take(max_id + 1)
                .skip(1)
            {
                let s = extracted.val_str(vid as u32);
                if let Some(caps) = re.captures(s) {
                    *slot = Some(expand_go_replacement(repl, &caps));
                }
            }
        }
        let empty_repl: Option<String> = re
            .captures("")
            .map(|caps| expand_go_replacement(repl, &caps));

        // Build storage_pos lookup: series_idx -> extracted_row
        let mut storage_row = vec![u32::MAX; n];
        for (row, &si) in storage_positions.iter().enumerate() {
            storage_row[si] = row as u32;
        }

        // Memoization cache for Derived keys' source values.
        let mut derived_cache: HashMap<String, Option<String>> = HashMap::new();
        let mut modified_storage_pos = Vec::new();
        let mut modified_storage_ids = Vec::new();
        let mut modified_storage_drop = Vec::new();
        let mut modified_storage_val: Vec<String> = Vec::new();

        for (si, &k) in batch.keys.iter().enumerate() {
            if let SeriesKey::Storage { id, drop_name } = k {
                let repl_opt = if storage_row[si] != u32::MAX {
                    let vid = extracted.get(storage_row[si] as usize, 0) as usize;
                    storage_val_repl.get(vid).and_then(Option::as_ref)
                } else {
                    empty_repl.as_ref()
                };
                if let Some(new_val) = repl_opt {
                    modified_storage_pos.push(si);
                    modified_storage_ids.push(id);
                    modified_storage_drop.push(drop_name);
                    modified_storage_val.push(new_val.clone());
                }
            }
        }

        // Materialize ONLY the modified storage keys in batch.
        let mut mod_arena = KeyArena::with_capacity(
            modified_storage_ids.len(),
            modified_storage_ids.len().saturating_mul(64),
        );
        if !modified_storage_ids.is_empty()
            && let Some(cat) = catalog
        {
            // Materialize keep/drop separately under at most two locks.
            let mut keep_idx = Vec::new();
            let mut keep_ids = Vec::new();
            let mut drop_idx = Vec::new();
            let mut drop_ids = Vec::new();
            for (i, (&id, &dr)) in modified_storage_ids
                .iter()
                .zip(&modified_storage_drop)
                .enumerate()
            {
                if dr {
                    drop_idx.push(i);
                    drop_ids.push(id);
                } else {
                    keep_idx.push(i);
                    keep_ids.push(id);
                }
            }
            let mut tmp_map = vec![0u32; modified_storage_ids.len()];
            if !keep_ids.is_empty() {
                let base = mod_arena.len() as u32;
                cat.materialize_keys(&keep_ids, false, &mut mod_arena);
                for (j, i) in keep_idx.into_iter().enumerate() {
                    tmp_map[i] = base + j as u32;
                }
            }
            if !drop_ids.is_empty() {
                let base = mod_arena.len() as u32;
                cat.materialize_keys(&drop_ids, true, &mut mod_arena);
                for (j, i) in drop_idx.into_iter().enumerate() {
                    tmp_map[i] = base + j as u32;
                }
            }
            let mut scratch = Vec::with_capacity(128);
            for (i, &si) in modified_storage_pos.iter().enumerate() {
                let orig = mod_arena.get(tmp_map[i]);
                scratch.clear();
                canonical_set_label(orig, dst, &modified_storage_val[i], &mut scratch);
                let new_idx = batch.arena.push(&scratch);
                batch.keys[si] = SeriesKey::Derived(new_idx);
            }
        }

        // Transform Derived keys once per series using the source-value memoization cache.
        let mut scratch = Vec::with_capacity(128);
        for si in 0..n {
            if let SeriesKey::Derived(idx) = batch.keys[si] {
                let orig = batch.arena.get(idx);
                let src_val = canonical_label(orig, src);
                let expanded = if let Some(cached) = derived_cache.get(src_val) {
                    cached.clone()
                } else {
                    let res = re
                        .captures(src_val)
                        .map(|caps| expand_go_replacement(repl, &caps));
                    derived_cache.insert(src_val.to_owned(), res.clone());
                    res
                };
                if let Some(new_val) = expanded {
                    scratch.clear();
                    canonical_set_label(orig, dst, &new_val, &mut scratch);
                    let new_idx = batch.arena.push(&scratch);
                    batch.keys[si] = SeriesKey::Derived(new_idx);
                }
            }
        }

        batch.keys_guaranteed_unique = false;
        batch.merge_same_key(catalog)?;
        Ok(Some(EvalBatchOut::Batch(batch)))
    }

    fn eval_batch_label_join(
        &mut self,
        args: &[Expr],
        grid: StepGrid,
    ) -> Result<Option<EvalBatchOut>, EvalError> {
        let Some(dst) = unwrap_const_string(&args[1]) else {
            return Ok(None);
        };
        let Some(sep) = unwrap_const_string(&args[2]) else {
            return Ok(None);
        };
        let mut src_labels = Vec::with_capacity(args.len().saturating_sub(3));
        for a in &args[3..] {
            let Some(s) = unwrap_const_string(a) else {
                return Ok(None);
            };
            src_labels.push(s);
        }

        let Some(EvalBatchOut::Batch(mut batch)) = self.eval_expr_batch(&args[0], grid)? else {
            return Ok(None);
        };

        for (i, src) in src_labels.iter().enumerate() {
            if !is_valid_utf8_label_name(src, raw_string_bytes(args.get(3 + i))) {
                return Err(EvalError::Execution(format!(
                    "invalid source label name in label_join(): {src}"
                )));
            }
        }
        if !is_valid_utf8_label_name(dst, raw_string_bytes(args.get(1))) {
            return Err(EvalError::Execution(format!(
                "invalid destination label name in label_join(): {dst}"
            )));
        }
        if batch.is_empty() {
            return Ok(Some(EvalBatchOut::Batch(batch)));
        }

        let catalog = self.db.catalog_view();
        let (resolved, key_map) = batch.resolve_all_canonical_keys(catalog);
        let mut new_arena = KeyArena::with_capacity(batch.len(), resolved.byte_len());
        let mut scratch = Vec::with_capacity(128);
        let mut joined = String::new();
        for si in 0..batch.len() {
            let orig = resolved.get(key_map[si]);
            joined.clear();
            for (i, src) in src_labels.iter().enumerate() {
                if i > 0 {
                    joined.push_str(sep);
                }
                joined.push_str(canonical_label(orig, src));
            }
            scratch.clear();
            canonical_set_label(orig, dst, &joined, &mut scratch);
            let kidx = new_arena.push(&scratch);
            batch.keys[si] = SeriesKey::Derived(kidx);
        }
        batch.arena = new_arena;
        batch.keys_guaranteed_unique = false;
        batch.merge_same_key(catalog)?;
        Ok(Some(EvalBatchOut::Batch(batch)))
    }
}
