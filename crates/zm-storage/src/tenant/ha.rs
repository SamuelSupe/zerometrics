//! Shared logical projection for cluster routing, selection and sealing.
//! Both collector streams remain individually replayable on disk.
use super::Ha;
use crate::model::{self, Point};
use std::{borrow::Cow, collections::BTreeMap};

impl Ha {
    pub fn source<'a>(&self, key: &'a [u8]) -> Option<&'a str> {
        let source = model::label(key, &self.replica_label);
        (!source.is_empty() && !model::label(key, &self.cluster_label).is_empty()).then_some(source)
    }
    pub fn logical<'a>(&self, key: &'a [u8]) -> Cow<'a, [u8]> {
        if self.source(key).is_none() {
            return Cow::Borrowed(key);
        }
        let mut projected = Vec::with_capacity(key.len());
        let mut at = 0;
        for (name, value) in model::label_bytes(key) {
            let end = at + 4 + name.len() + value.len();
            if name != self.replica_label.as_bytes() {
                projected.extend_from_slice(&key[at..end]);
            }
            at = end;
        }
        Cow::Owned(projected)
    }
    pub fn start(&self, ts: i64) -> i64 {
        let width = self.failover_timeout.as_millis() as i64;
        ts.saturating_sub(ts.rem_euclid(width))
    }
    /// Elect the first observation in each UTC bucket, breaking exact
    /// ties by replica name. Retain every sample from the selected stream,
    /// even if a scrape interval is shorter than the configured window.
    /// Selection never depends on arrival order or samples after query end.
    pub fn resolve(&self, mut streams: Vec<(String, Vec<Point>)>) -> Vec<Point> {
        if streams.len() == 1 {
            return streams.pop().unwrap().1;
        }
        streams.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        let mut owners = BTreeMap::new();
        for (i, (source, rows)) in streams.iter().enumerate() {
            if source.is_empty() {
                continue;
            }
            for row in rows {
                let candidate = (row.ts, i);
                let best = owners.entry(self.start(row.ts)).or_insert(candidate);
                *best = (*best).min(candidate);
            }
        }
        let mut selected = Vec::new();
        for (i, (source, rows)) in streams.into_iter().enumerate() {
            selected.extend(
                rows.into_iter()
                    .filter(|p| source.is_empty() || owners[&self.start(p.ts)].1 == i),
            );
        }
        selected.sort_unstable_by_key(|p| p.ts);
        selected
    }
}
