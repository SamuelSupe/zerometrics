//! Operator-only, per-tenant histories. Expressions are reduced to a
//! bounded shape at admission. No query text is used as a metric label.
use super::*;
use crate::{
    query::{Profile, Query},
    tenant::NodeResources,
};
use axum::extract::Path;
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, VecDeque},
    sync::atomic::{AtomicBool, Ordering::Relaxed},
    time::Duration,
};
use tokio::sync::Notify;

pub(super) const CANCEL_PATH: &str = "/api/v1/admin/queries/{id}/cancel";

#[derive(Default)]
pub(super) struct Stop {
    pub flag: Arc<AtomicBool>,
    changed: Notify,
}
impl Stop {
    fn signal(&self) {
        self.flag.store(true, Relaxed);
        self.changed.notify_one();
    }
    pub async fn wait(&self) {
        if !self.flag.load(Relaxed) {
            self.changed.notified().await;
        }
    }
}

// Quoted values can carry credentials, customer names and regexes.
// Truncation is applied *after* redaction, at a UTF-8 boundary.
fn shape(expr: &str) -> String {
    let mut out = String::new();
    let mut chars = expr.chars();
    while let Some(c) = chars.next() {
        if out.len() >= 512 {
            out.push('…');
            break;
        }
        match c {
            '"' | '\'' | '`' => {
                out.push_str("\"?\"");
                while let Some(x) = chars.next() {
                    if x == c {
                        break;
                    }
                    if x == '\\' && c != '`' {
                        chars.next();
                    }
                }
            }
            '#' => {
                for ch in chars.by_ref() {
                    if ch == '\n' {
                        break;
                    }
                }
            }
            c if c.is_whitespace() || c.is_control() => {
                if !out.ends_with(' ') {
                    out.push(' ');
                }
            }
            c => out.push(c),
        }
    }
    out
}

struct Entry {
    stop: Arc<Stop>,
    profile: Arc<Profile>,
    started: Instant,
    wall_ms: i64,
    kind: &'static str,
    shape: String,
    fingerprint: String,
    version: u64,
    span: u64,
    points: u64,
    execution: Option<Instant>,
}
impl Entry {
    fn describe(
        &self,
        id: &str,
        elapsed: Duration,
        status: Option<u16>,
        outcome: &str,
        bytes: u64,
    ) -> Value {
        let queue = self
            .execution
            .map_or(elapsed, |i| i.duration_since(self.started));
        json!({
            "id":id,"range":self.kind=="range","kind":self.kind,"startedMs":self.wall_ms,
            "durationMs":elapsed.as_millis() as u64,"queueMs":queue.as_millis() as u64,
            "executionMs":elapsed.saturating_sub(queue).as_millis() as u64,
            "snapshot":self.version,"httpStatus":status,"state":outcome,
            "query":self.shape,"fingerprint":self.fingerprint,"rangeMs":self.span,"points":self.points,
            "selectors":self.profile.selectors.load(Relaxed),"selectedSeries":self.profile.selected_series.load(Relaxed),
            "selectionBytes":self.profile.selected_bytes.load(Relaxed),"cacheHit":self.profile.cache_hit.load(Relaxed),"responseBytes":bytes
        })
    }
}

#[derive(Default)]
pub(super) struct Tracker {
    revoked: bool,
    live: BTreeMap<String, Entry>,
    slow: VecDeque<Value>,
    recent: VecDeque<Value>,
    slow_count: u64,
    completed: u64,
    cancelled: u64,
    timed_out: u64,
    rejected: u64,
    disconnected: u64,
}
pub(super) struct Running {
    tracker: Arc<Mutex<Tracker>>,
    pub id: String,
    pub stop: Arc<Stop>,
    pub start: Instant,
    slow: Duration,
    cap: usize,
    pub status: Option<u16>,
    pub outcome: &'static str,
    pub bytes: u64,
}
#[derive(Clone)]
pub(super) struct Execution {
    pub profile: Arc<Profile>,
    pub signal: Arc<AtomicBool>,
    pub until: tokio::time::Instant,
    // A dropped HTTP future must not make a still-running blocking job free.
    pub permit: Arc<tokio::sync::OwnedSemaphorePermit>,
}
impl Running {
    pub fn new(
        tracker: Arc<Mutex<Tracker>>,
        node: &str,
        request: [u8; 16],
        kind: &'static str,
        limits: &NodeResources,
    ) -> Self {
        let id = format!("{node}.{:032x}", u128::from_le_bytes(request));
        let stop = Arc::new(Stop::default());
        let start = Instant::now();
        let mut active = tracker.lock();
        if active.revoked {
            stop.signal()
        }
        active.live.insert(
            id.clone(),
            Entry {
                stop: stop.clone(),
                profile: Default::default(),
                started: start,
                wall_ms: now_ms(),
                kind,
                shape: String::new(),
                fingerprint: String::new(),
                version: 0,
                span: 0,
                points: 0,
                execution: None,
            },
        );
        drop(active);
        Self {
            tracker,
            id,
            stop,
            start,
            status: None,
            outcome: "disconnected",
            bytes: 0,
            slow: Duration::from_millis(limits.slow_query_ms),
            cap: limits.query_history,
        }
    }
    pub fn prepare(&self, query: &Query) {
        let text = shape(&query.expr);
        let fingerprint = format!("{:016x}", xxhash_rust::xxh3::xxh3_64(text.as_bytes()));
        if let Some(v) = self.tracker.lock().live.get_mut(&self.id) {
            (v.span, v.points) = query.extent();
            v.profile = query.profile.clone();
            v.shape = text;
            v.fingerprint = fingerprint;
        }
    }
    pub fn profile(&self) -> Arc<Profile> {
        self.tracker
            .lock()
            .live
            .get(&self.id)
            .map(|e| e.profile.clone())
            .unwrap_or_default()
    }
    pub fn execute(&self, version: u64) {
        if let Some(v) = self.tracker.lock().live.get_mut(&self.id) {
            v.execution = Some(Instant::now());
            v.version = version;
        }
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.stop.signal();
        let mut db = self.tracker.lock();
        let Some(entry) = db.live.remove(&self.id) else {
            return;
        };
        let elapsed = entry.started.elapsed();
        let sample = entry.describe(&self.id, elapsed, self.status, self.outcome, self.bytes);
        db.completed += 1;
        match self.outcome {
            "canceled" => db.cancelled += 1,
            "timeout" => db.timed_out += 1,
            "rejected" => db.rejected += 1,
            "disconnected" => db.disconnected += 1,
            _ => {}
        }
        if elapsed >= self.slow {
            db.slow_count += 1;
            if self.cap > 0 {
                while db.slow.len() >= self.cap {
                    db.slow.pop_front();
                }
                db.slow.push_back(sample.clone());
            }
        }
        if self.cap > 0 {
            while db.recent.len() >= self.cap {
                db.recent.pop_front();
            }
            db.recent.push_back(sample);
        }
    }
}

impl Tracker {
    pub fn counts(&self) -> (usize, u64) {
        (self.live.len(), self.slow_count)
    }
    pub fn revoke(&mut self) {
        self.revoked = true;
        for entry in self.live.values() {
            entry.stop.signal();
        }
    }
    pub fn report(&self, cancel: Option<&str>, limits: &NodeResources) -> Value {
        if let Some(id) = cancel {
            let active = self.live.get(id);
            if let Some(v) = active {
                v.stop.signal();
            }
            return json!({"canceled":active.is_some()});
        }
        let live = self
            .live
            .iter()
            .take(limits.query_history)
            .map(|(id, e)| {
                e.describe(
                    id,
                    e.started.elapsed(),
                    None,
                    if e.stop.flag.load(Relaxed) {
                        "canceling"
                    } else if e.execution.is_none() {
                        "queued"
                    } else {
                        "running"
                    },
                    0,
                )
            })
            .collect::<Vec<_>>();
        json!({"active":live,"activeCount":self.live.len(),"slow":self.slow,"slowCount":self.slow_count,
               "recent":self.recent,"completedCount":self.completed,"canceledCount":self.cancelled,
               "timeoutCount":self.timed_out,"rejectedCount":self.rejected,"disconnectedCount":self.disconnected})
    }
}

fn combine(parts: Vec<(String, Option<Value>)>, limits: &NodeResources) -> Value {
    let mut data = json!({"thresholdMs":limits.slow_query_ms,"limit":limits.query_history});
    let mut missing = vec![];
    let mut nodes = vec![];
    for (node, v) in &parts {
        if v.is_some() {
            nodes.push(node);
        } else {
            missing.push(node);
        }
    }
    data["partial"] = json!(!missing.is_empty());
    data["missingGateways"] = json!(missing);
    data["gateways"] = json!(nodes);
    for k in [
        "activeCount",
        "slowCount",
        "completedCount",
        "canceledCount",
        "timeoutCount",
        "rejectedCount",
        "disconnectedCount",
    ] {
        data[k] = json!(
            parts
                .iter()
                .filter_map(|(_, v)| v.as_ref()?[k].as_u64())
                .sum::<u64>()
        );
    }
    let mut slow_rows = Vec::new();
    for k in ["active", "slow", "recent"] {
        let mut rows = parts
            .iter()
            .filter_map(|(_, p)| p.as_ref()?[k].as_array())
            .flatten()
            .cloned()
            .collect::<Vec<_>>();
        rows.sort_by_key(|v| {
            std::cmp::Reverse((
                v["startedMs"].as_i64(),
                v["id"].as_str().unwrap_or("").to_owned(),
            ))
        });
        rows.truncate(limits.query_history);
        if k == "slow" {
            slow_rows = rows.clone();
        }
        data[k] = Value::Array(rows);
    }
    let mut groups = BTreeMap::<&str, (u64, u64, u64)>::new();
    for v in &slow_rows {
        let group = groups
            .entry(v["fingerprint"].as_str().unwrap_or(""))
            .or_default();
        let ms = v["durationMs"].as_u64().unwrap_or_default();
        group.0 += 1;
        group.1 += ms;
        group.2 = group.2.max(ms);
    }
    let mut ranked=groups.into_iter().map(|(k,(count,total,max))|json!({"fingerprint":k,"count":count,"totalMs":total,"maxMs":max})).collect::<Vec<_>>();
    ranked.sort_by_key(|v| std::cmp::Reverse(v["totalMs"].as_u64()));
    data["slowGroups"] = Value::Array(ranked);
    data
}

pub(super) async fn status(State(inlet): State<Inlet>) -> Response {
    match inlet.query_reports(None).await {
        Ok(reports) => success(combine(reports, inlet.limits())),
        Err(e) => e.into_response(),
    }
}
pub(super) async fn cancel(State(inlet): State<Inlet>, Path(id): Path<String>) -> Response {
    if id.len() > 200
        || !id.rsplit_once('.').is_some_and(|(name, s)| {
            !name.is_empty() && s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit())
        })
    {
        return error(StatusCode::BAD_REQUEST, "bad_data", "invalid query ID");
    }
    match inlet.query_reports(Some(&id)).await {
        Ok(reports)
            if reports
                .iter()
                .any(|(_, v)| v.as_ref().is_some_and(|v| v["canceled"] == true)) =>
        {
            success(json!({"id":id,"canceled":true}))
        }
        Ok(reports) if reports.iter().any(|(_, v)| v.is_none()) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "query gateway unavailable",
        ),
        Ok(_) => error(
            StatusCode::NOT_FOUND,
            "not_found",
            "no active query with this ID",
        ),
        Err(e) => e.into_response(),
    }
}
