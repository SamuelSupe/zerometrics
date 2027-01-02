use super::*;
use crate::query::{Profile, Query};
use std::collections::VecDeque;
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
fn shape(expr: &str) -> String {
    let (mut o, mut cs) = (String::new(), expr.chars());
    while let Some(c) = cs.next() {
        if o.len() >= 512 {
            o.push('…');
            break;
        }
        match c {
            '"' | '\'' | '`' => {
                o.push_str("\"?\"");
                while let Some(x) = cs.next() {
                    if x == c {
                        break;
                    }
                    if x == '\\' && c != '`' {
                        cs.next();
                    }
                }
            }
            '#' => _ = cs.by_ref().find(|&x| x == '\n'),
            c if c.is_whitespace() || c.is_control() => {
                o.push_str(if o.ends_with(' ') { "" } else { " " })
            }
            c => o.push(c),
        }
    }
    o
}

#[derive(Default)]
struct Meta(Arc<Profile>, String, String, u64, u64, u64, Option<Instant>);
struct Entry(Arc<Stop>, Instant, i64, &'static str, Meta);
impl Entry {
    fn describe(&self, id: &str, d: Duration, st: Option<u16>, out: &str, bytes: u64) -> Value {
        let (m, q) = (&self.4, self.4.6.map_or(d, |i| i - self.1));
        json!({"id": id, "range": self.3 == "range", "kind": self.3, "startedMs": self.2, "durationMs": d.as_millis() as u64, "queueMs": q.as_millis() as u64, "executionMs": d.saturating_sub(q).as_millis() as u64, "snapshot": m.3, "httpStatus": st, "state": out, "query": m.1, "fingerprint": m.2, "rangeMs": m.4, "points": m.5, "selectors": m.0.selectors.load(Relaxed), "selectedSeries": m.0.selected_series.load(Relaxed), "selectionBytes": m.0.selected_bytes.load(Relaxed), "cacheHit": m.0.cache_hit.load(Relaxed), "responseBytes": bytes})
    }
}

#[derive(Default)]
pub(super) struct Tracker {
    revoked: bool,
    live: BTreeMap<String, Entry>,
    slow: VecDeque<Value>,
    recent: VecDeque<Value>,
    counts: [u64; 6],
}
pub(super) struct Running {
    tracker: TrackerRef,
    slow_ms: u64,
    cap: usize,
    pub id: String,
    pub stop: Arc<Stop>,
    pub start: Instant,
    pub status: Option<u16>,
    pub outcome: &'static str,
    pub bytes: u64,
}
#[derive(Clone)]
pub(super) struct Execution(
    pub Arc<Profile>,
    pub Arc<AtomicBool>,
    pub TInstant,
    pub Arc<OwnedSemaphorePermit>,
);

fn push_cap(q: &mut VecDeque<Value>, cap: usize, v: Value) {
    if cap > 0 {
        while q.len() >= cap {
            q.pop_front();
        }
        q.push_back(v);
    }
}
fn row_key(v: &Value) -> (Option<i64>, &str) {
    (v["startedMs"].as_i64(), v["id"].as_str().unwrap_or(""))
}
impl Running {
    pub fn new(tr: TrackerRef, n: &str, req: [u8; 16], k: &'static str, l: &NodeResources) -> Self {
        let id = format!("{n}.{:032x}", u128::from_le_bytes(req));
        let (stop, start) = (Arc::new(Stop::default()), Instant::now());
        {
            let mut g = tr.lock();
            if g.revoked {
                stop.signal();
            }
            let e = Entry(stop.clone(), start, now_ms(), k, Meta::default());
            g.live.insert(id.clone(), e);
        }
        Self {
            tracker: tr,
            slow_ms: l.slow_query_ms,
            cap: l.query_history,
            id,
            stop,
            start,
            status: None,
            outcome: "disconnected",
            bytes: 0,
        }
    }
    pub fn prepare(&self, q: &Query) {
        let text = shape(&q.expr);
        let fp = format!("{:016x}", xxhash_rust::xxh3::xxh3_64(text.as_bytes()));
        if let Some(v) = self.tracker.lock().live.get_mut(&self.id) {
            let (span, pts) = q.extent();
            (v.4.0, v.4.1, v.4.2, v.4.4, v.4.5) = (q.profile.clone(), text, fp, span, pts);
        }
    }
    pub fn profile(&self) -> Arc<Profile> {
        let g = self.tracker.lock();
        g.live
            .get(&self.id)
            .map(|e| e.4.0.clone())
            .unwrap_or_default()
    }
    pub fn execute(&self, ver: u64) {
        if let Some(v) = self.tracker.lock().live.get_mut(&self.id) {
            (v.4.6, v.4.3) = (Some(Instant::now()), ver);
        }
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        self.stop.signal();
        let mut db = self.tracker.lock();
        let Some(e) = db.live.remove(&self.id) else {
            return;
        };
        let d = e.1.elapsed();
        let s = e.describe(&self.id, d, self.status, self.outcome, self.bytes);
        db.counts[1] += 1;
        let tags = ["canceled", "timeout", "rejected", "disconnected"];
        if let Some(i) = tags.iter().position(|&x| x == self.outcome) {
            db.counts[i + 2] += 1;
        }
        if d >= Duration::from_millis(self.slow_ms) {
            db.counts[0] += 1;
            push_cap(&mut db.slow, self.cap, s.clone());
        }
        push_cap(&mut db.recent, self.cap, s);
    }
}
impl Tracker {
    pub fn counts(&self) -> (usize, u64) {
        (self.live.len(), self.counts[0])
    }
    pub fn revoke(&mut self) {
        self.revoked = true;
        self.live.values().for_each(|e| e.0.signal());
    }
    pub fn report(&self, cancel: Option<&str>, lim: &NodeResources) -> Value {
        if let Some(id) = cancel {
            let v = self.live.get(id);
            if let Some(e) = v {
                e.0.signal();
            }
            return json!({"canceled": v.is_some()});
        }
        let mk = |(id, e): (&String, &Entry)| {
            let st = match (e.0.flag.load(Relaxed), e.4.6.is_some()) {
                (true, _) => "canceling",
                (_, true) => "running",
                _ => "queued",
            };
            e.describe(id, e.1.elapsed(), None, st, 0)
        };
        let live: Vec<_> = self.live.iter().take(lim.query_history).map(mk).collect();
        let c = self.counts;
        json!({"active": live, "activeCount": self.live.len(), "slow": self.slow, "slowCount": c[0], "recent": self.recent, "completedCount": c[1], "canceledCount": c[2], "timeoutCount": c[3], "rejectedCount": c[4], "disconnectedCount": c[5]})
    }
}
fn combine(parts: Vec<(String, Option<Value>)>, lim: &NodeResources) -> Value {
    let mut data = json!({"thresholdMs": lim.slow_query_ms, "limit": lim.query_history});
    let (mut nodes, mut miss) = (Vec::new(), Vec::new());
    for (n, v) in &parts {
        (if v.is_some() { &mut nodes } else { &mut miss }).push(n);
    }
    (data["partial"], data["missingGateways"], data["gateways"]) =
        (json!(!miss.is_empty()), json!(miss), json!(nodes));
    let ck = "activeCount,slowCount,completedCount,canceledCount,timeoutCount,rejectedCount,disconnectedCount";
    for k in ck.split(',') {
        let get = |(_, v): &(_, Option<Value>)| v.as_ref()?[k].as_u64();
        data[k] = json!(parts.iter().filter_map(get).sum::<u64>());
    }
    let mut slow = Vec::new();
    for k in ["active", "slow", "recent"] {
        let it = parts.iter().filter_map(|(_, p)| p.as_ref()?[k].as_array());
        let mut rows: Vec<_> = it.flatten().cloned().collect();
        rows.sort_by(|a, b| row_key(b).cmp(&row_key(a)));
        rows.truncate(lim.query_history);
        if k == "slow" {
            slow = rows.clone();
        }
        data[k] = Value::Array(rows);
    }
    let mut gs = BTreeMap::<&str, (u64, u64, u64)>::new();
    for v in &slow {
        let ms = v["durationMs"].as_u64().unwrap_or(0);
        let fp = v["fingerprint"].as_str().unwrap_or("");
        let g = gs.entry(fp).or_default();
        *g = (g.0 + 1, g.1 + ms, g.2.max(ms));
    }
    let row = |(k, (c, t, m))| json!({"fingerprint": k, "count": c, "totalMs": t, "maxMs": m});
    let mut rk: Vec<_> = gs.into_iter().map(row).collect();
    rk.sort_by_key(|v| std::cmp::Reverse(v["totalMs"].as_u64()));
    data["slowGroups"] = Value::Array(rk);
    data
}
pub(super) async fn status(S(i): S<Inlet>) -> Response {
    let lim = i.limits();
    match i.query_reports(None).await {
        Ok(r) => success(combine(r, &lim)),
        Err(e) => e.into_response(),
    }
}
pub(super) async fn cancel(S(i): S<Inlet>, Path(id): Path<String>) -> Response {
    let ok = |(n, s): (&str, &str)| {
        !n.is_empty() && s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit())
    };
    if id.len() > 200 || !id.rsplit_once('.').is_some_and(ok) {
        return bad("invalid query ID");
    }
    let hit = |v: &Option<Value>| v.as_ref().is_some_and(|v| v["canceled"] == true);
    match i.query_reports(Some(&id)).await {
        Ok(r) if r.iter().any(|(_, v)| hit(v)) => success(json!({"id": id, "canceled": true})),
        Ok(r) if r.iter().any(|(_, v)| v.is_none()) => {
            unavail("unavailable", "query gateway unavailable")
        }
        Ok(_) => error(SC::NOT_FOUND, "not_found", "no active query with this ID"),
        Err(e) => e.into_response(),
    }
}
