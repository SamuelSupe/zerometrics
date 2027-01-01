//! Tenant quota & HA election ledger. Only committed timestamps advance the accounting clock.
use super::Quotas;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

type Request = [u8; 16];
const MAX_GRANT_MS: i64 = 125_000;
fn add(x: &mut u64, d: u64) {
    *x = x.saturating_add(d);
}
fn valid(closed: &BTreeMap<Request, i64>, id: &Request, exp: i64, at: i64) -> bool {
    exp > at && exp <= at.saturating_add(MAX_GRANT_MS) && !closed.contains_key(id)
}

macro_rules! plain {
    {
        structs { $($(#[$m:meta])* $vis:vis struct $n:ident { $($(#[$fm:meta])* $fvis:vis $f:ident : $t:ty),+ $(,)? })+ }
        enums { $($(#[$em:meta])* pub enum $en:ident { $($ev:tt)+ })+ }
    } => {
        $($(#[$m])* $vis struct $n { $($(#[$fm])* $fvis $f: $t,)+ })+
        $($(#[$em])* pub enum $en { $($ev)+ })+
    };
}
plain! {
    structs {
        #[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
        pub struct Usage { pub requests: u64, pub bytes: u64, pub decoded: u64, pub samples: u64 }
        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        struct Reading { until: i64, total: Usage, leases: BTreeMap<Request, Usage> }
        #[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
        pub struct Write { pub expires: i64, samples: u64, decoded: u64, queued: u64 }
        #[derive(Clone, Debug, Default, Serialize, Deserialize)] #[serde(rename_all = "camelCase")]
        pub struct Report {
            second: i64, samples: u64, decoded_bytes: u64, cold_bytes: u64, reserved_bytes: u64,
            concurrent_queries: u64, queued_queries: u64, charged_samples_total: u64, charged_decoded_bytes_total: u64,
            charged_cold_bytes_total: u64, charged_requests_total: u64, rejected: BTreeMap<String, u64>,
            ha_dropped_samples_total: u64, ha_failovers_total: u64, ha_active_clusters: usize,
        }
        #[derive(Clone, Debug, Serialize, Deserialize)]
        pub struct Candidate { pub group: [u8; 32], pub replica: [u8; 32], pub samples: u64 }
        #[derive(Clone, Debug, Serialize, Deserialize)]
        struct Collector { replica: [u8; 32], until: i64 }
        #[derive(Clone, Debug, Default, Serialize, Deserialize)]
        pub struct Ledger {
            counts: Report, collectors: BTreeMap<[u8; 32], Collector>, pub writes: BTreeMap<Request, Write>,
            #[serde(skip)] write_expiry: BTreeSet<(i64, Request)>, #[serde(skip)] queued: u128,
            queries: BTreeMap<Request, Reading>, waiting: BTreeMap<Request, i64>, closed: BTreeMap<Request, i64>,
        }
    }
    enums {
        #[derive(Clone, Copy, Debug, Serialize, Deserialize)]
        pub enum Charge {
            Write { id: Request, expires: i64, samples: u64, decoded: u64, queued: u64 },
            Queue { id: Request, expires: i64 }, Query { id: Request, expires: i64 },
            Read { id: Request, lease: Request, used: Usage }, Release { id: Request },
        }
    }
}

impl Usage {
    fn delta(self, o: Self) -> Option<Self> {
        Some(Self {
            requests: self.requests.checked_sub(o.requests)?,
            bytes: self.bytes.checked_sub(o.bytes)?,
            decoded: self.decoded.checked_sub(o.decoded)?,
            samples: self.samples.checked_sub(o.samples)?,
        })
    }
    fn sat_add(self, d: Self) -> Self {
        Self {
            requests: self.requests.saturating_add(d.requests),
            bytes: self.bytes.saturating_add(d.bytes),
            decoded: self.decoded.saturating_add(d.decoded),
            samples: self.samples.saturating_add(d.samples),
        }
    }
}
impl Quotas {
    pub fn meter_reads(&self) -> bool {
        self.meter_io() || self.query_max_samples.is_some()
    }
    pub fn meter_io(&self) -> bool {
        let a = self.cold_read_bytes.or(self.cold_read_requests);
        a.or(self.cold_read_mib_per_second)
            .or(self.query_memory_mib)
            .is_some()
    }
}
impl Report {
    fn reject(&mut self, r: &str) -> bool {
        add(self.rejected.entry(r.into()).or_default(), 1);
        false
    }
    fn tick(&mut self, sec: i64) -> bool {
        if sec <= self.second {
            return false;
        }
        (self.samples, self.decoded_bytes) = (0, 0);
        (self.cold_bytes, self.second) = (0, sec);
        true
    }
    fn check(&mut self, lim: Option<u64>, val: u64, r: &str) -> bool {
        lim.is_none_or(|n| val <= n) || self.reject(r)
    }
}

impl Ledger {
    pub fn reset_collectors(&mut self) {
        self.collectors.clear();
    }
    pub fn elect(
        &mut self,
        policy: &super::Ha,
        now: i64,
        groups: &[Candidate],
    ) -> Option<Vec<bool>> {
        let inc: BTreeSet<_> = groups.iter().map(|v| v.group).collect();
        if inc.len() > policy.max_clusters {
            return None;
        }
        if self.collectors.len() + inc.len() > policy.max_clusters {
            self.collectors
                .retain(|id, c| c.until > now || inc.contains(id));
            let extra = inc
                .iter()
                .filter(|id| !self.collectors.contains_key(*id))
                .count();
            if self.collectors.len() + extra > policy.max_clusters {
                self.counts.reject("ha_max_clusters");
                return None;
            }
        }
        let until = now.saturating_add(policy.failover_timeout.as_millis() as i64);
        Some(
            groups
                .iter()
                .map(|c| {
                    let cur = self.collectors.entry(c.group).or_insert(Collector {
                        replica: c.replica,
                        until,
                    });
                    if cur.until <= now && cur.replica != c.replica {
                        cur.replica = c.replica;
                        add(&mut self.counts.ha_failovers_total, 1);
                    }
                    let keep = cur.replica == c.replica;
                    if keep {
                        cur.until = cur.until.max(until);
                    } else {
                        add(&mut self.counts.ha_dropped_samples_total, c.samples);
                    }
                    keep
                })
                .collect(),
        )
    }
    pub fn advance_epoch(&mut self) {
        self.closed.append(&mut self.waiting);
        for (id, r) in std::mem::take(&mut self.queries) {
            self.closed.insert(id, r.until);
        }
        self.write_expiry.clear();
        self.queued = 0;
        for (id, w) in std::mem::take(&mut self.writes) {
            self.closed.insert(id, w.expires);
        }
    }
    pub fn report(&self, at: i64) -> Report {
        let mut c = self.counts.clone();
        c.ha_active_clusters = self.collectors.values().filter(|v| v.until > at).count();
        c.tick(at.div_euclid(1000));
        c.queued_queries = self.waiting.values().filter(|&&u| u > at).count() as u64;
        c.concurrent_queries = self.queries.values().filter(|r| r.until > at).count() as u64;
        let active = self.writes.values().filter(|r| r.expires > at);
        c.reserved_bytes = active.fold(0, |s, r| s.saturating_add(r.queued));
        c
    }
    pub fn charge(&mut self, q: &Quotas, at: i64, op: Charge) -> bool {
        self.charge_tracking(q, at, op, |_, _| {})
    }
    pub fn charge_tracking(
        &mut self,
        q: &Quotas,
        at: i64,
        op: Charge,
        mut changed: impl FnMut(i64, Request),
    ) -> bool {
        if self.counts.tick(at.div_euclid(1000)) {
            self.closed.retain(|_, e| *e > at);
        }
        self.waiting.retain(|_, u| *u > at);
        self.queries.retain(|_, r| r.until > at);
        if self.write_expiry.is_empty() && !self.writes.is_empty() {
            for (&id, w) in &self.writes {
                self.write_expiry.insert((w.expires, id));
                self.queued += u128::from(w.queued);
            }
        }
        while let Some(&(exp, id)) = self.write_expiry.first().filter(|&&(e, _)| e <= at) {
            self.write_expiry.pop_first();
            if let Some(w) = self.writes.remove(&id) {
                changed(exp, id);
                self.queued -= u128::from(w.queued);
            }
        }
        use Charge as C;
        if let C::Write { id, expires, .. } | C::Queue { id, expires } | C::Query { id, expires } =
            op
            && !valid(&self.closed, &id, expires, at)
        {
            return false;
        }
        let c = &mut self.counts;
        match op {
            C::Write {
                id,
                expires,
                samples,
                decoded,
                queued,
            } => {
                let queued = if q.queued_bytes.is_some() { queued } else { 0 };
                let w = Write {
                    expires,
                    samples,
                    decoded,
                    queued,
                };
                if let Some(old) = self.writes.get(&id) {
                    return old == &w;
                }
                let (cnt, sz) = (
                    c.samples.saturating_add(samples),
                    c.decoded_bytes.saturating_add(decoded),
                );
                let pend = self.queued + u128::from(queued);
                let ok = c.check(q.samples_per_second, cnt, "samples_per_second")
                    && c.check(q.decoded_bytes_per_second, sz, "decoded_bytes_per_second")
                    && (q.queued_bytes.is_none_or(|n| pend <= u128::from(n))
                        || c.reject("queued_bytes"));
                if !ok {
                    return false;
                }
                (c.samples, c.decoded_bytes, self.queued) = (cnt, sz, pend);
                add(&mut c.charged_samples_total, samples);
                add(&mut c.charged_decoded_bytes_total, decoded);
                self.write_expiry.insert((expires, id));
                self.writes.insert(id, w);
                changed(expires, id);
            }
            C::Queue { id, expires } => {
                if let Some(old) = self.queries.get(&id) {
                    return old.until == expires;
                }
                if let Some(&old) = self.waiting.get(&id) {
                    return old == expires;
                }
                let Some((a, b)) = q.queued_queries.zip(q.concurrent_queries) else {
                    return false;
                };
                if (self.waiting.len() + self.queries.len()) as u64 >= a.saturating_add(b) {
                    return c.reject("queued_queries");
                }
                self.waiting.insert(id, expires);
            }
            C::Query { id, expires } => {
                if let Some(old) = self.queries.get(&id) {
                    return old.until == expires;
                }
                let must_q = q.queued_queries.is_some() && q.concurrent_queries.is_some();
                if must_q && self.waiting.get(&id) != Some(&expires) {
                    return false;
                }
                let next_q = self.queries.len() as u64 + 1;
                if !c.check(q.concurrent_queries, next_q, "concurrent_queries") {
                    return false;
                }
                self.waiting.remove(&id);
                self.queries.insert(
                    id,
                    Reading {
                        until: expires,
                        ..Default::default()
                    },
                );
            }
            C::Release { id } => {
                let exp = if let Some(r) = self.queries.remove(&id) {
                    r.until
                } else if let Some(u) = self.waiting.remove(&id) {
                    u
                } else if let Some(w) = self.writes.remove(&id) {
                    self.write_expiry.remove(&(w.expires, id));
                    changed(w.expires, id);
                    self.queued -= u128::from(w.queued);
                    w.expires
                } else {
                    at.saturating_add(MAX_GRANT_MS)
                };
                self.closed.entry(id).or_insert(exp);
            }
            C::Read { id, lease, used } => {
                let Some(r) = self.queries.get_mut(&id) else {
                    return false;
                };
                let Some(d) = used.delta(r.leases.get(&lease).copied().unwrap_or_default()) else {
                    return false;
                };
                let (tot, cost) = (r.total.sat_add(d), c.cold_bytes.saturating_add(d.bytes));
                let mib = |x: Option<u64>| x.map(|n| n.saturating_mul(1 << 20));
                let mib_s = mib(q.cold_read_mib_per_second);
                let ok = c.check(mib_s, cost, "cold_read_mib_per_second")
                    && c.check(q.cold_read_bytes, tot.bytes, "cold_read_bytes")
                    && c.check(q.cold_read_requests, tot.requests, "cold_read_requests")
                    && c.check(q.query_max_samples, tot.samples, "query_max_samples")
                    && c.check(mib(q.query_memory_mib), tot.decoded, "query_memory_mib");
                if !ok {
                    return false;
                }
                c.cold_bytes = cost;
                add(&mut c.charged_cold_bytes_total, d.bytes);
                add(&mut c.charged_requests_total, d.requests);
                r.total = tot;
                r.leases.insert(lease, used);
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn revocation_releases_capacity_without_refunding_consumption() {
        let q = Quotas {
            concurrent_queries: Some(1),
            queued_bytes: Some(25),
            samples_per_second: Some(1),
            ..Default::default()
        };
        let mut l = Ledger::default();
        let query = |id| Charge::Query {
            id: [id; 16],
            expires: 5000,
        };
        let write = |id| Charge::Write {
            id: [id; 16],
            expires: 5000,
            samples: 1,
            decoded: 3,
            queued: 25,
        };
        assert!(l.charge(&q, 1100, query(1)));
        assert!(l.charge(&q, 1100, write(2)));
        l.advance_epoch();
        let status = l.report(1150);
        assert_eq!((status.concurrent_queries, status.reserved_bytes), (0, 0));
        assert_eq!(status.charged_samples_total, 1);
        assert!(!l.charge(&q, 1200, query(1)));
        assert!(!l.charge(&q, 1200, write(3)));
        assert!(l.charge(&q, 2100, write(3)));
        assert!(l.charge(&q, 2100, Charge::Release { id: [4; 16] }));
        assert!(!l.charge(&q, 2200, query(4)));
        assert!(l.charge(&q, 2200, query(5)));
    }

    #[test]
    fn recovered_write_grants_expire_in_deadline_order_and_release_capacity_once() {
        let q = Quotas {
            queued_bytes: Some(30),
            ..Default::default()
        };
        let write = |id, expires, queued| Charge::Write {
            id: [id; 16],
            expires,
            samples: 1,
            decoded: queued,
            queued,
        };
        let mut l = Ledger::default();
        assert!(l.charge(&q, 1000, write(1, 4500, 10)));
        assert!(l.charge(&q, 1100, write(2, 1500, 20)));
        let mut l: Ledger = bincode::deserialize(&bincode::serialize(&l).unwrap()).unwrap();
        assert!(!l.charge(&q, 1499, write(3, 5000, 20)));
        assert!(l.charge(&q, 1500, write(3, 5000, 20)));
        assert!(l.charge(&q, 1501, Charge::Release { id: [1; 16] }));
        assert!(!l.charge(&q, 1600, write(1, 4500, 10)));
        assert!(l.charge(&q, 1601, write(4, 5000, 10)));
        assert!(!l.charge(&q, 4500, write(5, 5100, 1)));
        assert!(l.charge(&q, 5000, write(6, 5200, 30)));
        assert_eq!(l.report(5000).charged_samples_total, 5);
    }

    #[test]
    fn replay_and_lease_replacement_do_not_grant_another_budget() {
        let q = Quotas {
            samples_per_second: Some(2),
            cold_read_bytes: Some(12),
            ..Default::default()
        };
        let mut l = Ledger::default();
        let id = [1; 16];
        let op = Charge::Write {
            id,
            expires: 5000,
            samples: 2,
            decoded: 10,
            queued: 40,
        };
        assert!(l.charge(&q, 1050, op));
        let mut l: Ledger = bincode::deserialize(&bincode::serialize(&l).unwrap()).unwrap();
        assert!(l.charge(&q, 1150, op));
        assert!(l.charge(&q, 2230, op));
        assert_eq!(l.report(2250).charged_samples_total, 2);
        let id = [2; 16];
        let read = |k, n| Charge::Read {
            id,
            lease: [k; 16],
            used: Usage {
                bytes: n,
                ..Default::default()
            },
        };
        assert!(l.charge(&q, 2300, Charge::Query { id, expires: 5000 }));
        assert!(l.charge(&q, 2330, read(3, 8)));
        assert!(l.charge(&q, 2350, read(3, 8)));
        assert!(!l.charge(&q, 2380, read(4, 8)));
        assert!(l.charge(&q, 2400, read(4, 4)));
        let mut l: Ledger = bincode::deserialize(&bincode::serialize(&l).unwrap()).unwrap();
        assert_eq!(l.report(2410).charged_cold_bytes_total, 12);
        assert_eq!(l.report(2410).rejected["cold_read_bytes"], 1);
        assert!(l.charge(&q, 2440, Charge::Release { id }));
        assert!(!l.charge(&q, 2450, read(3, 9)));
        assert!(!l.charge(&q, 2460, Charge::Query { id, expires: 5000 }));
    }

    #[test]
    fn prop_i15_ledger_and_directory_invariants() {
        use crate::tenant::{Ha, Record, State, Tenant, TenantId};
        use zm_core::prop::{check, shrink_vec};
        #[derive(Clone, Debug)]
        enum Op {
            Write(u8, i64, u64, u64),
            Query(u8, i64),
            Release(u8, i64),
            Elect(u8, u8, i64),
            Epoch,
        }
        let q = Quotas {
            samples_per_second: Some(50),
            queued_bytes: Some(200),
            concurrent_queries: Some(3),
            cold_read_bytes: Some(500),
            ..Default::default()
        };
        let ha = Ha {
            failover_timeout: std::time::Duration::from_millis(100),
            max_clusters: 2,
            ..Default::default()
        };
        check(
            "i15_ledger_invariants",
            128,
            |r| {
                let n = r.range_u64(4, 24) as usize;
                let mut t = 1_000i64;
                (0..n)
                    .map(|i| {
                        t += r.range_i64(0, 600);
                        match r.next_usize(5) {
                            0 => Op::Write(
                                (i % 8) as u8 + 1,
                                t,
                                r.range_u64(1, 30),
                                r.range_u64(10, 120),
                            ),
                            1 => Op::Query((i % 6) as u8 + 10, t),
                            2 => Op::Release((i % 8) as u8 + 1, t),
                            3 => Op::Elect((r.next_usize(4)) as u8, (r.next_usize(2)) as u8, t),
                            _ => Op::Epoch,
                        }
                    })
                    .collect::<Vec<_>>()
            },
            |ops| shrink_vec(ops, |_| vec![]),
            |ops| -> anyhow::Result<()> {
                let mut l = Ledger::default();
                let mut last_ts = 1_000i64;
                for op in ops {
                    match *op {
                        Op::Write(id, ts, s, qb) => {
                            last_ts = ts;
                            let w = Charge::Write {
                                id: [id; 16],
                                expires: ts + 3000,
                                samples: s,
                                decoded: qb,
                                queued: qb,
                            };
                            let before = l.report(ts).charged_samples_total;
                            let ok = l.charge(&q, ts, w);
                            let mid = l.report(ts).charged_samples_total;
                            // Idempotent replay of an accepted write must never double-charge!
                            if ok {
                                anyhow::ensure!(
                                    l.charge(&q, ts, w),
                                    "idempotent write replay failed"
                                );
                                anyhow::ensure!(
                                    l.report(ts).charged_samples_total == mid,
                                    "write replay double-charged"
                                );
                            } else {
                                anyhow::ensure!(mid == before, "rejected write mutated total");
                            }
                        }
                        Op::Query(id, ts) => {
                            last_ts = ts;
                            let _ = l.charge(
                                &q,
                                ts,
                                Charge::Query {
                                    id: [id; 16],
                                    expires: ts + 3000,
                                },
                            );
                        }
                        Op::Release(id, ts) => {
                            last_ts = ts;
                            let _ = l.charge(&q, ts, Charge::Release { id: [id; 16] });
                        }
                        Op::Elect(g, rep, ts) => {
                            last_ts = ts;
                            let _ = l.elect(
                                &ha,
                                ts,
                                &[Candidate {
                                    group: [g; 32],
                                    replica: [rep; 32],
                                    samples: 1,
                                }],
                            );
                        }
                        Op::Epoch => {
                            let before = l.report(last_ts).charged_samples_total;
                            l.advance_epoch();
                            let rep = l.report(last_ts);
                            anyhow::ensure!(
                                rep.concurrent_queries == 0 && rep.reserved_bytes == 0,
                                "epoch did not release capacity"
                            );
                            anyhow::ensure!(
                                rep.charged_samples_total == before,
                                "epoch refunded consumption"
                            );
                        }
                    }
                    let rep = l.report(last_ts);
                    anyhow::ensure!(
                        rep.reserved_bytes <= 200,
                        "reserved_bytes {} exceeded quota",
                        rep.reserved_bytes
                    );
                    anyhow::ensure!(
                        rep.concurrent_queries <= 3,
                        "concurrent_queries {} exceeded quota",
                        rep.concurrent_queries
                    );
                    anyhow::ensure!(
                        rep.ha_active_clusters <= 2,
                        "ha_active_clusters {} exceeded max",
                        rep.ha_active_clusters
                    );
                }
                // Bincode roundtrip preserves exact report.
                let rt: Ledger = bincode::deserialize(&bincode::serialize(&l)?)?;
                anyhow::ensure!(
                    serde_json::to_value(rt.report(last_ts))?
                        == serde_json::to_value(l.report(last_ts))?,
                    "bincode roundtrip mismatch"
                );
                Ok(())
            },
        );
        // Directory state-machine invariant: Purged is terminal and epochs strictly advance.
        let id: TenantId = "9".parse().unwrap();
        let r = Record::new(
            Tenant {
                ha: None,
                id,
                name: "n".into(),
                state: State::Active,
                placement_id: String::new(),
                storage_binding: None,
                storage_binding_version: None,
                retention_hold: false,
                quotas: Default::default(),
                policy: Default::default(),
            },
            0,
        );
        let p = r.transition(State::PendingDeletion, 1000, 500).unwrap();
        assert_eq!(p.auth_epoch, r.auth_epoch + 1);
        assert!(p.transition(State::Purged, 1499, 0).is_err());
        let mut pg = p.transition(State::Purged, 1500, 0).unwrap();
        let ep = pg.auth_epoch;
        pg.finish_purge(ep).unwrap();
        assert_eq!(pg.tenant.state, State::Purged);
        assert!(pg.transition(State::Active, 2000, 0).is_err());
    }
}
