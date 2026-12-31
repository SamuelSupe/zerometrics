//! A standalone tenant persists its ledger. Each cluster gateway accounts for its own share.
//! Only the timestamp in a committed operation may advance the accounting clock.
use super::Quotas;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

type Request = [u8; 16];

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Usage {
    pub requests: u64,
    pub bytes: u64,
    pub decoded: u64,
    pub samples: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Reading {
    until: i64,
    total: Usage,
    leases: BTreeMap<Request, Usage>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Write {
    pub expires: i64,
    samples: u64,
    decoded: u64,
    queued: u64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Report {
    second: i64,
    samples: u64,
    decoded_bytes: u64,
    cold_bytes: u64,
    reserved_bytes: u64,
    concurrent_queries: u64,
    queued_queries: u64,
    charged_samples_total: u64,
    charged_decoded_bytes_total: u64,
    charged_cold_bytes_total: u64,
    charged_requests_total: u64,
    rejected: BTreeMap<String, u64>,
    ha_dropped_samples_total: u64,
    ha_failovers_total: u64,
    ha_active_clusters: usize,
}
impl Report {
    fn reject(&mut self, reason: &str) -> bool {
        let n = self.rejected.entry(reason.to_string()).or_default();
        *n = n.saturating_add(1);
        false
    }
    fn tick(&mut self, second: i64) -> bool {
        if second <= self.second {
            return false;
        }
        self.samples = 0;
        self.decoded_bytes = 0;
        self.cold_bytes = 0;
        self.second = second;
        true
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Candidate {
    pub group: [u8; 32],
    pub replica: [u8; 32],
    pub samples: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Collector {
    replica: [u8; 32],
    until: i64,
}
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Ledger {
    counts: Report,
    collectors: BTreeMap<[u8; 32], Collector>,
    pub writes: BTreeMap<Request, Write>,
    // Keep the request table authoritative on disk and reconstruct the
    // expiry order only on the first charge after recovery.
    #[serde(skip)]
    write_expiry: BTreeSet<(i64, Request)>,
    #[serde(skip)]
    queued: u128,
    queries: BTreeMap<Request, Reading>,
    waiting: BTreeMap<Request, i64>,
    closed: BTreeMap<Request, i64>,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub enum Charge {
    Write {
        id: Request,
        expires: i64,
        samples: u64,
        decoded: u64,
        queued: u64,
    },
    Queue {
        id: Request,
        expires: i64,
    },
    Query {
        id: Request,
        expires: i64,
    },
    Read {
        id: Request,
        lease: Request,
        used: Usage,
    },
    Release {
        id: Request,
    },
}
impl Quotas {
    pub fn meter_reads(&self) -> bool {
        self.meter_io() || self.query_max_samples.is_some()
    }
    pub fn meter_io(&self) -> bool {
        self.cold_read_bytes.is_some()
            || self.cold_read_requests.is_some()
            || self.cold_read_mib_per_second.is_some()
            || self.query_memory_mib.is_some()
    }
}
impl Ledger {
    pub fn reset_collectors(&mut self) {
        self.collectors.clear();
    }
    // Selection time is assigned by the durable authority. Delayed samples
    // and clocks on either collector cannot prolong its ownership.
    pub fn elect(
        &mut self,
        policy: &super::Ha,
        now: i64,
        groups: &[Candidate],
    ) -> Option<Vec<bool>> {
        let incoming = groups.iter().map(|v| v.group).collect::<BTreeSet<_>>();
        if incoming.len() > policy.max_clusters {
            return None;
        }
        if self.collectors.len() + incoming.len() > policy.max_clusters {
            self.collectors
                .retain(|id, c| c.until > now || incoming.contains(id));
            let extra = incoming
                .iter()
                .filter(|id| !self.collectors.contains_key(*id))
                .count();
            if self.collectors.len() + extra > policy.max_clusters {
                self.counts.reject("ha_max_clusters");
                return None;
            }
        }
        let until = now.saturating_add(policy.failover_timeout.as_millis() as i64);
        let mut result = Vec::with_capacity(groups.len());
        for c in groups {
            let cur = self.collectors.entry(c.group).or_insert(Collector {
                replica: c.replica,
                until,
            });
            if cur.until <= now && cur.replica != c.replica {
                cur.replica = c.replica;
                self.counts.ha_failovers_total = self.counts.ha_failovers_total.saturating_add(1);
            }
            let keep = cur.replica == c.replica;
            if keep {
                cur.until = cur.until.max(until);
            } else {
                self.counts.ha_dropped_samples_total = self
                    .counts
                    .ha_dropped_samples_total
                    .saturating_add(c.samples);
            }
            result.push(keep);
        }
        Some(result)
    }
    /// Old grants cannot send Release once the directory publishes a new
    /// epoch. Retire their reservations atomically with that change, keeping
    /// both replay protection and the consumption in the current rate window.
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
        c.queued_queries = self.waiting.values().filter(|&&until| until > at).count() as u64;
        c.concurrent_queries = self.queries.values().filter(|r| r.until > at).count() as u64;
        c.reserved_bytes = self
            .writes
            .values()
            .filter(|r| r.expires > at)
            .fold(0u64, |sum, r| sum.saturating_add(r.queued));
        c
    }
    pub fn charge(&mut self, q: &Quotas, at: i64, op: Charge) -> bool {
        self.charge_tracking(q, at, op, |_, _| {})
    }
    /// Record changes to the replay table, including expirations on rejected
    /// requests. Local mode persists the entire ledger and needs no delta.
    pub fn charge_tracking(
        &mut self,
        q: &Quotas,
        at: i64,
        op: Charge,
        mut changed: impl FnMut(i64, Request),
    ) -> bool {
        let c = &mut self.counts;
        if c.tick(at.div_euclid(1000)) {
            self.closed.retain(|_, expiry| *expiry > at);
        }
        self.waiting.retain(|_, until| *until > at);
        self.queries.retain(|_, r| r.until > at);
        if self.write_expiry.is_empty() && !self.writes.is_empty() {
            for (&id, w) in &self.writes {
                self.write_expiry.insert((w.expires, id));
                self.queued += u128::from(w.queued);
            }
        }
        while let Some(&(expires, id)) = self.write_expiry.first() {
            if expires > at {
                break;
            }
            self.write_expiry.pop_first();
            if let Some(w) = self.writes.remove(&id) {
                changed(expires, id);
                self.queued -= u128::from(w.queued);
            }
        }
        match op {
            Charge::Write {
                id,
                expires,
                samples,
                decoded,
                queued,
            } => {
                if expires <= at
                    || expires > at.saturating_add(125000)
                    || self.closed.contains_key(&id)
                {
                    return false;
                }
                let write = Write {
                    expires,
                    samples,
                    decoded,
                    queued: if q.queued_bytes.is_some() { queued } else { 0 },
                };
                if let Some(old) = self.writes.get(&id) {
                    return old == &write;
                }
                let count = c.samples.saturating_add(samples);
                let size = c.decoded_bytes.saturating_add(decoded);
                if q.samples_per_second.is_some_and(|n| n < count) {
                    return c.reject("samples_per_second");
                }
                if q.decoded_bytes_per_second.is_some_and(|n| n < size) {
                    return c.reject("decoded_bytes_per_second");
                }
                let pending = self.queued + u128::from(write.queued);
                if q.queued_bytes.is_some_and(|n| pending > u128::from(n)) {
                    return c.reject("queued_bytes");
                }
                c.samples = count;
                c.decoded_bytes = size;
                c.charged_samples_total = c.charged_samples_total.saturating_add(samples);
                c.charged_decoded_bytes_total =
                    c.charged_decoded_bytes_total.saturating_add(decoded);
                // A timed-out reservation can be retried by a gateway, even
                // with no queue limit and even across a rate window boundary.
                self.queued = pending;
                self.write_expiry.insert((expires, id));
                self.writes.insert(id, write);
                changed(expires, id);
            }
            Charge::Queue { id, expires } => {
                if expires <= at
                    || expires > at.saturating_add(125000)
                    || self.closed.contains_key(&id)
                {
                    return false;
                }
                if let Some(old) = self.queries.get(&id) {
                    return old.until == expires;
                }
                if let Some(old) = self.waiting.get(&id) {
                    return *old == expires;
                }
                let Some(limit) = q
                    .queued_queries
                    .zip(q.concurrent_queries)
                    .map(|(queued, running)| queued.saturating_add(running))
                else {
                    return false;
                };
                if (self.waiting.len() + self.queries.len()) as u64 >= limit {
                    return c.reject("queued_queries");
                }
                self.waiting.insert(id, expires);
            }
            Charge::Query { id, expires } => {
                if expires <= at
                    || expires > at.saturating_add(125000)
                    || self.closed.contains_key(&id)
                {
                    return false;
                }
                if let Some(old) = self.queries.get(&id) {
                    return old.until == expires;
                }
                if q.queued_queries.is_some()
                    && q.concurrent_queries.is_some()
                    && self.waiting.get(&id) != Some(&expires)
                {
                    return false;
                }
                if q.concurrent_queries
                    .is_some_and(|n| n <= self.queries.len() as u64)
                {
                    return c.reject("concurrent_queries");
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
            Charge::Release { id } => {
                // Release can win a race with the original RPC. Remember the
                // cancellation for the maximum lifetime of an unseen grant.
                let expiry = self
                    .queries
                    .remove(&id)
                    .map(|r| r.until)
                    .or_else(|| self.waiting.remove(&id))
                    .or_else(|| {
                        self.writes.remove(&id).map(|w| {
                            self.write_expiry.remove(&(w.expires, id));
                            changed(w.expires, id);
                            self.queued -= u128::from(w.queued);
                            w.expires
                        })
                    })
                    .unwrap_or_else(|| at.saturating_add(125000));
                self.closed.entry(id).or_insert(expiry);
            }
            Charge::Read { id, lease, used } => {
                // Only the monotone delta on a given ticket is charged. A replacement
                // ticket still spends the original request's budget.
                let Some(r) = self.queries.get_mut(&id) else {
                    return false;
                };
                let old = r.leases.get(&lease).copied().unwrap_or_default();
                if old.bytes > used.bytes
                    || old.requests > used.requests
                    || old.samples > used.samples
                    || old.decoded > used.decoded
                {
                    return false;
                }
                let total = Usage {
                    bytes: r.total.bytes.saturating_add(used.bytes - old.bytes),
                    requests: r
                        .total
                        .requests
                        .saturating_add(used.requests - old.requests),
                    samples: r.total.samples.saturating_add(used.samples - old.samples),
                    decoded: r.total.decoded.saturating_add(used.decoded - old.decoded),
                };
                let cost = c.cold_bytes.saturating_add(used.bytes - old.bytes);
                for (reason, limit, value) in [
                    (
                        "cold_read_mib_per_second",
                        q.cold_read_mib_per_second
                            .map(|n| n.saturating_mul(1 << 20)),
                        cost,
                    ),
                    ("cold_read_bytes", q.cold_read_bytes, total.bytes),
                    ("cold_read_requests", q.cold_read_requests, total.requests),
                    ("query_max_samples", q.query_max_samples, total.samples),
                    (
                        "query_memory_mib",
                        q.query_memory_mib.map(|n| n.saturating_mul(1 << 20)),
                        total.decoded,
                    ),
                ] {
                    if limit.is_some_and(|n| value > n) {
                        return c.reject(reason);
                    }
                }
                c.cold_bytes = cost;
                c.charged_cold_bytes_total = c
                    .charged_cold_bytes_total
                    .saturating_add(used.bytes - old.bytes);
                c.charged_requests_total = c
                    .charged_requests_total
                    .saturating_add(used.requests - old.requests);
                r.total = total;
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
}
