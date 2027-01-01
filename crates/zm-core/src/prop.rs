//! Zero-dependency deterministic property-testing & shrinking (`ZM_PROP_SEED`, `ZM_PROP_CASES`).
use std::fmt::Debug;

#[derive(Clone, Debug)]
pub struct Rng(u64);
impl Rng {
    pub const fn new(seed: u64) -> Self {
        Self(seed)
    }
    pub fn from_env(default: u64) -> Self {
        Self(env_parse("ZM_PROP_SEED").unwrap_or(default))
    }
    pub fn seed_for(name: &str) -> u64 {
        let mut h = env_parse("ZM_PROP_SEED").unwrap_or(0x5A4D_5052_4F50_0007);
        for x in name.bytes() {
            h = (h ^ u64::from(x)).wrapping_mul(0x100000001B3);
        }
        Self(h).next_u64()
    }
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn next_u32(&mut self) -> u32 {
        (self.next_u64() >> 32) as u32
    }
    pub fn next_usize(&mut self, n: usize) -> usize {
        if n > 1 {
            (self.next_u64() as usize) % n
        } else {
            0
        }
    }
    pub fn range_u64(&mut self, lo: u64, hi: u64) -> u64 {
        let s = hi.wrapping_sub(lo);
        if s == u64::MAX {
            self.next_u64()
        } else {
            lo.wrapping_add(self.next_u64() % (s + 1))
        }
    }
    pub fn range_i64(&mut self, lo: i64, hi: i64) -> i64 {
        self.range_u64(lo as u64, hi as u64) as i64
    }
    pub fn bool(&mut self) -> bool {
        (self.next_u64() & 1) != 0
    }
    pub fn choose<'a, T>(&mut self, xs: &'a [T]) -> &'a T {
        &xs[self.next_usize(xs.len())]
    }
    /// Edge `f64`: `±0.0`, `NaN`, `StaleNaN`, non-canonical NaN, `±Inf`, subnormals, `±2^52`/`±2^53`.
    pub fn edge_f64(&mut self) -> f64 {
        let s = u64::from(self.bool()) << 63;
        const E: [u16; 5] = [0x001, 0x3ff, 0x433, 0x434, 0x7ff];
        match self.next_usize(10) {
            0 => f64::from_bits(0x7ff0_0000_0000_0000 | *self.choose(&[1 << 51, 2, (1 << 51) | 1])),
            1..=2 => f64::from_bits(
                s | match self.next_usize(9) {
                    i @ (0 | 1) => i as u64,
                    i @ 2..=6 => (u64::from(E[i - 2]) << 52) - u64::from(self.bool() && i >= 4),
                    _ => 0x7ff0_0000_0000_0000,
                },
            ),
            3..=5 => self.range_i64(-100_000, 100_000) as f64 / *self.choose(&[1., 10., 100., 1e3]),
            6..=7 => (self.range_i64(-(1 << 24), 1 << 24) as f64) * 0.25,
            _ => f64::from_bits(self.next_u64()),
        }
    }
    pub fn edge_i64(&mut self) -> i64 {
        match self.next_usize(8) {
            0..=2 => {
                let sh = u32::from(*self.choose(&[0u8, 1, 31, 32, 52, 63]));
                let v = 1i64.wrapping_shl(sh).wrapping_add(self.range_i64(-1, 1));
                if self.bool() { v } else { v.wrapping_neg() }
            }
            3..=5 => self.range_i64(-4096, 4096),
            _ => self.next_u64() as i64,
        }
    }
    pub fn edge_u32(&mut self) -> u32 {
        match self.next_usize(6) {
            0..=2 => 1u32
                .wrapping_shl(u32::from(*self.choose(&[0u8, 1, 7, 8, 16, 31])))
                .wrapping_sub(u32::from(self.bool())),
            3..=4 => self.next_usize(4096) as u32,
            _ => self.next_u32(),
        }
    }
    pub fn utf8_string(&mut self, max_len: usize) -> String {
        let cs: Vec<char> = "abcxyz01-_.*+?()[]|^$\\\"\né€主机🦀İß".chars().collect();
        self.vec(max_len, |r| *r.choose(&cs)).into_iter().collect()
    }
    pub fn regex_pattern(&mut self, max_parts: usize) -> String {
        const P: &str = "a\nabc\nxyz\n主机\néé\n.*\n.+\n?\n[a-z]\n[[a]]\n[a--b]\n[a&&b]\n\\d+\n\\w+\n\\s*\n\\041\n\\Q[a*b]\\E\n(?i)abc\n^abc\nxyz$\n|\na)|(?:b\n)|(\n(abc\na)\nfoo|bar|baz\n.*deadbeef.*\n.*-prod\napi-.*";
        let ps: Vec<&str> = P.split('\n').collect();
        self.vec(max_parts, |r| *r.choose(&ps)).concat()
    }
    pub fn label_set(&mut self, max_extra: usize) -> Vec<(String, String)> {
        const N: [&str; 8] = ["host", "job", "env", "pod", "zone", "区", "region", "id"];
        let mut out = vec![("__name__".to_owned(), format!("m_{}", self.next_usize(8)))];
        for i in 0..self.next_usize(max_extra + 1) {
            let v = match self.next_usize(6) {
                0 => self.utf8_string(12),
                _ => format!("v{}", self.next_usize(32)),
            };
            out.push((N[i % N.len()].to_owned(), v));
        }
        out.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        out.dedup_by(|a, b| a.0 == b.0);
        out
    }
    pub fn vec<T>(&mut self, max_len: usize, mut f: impl FnMut(&mut Self) -> T) -> Vec<T> {
        (0..self.next_usize(max_len + 1)).map(|_| f(self)).collect()
    }
}

pub trait Outcome {
    fn failure(self) -> Option<String>;
}
impl Outcome for bool {
    fn failure(self) -> Option<String> {
        (!self).then(|| "predicate returned false".to_owned())
    }
}
impl<E: std::fmt::Display> Outcome for Result<(), E> {
    fn failure(self) -> Option<String> {
        self.err().map(|e| e.to_string())
    }
}

pub fn shrink_u64(v: u64) -> Vec<u64> {
    let mut out = if v == 0 { vec![] } else { vec![0] };
    let mut s = v / 2;
    while s > 0 {
        out.push(v - s);
        s /= 2;
    }
    out.dedup();
    out
}
pub fn shrink_i64(v: i64) -> Vec<i64> {
    let mut out: Vec<_> = shrink_u64(v.unsigned_abs())
        .into_iter()
        .filter_map(|x| i64::try_from(x).ok())
        .map(|x| if v < 0 { -x } else { x })
        .collect();
    if v < 0 && v != i64::MIN {
        out.insert(1, -v);
    }
    out
}
pub fn shrink_f64(v: f64) -> Vec<f64> {
    if v.to_bits() == 0 {
        return vec![];
    }
    if !v.is_finite() {
        return vec![0.0, 1.0, -1.0];
    }
    let mut out = vec![0.0f64];
    for c in [v.abs(), v.trunc(), v * 0.5] {
        let b = c.to_bits();
        if c.is_finite() && b != v.to_bits() && out.iter().all(|x| x.to_bits() != b) {
            out.push(c);
        }
    }
    out
}
pub fn shrink_string(s: &str) -> Vec<String> {
    let cs: Vec<char> = s.chars().collect();
    shrink_vec(&cs, |&c| if c == 'a' { vec![] } else { vec!['a'] })
        .into_iter()
        .map(String::from_iter)
        .collect()
}
pub fn shrink_vec<T: Clone>(xs: &[T], mut elem: impl FnMut(&T) -> Vec<T>) -> Vec<Vec<T>> {
    let mut out = if xs.is_empty() { vec![] } else { vec![vec![]] };
    let mut ch = xs.len() / 2;
    while ch > 0 {
        for i in (0..xs.len()).step_by(ch) {
            out.push([&xs[..i], &xs[(i + ch).min(xs.len())..]].concat());
        }
        ch /= 2;
    }
    for (i, x) in xs.iter().enumerate() {
        for s in elem(x) {
            let mut c = xs.to_vec();
            c[i] = s;
            out.push(c);
        }
    }
    out
}
pub fn check<T: Debug, O: Outcome>(
    name: &str,
    cases: usize,
    mut make: impl FnMut(&mut Rng) -> T,
    mut shrink: impl FnMut(&T) -> Vec<T>,
    mut prop: impl FnMut(&T) -> O,
) {
    let (seed, total) = (
        Rng::seed_for(name),
        env_parse("ZM_PROP_CASES")
            .map_or(cases, |n| n as usize)
            .max(1),
    );
    let mut rng = Rng::new(seed);
    for case in 0..total {
        let input = make(&mut rng);
        if let Some(mut reason) = prop(&input).failure() {
            let (mut best, mut steps) = (input, 0usize);
            while steps < 512 {
                let Some((cand, msg)) = shrink(&best)
                    .into_iter()
                    .find_map(|c| prop(&c).failure().map(|m| (c, m)))
                else {
                    break;
                };
                (best, reason, steps) = (cand, msg, steps + 1);
            }
            panic!(
                "property '{name}' failed (seed={seed:#018x}, case={case}/{total}, shrinks={steps}): {reason}\n  minimal counterexample: {best:?}"
            );
        }
    }
}
fn env_parse(var: &str) -> Option<u64> {
    let raw = std::env::var(var).ok()?;
    let s = raw.trim();
    match s.strip_prefix("0x").or_else(|| s.strip_prefix("0X")) {
        Some(h) => u64::from_str_radix(h, 16).ok(),
        None => s.parse().ok(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn shrinkers_reduce_to_minimal_counterexample() {
        let res = std::panic::catch_unwind(|| {
            check(
                "shrink_demo",
                256,
                |r| r.vec(20, |r| r.range_u64(0, 100)),
                |v| shrink_vec(v, |&x| shrink_u64(x)),
                |v| v.iter().filter(|&&x| x >= 10).count() < 2,
            );
        });
        let msg = res.expect_err("expected failure");
        let s = msg
            .downcast_ref::<String>()
            .map(String::as_str)
            .unwrap_or("");
        assert!(
            s.contains("[10, 10]"),
            "expected minimal [10, 10], got: {s}"
        );
    }
}
