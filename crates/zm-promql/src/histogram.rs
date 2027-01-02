//! Prometheus 3.17.0 Native Histogram (`FloatHistogram`) and classic bucket quantile/fraction engine.
use crate::{aggregators::kahan_add, value::is_stale_nan};
use anyhow::{Context, Result, ensure};
use prost::Message;
use std::{cmp::Ordering, fmt::Write};

pub const CUSTOM_BUCKETS_SCHEMA: i32 = -53;
pub const MIN_EXP_SCHEMA: i32 = -4;
pub const MAX_EXP_SCHEMA: i32 = 8;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CounterResetHint {
    #[default]
    Unknown = 0,
    CounterReset = 1,
    NotCounterReset = 2,
    GaugeType = 3,
}
impl CounterResetHint {
    pub fn from_i32(v: i32) -> Self {
        match v {
            1 => Self::CounterReset,
            2 => Self::NotCounterReset,
            3 => Self::GaugeType,
            _ => Self::Unknown,
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BucketSpan {
    pub offset: i32,
    pub length: u32,
}
#[derive(Clone, Debug, PartialEq)]
pub struct Bucket {
    pub lower: f64,
    pub upper: f64,
    pub lower_inclusive: bool,
    pub upper_inclusive: bool,
    pub count: f64,
}
#[derive(Clone, Debug, Default, PartialEq)]
pub struct FloatHistogram {
    pub counter_reset_hint: CounterResetHint,
    pub schema: i32,
    pub zero_threshold: f64,
    pub zero_count: f64,
    pub count: f64,
    pub sum: f64,
    pub positive_spans: Vec<BucketSpan>,
    pub positive_buckets: Vec<f64>,
    pub negative_spans: Vec<BucketSpan>,
    pub negative_buckets: Vec<f64>,
    pub custom_values: Vec<f64>,
}
#[derive(Clone, Copy, PartialEq, prost::Oneof)]
pub(crate) enum PbCount {
    #[prost(uint64, tag = "1")]
    Int(u64),
    #[prost(double, tag = "2")]
    Float(f64),
}
#[derive(Clone, Copy, PartialEq, prost::Oneof)]
pub(crate) enum PbZeroCount {
    #[prost(uint64, tag = "6")]
    Int(u64),
    #[prost(double, tag = "7")]
    Float(f64),
}
#[derive(Clone, Copy, PartialEq, Message)]
pub(crate) struct PbSpan {
    #[prost(sint32, tag = "1")]
    pub offset: i32,
    #[prost(uint32, tag = "2")]
    pub length: u32,
}
#[derive(Clone, PartialEq, Message)]
pub(crate) struct PbHistogram {
    #[prost(oneof = "PbCount", tags = "1,2")]
    pub count: Option<PbCount>,
    #[prost(double, tag = "3")]
    pub sum: f64,
    #[prost(sint32, tag = "4")]
    pub schema: i32,
    #[prost(double, tag = "5")]
    pub zero_threshold: f64,
    #[prost(oneof = "PbZeroCount", tags = "6,7")]
    pub zero_count: Option<PbZeroCount>,
    #[prost(message, repeated, tag = "8")]
    pub negative_spans: Vec<PbSpan>,
    #[prost(sint64, repeated, tag = "9")]
    pub negative_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "10")]
    pub negative_counts: Vec<f64>,
    #[prost(message, repeated, tag = "11")]
    pub positive_spans: Vec<PbSpan>,
    #[prost(sint64, repeated, tag = "12")]
    pub positive_deltas: Vec<i64>,
    #[prost(double, repeated, tag = "13")]
    pub positive_counts: Vec<f64>,
    #[prost(int32, tag = "14")]
    pub reset_hint: i32,
    #[prost(int64, tag = "15")]
    pub timestamp: i64,
    #[prost(double, repeated, tag = "16")]
    pub custom_values: Vec<f64>,
    #[prost(int64, tag = "17")]
    pub start_timestamp: i64,
}
fn span(offset: i32, length: u32) -> BucketSpan {
    BucketSpan { offset, length }
}
fn bkt(lower: f64, upper: f64, li: bool, ui: bool, count: f64) -> Bucket {
    Bucket {
        lower,
        upper,
        lower_inclusive: li,
        upper_inclusive: ui,
        count,
    }
}
pub(crate) fn parse_le(s: &str) -> Result<f64, std::num::ParseFloatError> {
    match s {
        "+Inf" | "Inf" | "+inf" | "inf" => Ok(f64::INFINITY),
        "-Inf" | "-inf" => Ok(f64::NEG_INFINITY),
        _ => s.parse(),
    }
}
pub fn exp_bound(idx: i32, schema: i32) -> f64 {
    let sc = schema.clamp(MIN_EXP_SCHEMA, MAX_EXP_SCHEMA);
    if sc <= 0 {
        return match i64::from(idx) << (-sc) {
            e if e > 1023 => f64::INFINITY,
            e if e < -1074 => 0.0,
            e => 2.0f64.powi(e as i32),
        };
    }
    let k = 1i64 << sc;
    let (q, r) = (i64::from(idx).div_euclid(k), i64::from(idx).rem_euclid(k));
    match q {
        q if q > 1023 => f64::INFINITY,
        q if q < -1074 => 0.0,
        q => ldexp(2.0f64.powf(r as f64 / k as f64), q as i32),
    }
}
fn ldexp(x: f64, exp: i32) -> f64 {
    if (-1022..=1023).contains(&exp) {
        x * f64::from_bits(((exp + 1023) as u64) << 52)
    } else {
        let h = exp / 2;
        ldexp(ldexp(x, h), exp - h)
    }
}
fn acc_add(s: &mut f64, c: Option<&mut f64>, x: f64, cx: f64) {
    if let Some(comp) = c {
        kahan_add(s, comp, x);
        if cx != 0.0 {
            kahan_add(s, comp, cx);
        }
    } else {
        *s += x;
    }
}
type FH = FloatHistogram;
fn scale_val(x: f64, f: f64, div: bool) -> f64 {
    match (div, f == 1.0) {
        (false, _) => f * x,
        (true, true) => x,
        (true, false) => x / f,
    }
}
fn check_same_kind(a: &FH, b: &FH) -> Result<()> {
    if a.is_custom() != b.is_custom() {
        anyhow::bail!("cannot combine exponential and custom-bucket histograms");
    }
    Ok(())
}
#[inline]
fn spans_are_canonical(spans: &[BucketSpan], blen: usize) -> bool {
    if spans.len() == 1 {
        let s = spans[0];
        return s.length > 0 && s.length as usize == blen;
    }
    let mut total = 0usize;
    for (i, s) in spans.iter().enumerate() {
        if s.length == 0 || (i > 0 && s.offset <= 0) {
            return false;
        }
        let Some(next) = total.checked_add(s.length as usize) else {
            return false;
        };
        total = next;
    }
    total == blen
}
fn check_spans(spans: &[BucketSpan], blen: usize, canon: bool, custom: bool) -> Result<()> {
    let (mut total, mut idx) = (0u64, 0i64);
    let (lo, hi) = (i64::from(i32::MIN), i64::from(i32::MAX) + 1);
    let add = |a: i64, b: i64, m| a.checked_add(b).context(m);
    for (i, s) in spans.iter().enumerate() {
        let ok_c = !canon || (s.length > 0 && (i == 0 || s.offset > 0));
        ensure!(ok_c, "non-canonical span");
        ensure!(i == 0 || s.offset >= 0, "negative non-initial span offset");
        let st = add(idx, i64::from(s.offset), "span offset overflow")?;
        let en = add(st, i64::from(s.length), "span end overflow")?;
        ensure!(st >= lo && en <= hi, "span index out of i32 range");
        let ok_cu = !custom || s.length == 0 || st >= 0;
        ensure!(ok_cu, "negative custom bucket index");
        idx = en;
        let t = total.checked_add(u64::from(s.length));
        total = t.context("span length overflow")?;
    }
    let eq = total == blen as u64;
    ensure!(eq, "span lengths do not match bucket counts");
    Ok(())
}
fn triples_to_spans(ts: &[(i32, f64, f64)]) -> (Vec<BucketSpan>, Vec<f64>, Vec<f64>) {
    let (mut spans, mut vals, mut comps) = (Vec::new(), Vec::new(), Vec::new());
    let (mut prev_end, mut first, mut i) = (0i64, true, 0usize);
    while let Some(&(i0, v0, c0)) = ts.get(i) {
        if v0 == 0.0 && c0 == 0.0 {
            i += 1;
            continue;
        }
        let start = i64::from(i0);
        let offset = if first {
            start as i32
        } else {
            let mut gap = start - prev_end;
            while i32::try_from(gap).is_err() {
                let step = if gap > 0 { i32::MAX } else { i32::MIN };
                spans.push(span(step, 0));
                gap -= i64::from(step);
            }
            gap as i32
        };
        first = false;
        let (mut len, mut cur) = (0u32, start);
        while let Some(&(ti, tv, tc)) = ts.get(i)
            && i64::from(ti) == cur
            && (tv != 0.0 || tc != 0.0)
        {
            vals.push(tv);
            comps.push(tc);
            (len, cur, i) = (len + 1, cur + 1, i + 1);
        }
        spans.push(span(offset, len));
        prev_end = cur;
    }
    (spans, vals, comps)
}
fn pairs_to_spans(pairs: &[(i32, f64)]) -> (Vec<BucketSpan>, Vec<f64>) {
    let t: Vec<_> = pairs.iter().map(|&(i, v)| (i, v, 0.0)).collect();
    let (s, v, _) = triples_to_spans(&t);
    (s, v)
}
fn expand_with_comp(sp: &[BucketSpan], vs: &[f64], cs: Option<&[f64]>) -> Vec<(i32, f64, f64)> {
    let (mut out, mut idx, mut pos) = (Vec::with_capacity(vs.len()), 0i32, 0usize);
    for s in sp {
        idx = idx.wrapping_add(s.offset);
        let take = (s.length as usize).min(vs.len().saturating_sub(pos));
        for (i, &v) in vs[pos..pos + take].iter().enumerate() {
            let c = cs.and_then(|x| x.get(pos + i)).copied().unwrap_or(0.0);
            out.push((idx, v, c));
            idx = idx.wrapping_add(1);
        }
        pos += take;
        if pos >= vs.len() {
            break;
        }
    }
    out
}
pub fn expand_spans(spans: &[BucketSpan], counts: &[f64]) -> Vec<(i32, f64)> {
    let v = expand_with_comp(spans, counts, None);
    v.into_iter().map(|(i, v, _)| (i, v)).collect()
}
#[derive(Default)]
struct HistComp {
    sum: f64,
    cnt: f64,
    zero: f64,
    pos: Vec<f64>,
    neg: Vec<f64>,
}
impl HistComp {
    fn side_mut(&mut self, pos: bool) -> &mut Vec<f64> {
        if pos { &mut self.pos } else { &mut self.neg }
    }
}
fn write_side(h: &mut FH, c: Option<&mut Vec<f64>>, pos: bool, ts: &[(i32, f64, f64)]) {
    let (ns, nv, nc) = triples_to_spans(ts);
    let (s, b) = h.side_mut(pos);
    (*s, *b) = (ns, nv);
    if let Some(oc) = c {
        *oc = nc;
    }
}
fn downscale_with(h: &mut FH, mut comp: Option<&mut HistComp>, target: i32) {
    if h.is_custom() || target >= h.schema {
        return;
    }
    let sh = (i64::from(h.schema) - i64::from(target)).clamp(0, 31) as u32;
    for pos in [true, false] {
        let c = comp.as_deref_mut().map(|hc| hc.side_mut(pos));
        let (sp, vs) = h.side(pos);
        let mut out: Vec<(i32, f64, f64)> = Vec::new();
        for (idx, v, cv) in expand_with_comp(sp, vs, c.as_deref().map(Vec::as_slice)) {
            let ni = (idx.saturating_sub(1) >> sh).saturating_add(1);
            if let Some(last) = out.last_mut()
                && last.0 == ni
            {
                acc_add(&mut last.1, c.is_some().then_some(&mut last.2), v, cv);
            } else {
                out.push((ni, v, cv));
            }
        }
        write_side(h, c, pos, &out);
    }
    h.schema = target;
}
fn widen_with(h: &mut FH, mut comp: OC<'_>, target: f64) {
    if h.is_custom() || target <= h.zero_threshold {
        return;
    }
    let sc = h.schema;
    for pos in [true, false] {
        let (s, b) = h.side(pos);
        let cs = comp
            .as_deref()
            .map(|c| if pos { &c.pos[..] } else { &c.neg[..] });
        let mut keep = Vec::with_capacity(b.len());
        for (idx, v, c) in expand_with_comp(s, b, cs) {
            if exp_bound(idx, sc) <= target {
                let zc = comp.as_deref_mut().map(|hc| &mut hc.zero);
                acc_add(&mut h.zero_count, zc, v, c);
            } else {
                keep.push((idx, v, c));
            }
        }
        let oc = comp.as_deref_mut().map(|hc| hc.side_mut(pos));
        write_side(h, oc, pos, &keep);
    }
    h.zero_threshold = target;
}
#[inline]
fn combine_bucket_slice(
    ab: &mut [f64],
    cs: Option<&mut [f64]>,
    bb: &[f64],
    f: f64,
    div: bool,
) -> bool {
    if cs.is_some() {
        // Kahan-compensated `sum` / `avg` (`HistAccumulator::add`): verified SIMD leaf is 2.7x faster.
        return zm_core::kernel::promql::hist_combine_kahan(ab, cs, bb, f, div);
    }
    // Uncompensated `FloatHistogram::add` / `sub`: inline LLVM NEON `fadd.2d` / `fsub.2d` avoids
    // FFI and redundant `-1.0 * r` multiply overhead on typical 160-bucket slices.
    let mut hz = false;
    if !div && f == 1.0 {
        for (d, &r) in ab.iter_mut().zip(bb) {
            *d += r;
            hz |= *d == 0.0;
        }
    } else if !div && f == -1.0 {
        for (d, &r) in ab.iter_mut().zip(bb) {
            *d -= r;
            hz |= *d == 0.0;
        }
    } else {
        for (d, &r) in ab.iter_mut().zip(bb) {
            *d += scale_val(r, f, div);
            hz |= *d == 0.0;
        }
    }
    hz
}

fn combine_side(
    a: &mut FH,
    mut c: Option<&mut Vec<f64>>,
    b: &FH,
    pos: bool,
    f: f64,
    div: bool,
    compact_zeros: bool,
) {
    let sc = |x| scale_val(x, f, div);
    let (bs, bb) = b.side(pos);
    let (as_, ab) = a.side_mut(pos);
    if bb.is_empty() && (!compact_zeros || ab.is_empty()) {
        return;
    }
    let same = as_.as_slice() == bs && ab.len() == bb.len();
    if same && c.as_ref().is_none_or(|v| v.len() == ab.len()) {
        let cs = c.as_deref_mut().map(Vec::as_mut_slice);
        let hz = combine_bucket_slice(ab, cs, bb, f, div);
        if !compact_zeros || (!hz && spans_are_canonical(as_, ab.len())) {
            return;
        }
        let exp = expand_with_comp(as_, ab, c.as_deref().map(Vec::as_slice));
        return write_side(a, c, pos, &exp);
    }
    // Single-span superset fast path: if `a` covers a single contiguous index range containing all
    // buckets of `b`, accumulate directly in-place with zero intermediate allocations.
    if as_.len() == 1
        && as_[0].length as usize == ab.len()
        && c.as_ref().is_none_or(|v| v.len() == ab.len())
    {
        let a_lo = i64::from(as_[0].offset);
        let a_hi = a_lo + i64::from(as_[0].length);
        let mut fits = true;
        let mut cur = 0i64;
        let mut b_total = 0usize;
        for s in bs {
            cur += i64::from(s.offset);
            let end = cur + i64::from(s.length);
            if s.length > 0 && (cur < a_lo || end > a_hi) {
                fits = false;
                break;
            }
            b_total = b_total.saturating_add(s.length as usize);
            cur = end;
        }
        if fits && b_total == bb.len() {
            let mut bpos = 0usize;
            let mut idx = 0i64;
            let mut hz = false;
            for s in bs {
                idx += i64::from(s.offset);
                let len = s.length as usize;
                if len == 0 {
                    // Zero-length spans may sit outside `a`'s range (`fits` skips them).
                    continue;
                }
                let (lo, hi) = ((idx - a_lo) as usize, (idx - a_lo) as usize + len);
                hz |= combine_bucket_slice(
                    &mut ab[lo..hi],
                    c.as_deref_mut().map(|cv| &mut cv[lo..hi]),
                    &bb[bpos..bpos + len],
                    f,
                    div,
                );
                bpos += len;
                idx += len as i64;
            }
            let no_zeros = !hz
                && match c.as_deref() {
                    Some(comp) => ab.iter().zip(comp).all(|(&v, &cv)| v != 0.0 || cv != 0.0),
                    None => ab.iter().all(|&v| v != 0.0),
                };
            if !compact_zeros || (no_zeros && spans_are_canonical(as_, ab.len())) {
                return;
            }
            let exp = expand_with_comp(as_, ab, c.as_deref().map(Vec::as_slice));
            return write_side(a, c, pos, &exp);
        }
    }
    let pa = expand_with_comp(as_, ab, c.as_deref().map(Vec::as_slice));
    let pb = expand_spans(bs, bb);
    let (mut out, mut i, mut j) = (Vec::with_capacity(pa.len() + pb.len()), 0, 0);
    while i < pa.len() && j < pb.len() {
        match pa[i].0.cmp(&pb[j].0) {
            Ordering::Less => {
                out.push(pa[i]);
                i += 1;
            }
            Ordering::Greater => {
                out.push((pb[j].0, sc(pb[j].1), 0.0));
                j += 1;
            }
            Ordering::Equal => {
                let (mut s, mut cm) = (pa[i].1, pa[i].2);
                acc_add(&mut s, c.is_some().then_some(&mut cm), sc(pb[j].1), 0.0);
                out.push((pa[i].0, s, cm));
                (i, j) = (i + 1, j + 1);
            }
        }
    }
    out.extend_from_slice(&pa[i..]);
    out.extend(pb[j..].iter().map(|&(idx, v)| (idx, sc(v), 0.0)));
    write_side(a, c, pos, &out);
}
type OC<'a> = Option<&'a mut HistComp>;
fn combine_into(a: &mut FH, mut c: OC<'_>, b: &FH, f: f64, div: bool, compact_zeros: bool) {
    let mut add = |dst: &mut f64, get: fn(&mut HistComp) -> &mut f64, src| {
        acc_add(dst, c.as_deref_mut().map(get), scale_val(src, f, div), 0.0);
    };
    add(&mut a.count, |h| &mut h.cnt, b.count);
    add(&mut a.sum, |h| &mut h.sum, b.sum);
    add(&mut a.zero_count, |h| &mut h.zero, b.zero_count);
    for pos in [true, false] {
        if pos || !a.is_custom() {
            let cs = c.as_deref_mut().map(|h| h.side_mut(pos));
            combine_side(a, cs, b, pos, f, div, compact_zeros);
        }
    }
}
fn project_custom_into(h: &mut FH, c: Option<&mut Vec<f64>>, inter: &[f64]) {
    let (tv, tc) = project_custom(h, c.as_deref().map_or(&[], Vec::as_slice), inter);
    let keep = c.is_some();
    let f = |(i, (v, cm))| match keep {
        true => (i as i32, v, cm),
        false => (i as i32, v + cm, 0.0),
    };
    let ts: Vec<_> = tv.into_iter().zip(tc).enumerate().map(f).collect();
    write_side(h, c, true, &ts);
    h.custom_values = inter.to_vec();
}
fn reconcile<'a>(a: &mut FH, mut c: OC<'_>, b: &'a FH, o: &'a mut Option<FH>) -> (&'a FH, bool) {
    if !a.is_custom() && a.schema == b.schema && a.zero_threshold == b.zero_threshold {
        return (b, false);
    }
    if a.is_custom() {
        if a.custom_values == b.custom_values {
            return (b, false);
        }
        let inter = intersect_custom_bounds(&a.custom_values, &b.custom_values);
        project_custom_into(a, c.map(|hc| &mut hc.pos), &inter);
        let mut tmp = b.clone();
        project_custom_into(&mut tmp, None, &inter);
        return (o.insert(tmp), true);
    }
    let ts = a.schema.min(b.schema);
    downscale_with(a, c.as_deref_mut(), ts);
    if b.schema == ts && b.zero_threshold >= a.zero_threshold {
        widen_with(a, c, b.zero_threshold);
        return (b, false);
    }
    let mut tmp = b.clone();
    downscale_with(&mut tmp, None, ts);
    let zt = a.zero_threshold.max(tmp.zero_threshold);
    widen_with(a, c, zt);
    widen_with(&mut tmp, None, zt);
    (o.insert(tmp), false)
}
impl FloatHistogram {
    pub fn from_proto_bytes(bytes: &[u8]) -> Result<(Self, bool)> {
        let pb = PbHistogram::decode(bytes)?;
        let is_f = matches!(pb.count, Some(PbCount::Float(_)));
        let ok = pb.schema == CUSTOM_BUCKETS_SCHEMA
            || (MIN_EXP_SCHEMA..=MAX_EXP_SCHEMA).contains(&pb.schema);
        ensure!(ok, "unsupported native histogram schema {}", pb.schema);
        let count = match pb.count {
            Some(PbCount::Int(n)) => n as f64,
            Some(PbCount::Float(f)) => f,
            None => 0.0,
        };
        let zero_count = match pb.zero_count {
            Some(PbZeroCount::Int(n)) => n as f64,
            Some(PbZeroCount::Float(f)) => f,
            None => 0.0,
        };
        let dec = |ds: &[i64], fc: &[f64]| -> Result<Vec<f64>> {
            if is_f {
                return Ok(fc.to_vec());
            }
            let (mut acc, mut out) = (0i64, Vec::with_capacity(ds.len()));
            for &d in ds {
                let a = acc.checked_add(d);
                acc = a.context("histogram bucket delta overflow")?;
                out.push(acc as f64);
            }
            Ok(out)
        };
        let to_sp =
            |s: &[PbSpan]| -> Vec<_> { s.iter().map(|x| span(x.offset, x.length)).collect() };
        let (ps, ns) = (to_sp(&pb.positive_spans), to_sp(&pb.negative_spans));
        let pb_c = dec(&pb.positive_deltas, &pb.positive_counts)?;
        let nb_c = dec(&pb.negative_deltas, &pb.negative_counts)?;
        check_spans(&ps, pb_c.len(), false, pb.schema == CUSTOM_BUCKETS_SCHEMA)?;
        check_spans(&ns, nb_c.len(), false, false)?;
        let h = Self {
            counter_reset_hint: CounterResetHint::from_i32(pb.reset_hint),
            schema: pb.schema,
            zero_threshold: pb.zero_threshold,
            zero_count,
            count,
            sum: pb.sum,
            positive_spans: ps,
            positive_buckets: pb_c,
            negative_spans: ns,
            negative_buckets: nb_c,
            custom_values: pb.custom_values,
        };
        Ok((h, is_f))
    }
    pub fn is_stale(&self) -> bool {
        is_stale_nan(self.sum)
    }
    pub fn is_custom(&self) -> bool {
        self.schema == CUSTOM_BUCKETS_SCHEMA
    }
    pub fn sample_size(&self) -> usize {
        let w = self.positive_spans.len() + self.negative_spans.len() + self.custom_values.len();
        (72 + (w + self.positive_buckets.len() + self.negative_buckets.len()) * 8) / 16
    }
    fn side(&self, pos: bool) -> (&[BucketSpan], &[f64]) {
        match pos {
            true => (&self.positive_spans, &self.positive_buckets),
            false => (&self.negative_spans, &self.negative_buckets),
        }
    }
    fn side_mut(&mut self, pos: bool) -> (&mut Vec<BucketSpan>, &mut Vec<f64>) {
        match pos {
            true => (&mut self.positive_spans, &mut self.positive_buckets),
            false => (&mut self.negative_spans, &mut self.negative_buckets),
        }
    }
    fn clear_sides(&mut self) {
        self.positive_spans.clear();
        self.positive_buckets.clear();
        self.negative_spans.clear();
        self.negative_buckets.clear();
    }
    fn zero_bkt(&self) -> Bucket {
        let z = self.zero_threshold;
        bkt(-z, z, true, true, self.zero_count)
    }
    fn bucket_at(&self, idx: i32, count: f64, pos: bool, clamp_z: bool) -> Option<Bucket> {
        if self.is_custom() {
            let (u, cv) = (usize::try_from(idx).ok()?, &self.custom_values);
            let lo = match u {
                0 => f64::NEG_INFINITY,
                u => *cv.get(u - 1)?,
            };
            let hi = cv.get(u).copied().unwrap_or(f64::INFINITY);
            return Some(bkt(lo, hi, u == 0, true, count));
        }
        let sc = self.schema;
        let (b0, b1) = (exp_bound(idx.saturating_sub(1), sc), exp_bound(idx, sc));
        let z = self.zero_threshold;
        let inn = if clamp_z && b0 > 0.0 && b0 < z { z } else { b0 };
        Some(match pos {
            true => bkt(inn, b1, false, true, count),
            false => bkt(-b1, -inn, true, false, count),
        })
    }
    fn buckets_ordered(&self, clamp_z: bool) -> Vec<Bucket> {
        let mut out = Vec::new();
        let push = |out: &mut Vec<Bucket>, i, c, pos| {
            if c != 0.0
                && let Some(b) = self.bucket_at(i, c, pos, clamp_z)
            {
                out.push(b);
            }
        };
        if !self.is_custom() {
            let neg = expand_spans(&self.negative_spans, &self.negative_buckets);
            for &(i, c) in neg.iter().rev() {
                push(&mut out, i, c, false);
            }
            let zc = self.zero_count;
            if (clamp_z && zc > 0.0) || (!clamp_z && zc != 0.0) {
                out.push(self.zero_bkt());
            }
        }
        for (i, c) in expand_spans(&self.positive_spans, &self.positive_buckets) {
            push(&mut out, i, c, true);
        }
        out
    }
    pub fn all_buckets(&self) -> Vec<Bucket> {
        self.buckets_ordered(true)
    }
    pub fn prometheus_string(&self) -> String {
        use crate::format::format_float_go as fg;
        let mut s = format!("{{count:{}, sum:{}", fg(self.count), fg(self.sum));
        for b in self.buckets_ordered(false) {
            let l = if b.lower_inclusive { '[' } else { '(' };
            let r = if b.upper_inclusive { ']' } else { ')' };
            let (lo, hi, c) = (fg(b.lower), fg(b.upper), fg(b.count));
            let _ = write!(s, ", {l}{lo},{hi}{r}:{c}");
        }
        s.push('}');
        s
    }
    pub fn prom_eq(&self, o: &Self) -> bool {
        let feq = |a: f64, b: f64| a == b || (a.is_nan() && b.is_nan());
        let hdr = self.schema == o.schema
            && self.custom_values == o.custom_values
            && feq(self.zero_threshold, o.zero_threshold)
            && feq(self.zero_count, o.zero_count)
            && feq(self.count, o.count)
            && feq(self.sum, o.sum);
        let nz = |h: &Self, pos| {
            let (s, b) = h.side(pos);
            let mut v = expand_spans(s, b);
            v.retain(|&(_, c)| c != 0.0);
            v
        };
        hdr && [true, false].into_iter().all(|pos| {
            let (a, b) = (nz(self, pos), nz(o, pos));
            a.len() == b.len() && a.iter().zip(&b).all(|(x, y)| x.0 == y.0 && feq(x.1, y.1))
        })
    }
    pub fn compact(&mut self) {
        for pos in [true, false] {
            let (s, b) = self.side_mut(pos);
            (*s, *b) = pairs_to_spans(&expand_spans(s, b));
        }
    }
    pub fn downscale(&mut self, target: i32) {
        downscale_with(self, None, target);
    }
    pub fn detect_reset(&self, prev: &FloatHistogram) -> bool {
        match self.counter_reset_hint {
            CounterResetHint::CounterReset => return true,
            CounterResetHint::NotCounterReset => return false,
            _ => {}
        }
        if self.count < prev.count || self.is_custom() != prev.is_custom() {
            return true;
        }
        let side_dec = |a: &Self, b: &Self, pos: bool| {
            let ((cs, cb), (ps, pb)) = (a.side(pos), b.side(pos));
            if cs == ps && cb.len() == pb.len() {
                zm_core::kernel::promql::hist_decreased(pb, cb)
            } else {
                side_decreased(&expand_spans(ps, pb), &expand_spans(cs, cb))
            }
        };
        if self.is_custom() {
            if self.custom_values == prev.custom_values {
                return side_dec(self, prev, true);
            }
            let inter = intersect_custom_bounds(&self.custom_values, &prev.custom_values);
            let c = project_custom(self, &[], &inter).0;
            let p = project_custom(prev, &[], &inter).0;
            return c.iter().zip(&p).any(|(&cv, &pv)| cv < pv);
        }
        if self.schema > prev.schema || self.zero_threshold < prev.zero_threshold {
            return true;
        }
        let mut tmp;
        let p = if self.schema == prev.schema && self.zero_threshold == prev.zero_threshold {
            prev
        } else {
            tmp = prev.clone();
            downscale_with(&mut tmp, None, self.schema);
            let (z, sc, tz) = (self.zero_threshold, tmp.schema, tmp.zero_threshold);
            if z > tz {
                for pos in [true, false] {
                    let (s, b) = tmp.side(pos);
                    if expand_spans(s, b).into_iter().any(|(i, c)| {
                        c != 0.0
                            && exp_bound(i.saturating_sub(1), sc).max(tz) < z
                            && z < exp_bound(i, sc)
                    }) {
                        return true;
                    }
                }
                widen_with(&mut tmp, None, z);
            }
            &tmp
        };
        self.zero_count < p.zero_count || side_dec(self, p, true) || side_dec(self, p, false)
    }
    fn scale(&mut self, f: f64, div: bool) {
        let ap = |v: f64| if div { v / f } else { v * f };
        (self.count, self.sum, self.zero_count) =
            (ap(self.count), ap(self.sum), ap(self.zero_count));
        if div && f == 0.0 {
            return self.clear_sides();
        }
        if f < 0.0 {
            self.counter_reset_hint = CounterResetHint::GaugeType;
        }
        for pos in [true, false] {
            let (s, b) = self.side_mut(pos);
            let bad =
                zm_core::kernel::promql::hist_scale(b, f, div) || !spans_are_canonical(s, b.len());
            if bad {
                (*s, *b) = pairs_to_spans(&expand_spans(s, b));
            }
        }
    }
    /// Fast fused `(lhs - rhs) * factor` for matching layouts, producing bit-exact parity with
    /// `let mut r = lhs.clone(); r.sub(rhs)?; r.mul(factor);` without cloning or double compaction.
    pub(crate) fn scaled_diff(lhs: &Self, rhs: &Self, factor: f64) -> Option<Self> {
        if !factor.is_finite() || factor == 0.0 || lhs.schema != rhs.schema {
            return None;
        }
        if lhs.is_custom() {
            if lhs.custom_values != rhs.custom_values {
                return None;
            }
        } else if lhs.zero_threshold != rhs.zero_threshold {
            return None;
        }
        if lhs.positive_spans != rhs.positive_spans
            || lhs.positive_buckets.len() != rhs.positive_buckets.len()
            || lhs.negative_spans != rhs.negative_spans
            || lhs.negative_buckets.len() != rhs.negative_buckets.len()
        {
            return None;
        }
        let build_side =
            |sp: &[BucketSpan], lb: &[f64], rb: &[f64]| -> (Vec<BucketSpan>, Vec<f64>) {
                if lb.is_empty() {
                    return (Vec::new(), Vec::new());
                }
                let mut out = Vec::with_capacity(lb.len());
                let mut has_zero = false;
                for (&l, &r) in lb.iter().zip(rb) {
                    let d = l + (-r);
                    let v = if d == 0.0 { 0.0 } else { d * factor };
                    has_zero |= v == 0.0;
                    out.push(v);
                }
                if !has_zero && spans_are_canonical(sp, out.len()) {
                    return (sp.to_vec(), out);
                }
                pairs_to_spans(&expand_spans(sp, &out))
            };
        let (positive_spans, positive_buckets) = build_side(
            &lhs.positive_spans,
            &lhs.positive_buckets,
            &rhs.positive_buckets,
        );
        let (negative_spans, negative_buckets) = if lhs.is_custom() {
            (Vec::new(), Vec::new())
        } else {
            build_side(
                &lhs.negative_spans,
                &lhs.negative_buckets,
                &rhs.negative_buckets,
            )
        };
        Some(Self {
            counter_reset_hint: CounterResetHint::GaugeType,
            schema: lhs.schema,
            zero_threshold: lhs.zero_threshold,
            zero_count: (lhs.zero_count + (-rhs.zero_count)) * factor,
            count: (lhs.count + (-rhs.count)) * factor,
            sum: (lhs.sum + (-rhs.sum)) * factor,
            positive_spans,
            positive_buckets,
            negative_spans,
            negative_buckets,
            custom_values: lhs.custom_values.clone(),
        })
    }
    pub fn mul(&mut self, f: f64) {
        self.scale(f, false);
    }
    pub fn div(&mut self, d: f64) {
        self.scale(d, true);
    }
    pub fn adjust_counter_reset(&mut self, other: &FloatHistogram) -> bool {
        use CounterResetHint as H;
        match (self.counter_reset_hint, other.counter_reset_hint) {
            (a, b) if a == b || matches!(a, H::GaugeType | H::Unknown) => false,
            (_, h @ (H::GaugeType | H::Unknown)) => {
                self.counter_reset_hint = h;
                false
            }
            _ => {
                self.counter_reset_hint = H::Unknown;
                true
            }
        }
    }
    pub fn add(&mut self, other: &FloatHistogram) -> Result<(bool, bool)> {
        self.combine(other, 1.0)
    }
    pub fn sub(&mut self, other: &FloatHistogram) -> Result<(bool, bool)> {
        self.combine(other, -1.0)
    }
    fn combine(&mut self, other: &FloatHistogram, sign: f64) -> Result<(bool, bool)> {
        check_same_kind(self, other)?;
        let col = self.adjust_counter_reset(other);
        let mut owned = None;
        let (rhs, rec) = reconcile(self, None, other, &mut owned);
        combine_into(self, None, rhs, sign, false, true);
        Ok((rec, col))
    }
    pub fn trim_buckets(&mut self, rhs: f64, is_upper: bool) {
        if rhs.is_nan() {
            (self.count, self.sum, self.zero_count) = (f64::NAN, f64::NAN, 0.0);
            return self.clear_sides();
        }
        let custom = self.is_custom();
        let hneg = !custom && self.negative_buckets.iter().any(|&c| c > 0.0);
        let hpos = !custom && self.positive_buckets.iter().any(|&c| c > 0.0);
        let (mut count, mut sum, mut trimmed) = (0.0, 0.0, false);
        let mut acc = |bk: &Bucket, pos, lin| {
            let (kc, mid) = trim_single_bucket(bk, rhs, is_upper, pos, lin);
            trimmed |= kc != bk.count;
            (count, sum) = (count + kc, sum + mid * kc);
            kc
        };
        let mut trim_side = |pos: bool| {
            let mut keep = Vec::new();
            let (s, b) = self.side(pos);
            for (idx, c) in expand_spans(s, b) {
                if c != 0.0
                    && let Some(bk) = self.bucket_at(idx, c, pos, true)
                {
                    let kc = acc(&bk, pos, custom);
                    if kc > 0.0 {
                        keep.push((idx, kc));
                    }
                }
            }
            keep
        };
        let kp = trim_side(true);
        let kn = if custom { Vec::new() } else { trim_side(false) };
        if !custom && self.zero_count > 0.0 {
            let mut zb = self.zero_bkt();
            clamp_zero_bucket(&mut zb, hneg, hpos);
            self.zero_count = acc(&zb, true, true);
        }
        if trimmed {
            (self.positive_spans, self.positive_buckets) = pairs_to_spans(&kp);
            if !custom {
                (self.negative_spans, self.negative_buckets) = pairs_to_spans(&kn);
            }
            (self.count, self.sum) = (count, sum);
            self.compact();
        }
    }
    pub fn avg(&self) -> f64 {
        let c = self.count;
        if c == 0.0 { f64::NAN } else { self.sum / c }
    }
    pub fn stdvar(&self) -> f64 {
        let (mean, mut var, mut cv, cust) = (self.sum / self.count, 0.0, 0.0, self.is_custom());
        for b in self.all_buckets().into_iter().filter(|b| b.count != 0.0) {
            let val = match !cust && b.lower <= 0.0 && b.upper >= 0.0 {
                true => 0.0,
                false => compute_midpoint(b.lower, b.upper, cust || b.upper >= 0.0, cust),
            };
            let d = val - mean;
            kahan_add(&mut var, &mut cv, b.count * d * d);
        }
        (var + cv) / self.count
    }
    pub fn stddev(&self) -> f64 {
        self.stdvar().sqrt()
    }
    pub fn quantile(&self, q: f64) -> (f64, QuantileNanInfo) {
        use QuantileNanInfo as NI;
        match q {
            q if q < 0.0 => return (f64::NEG_INFINITY, NI::None),
            q if q > 1.0 => return (f64::INFINITY, NI::None),
            q if self.count == 0.0 || q.is_nan() => return (f64::NAN, NI::None),
            _ => {}
        }
        let nan = self.sum.is_nan();
        let fwd = nan || q < 0.5;
        let mut rank = if fwd { q } else { 1.0 - q } * self.count;
        let mut bs = self.all_buckets();
        if !fwd {
            bs.reverse();
        }
        let (mut cnt, mut chosen, mut it) = (0.0, None, bs.into_iter());
        for b in it.by_ref().filter(|b| b.count != 0.0) {
            (cnt, chosen) = (cnt + b.count, Some(b));
            if cnt >= rank {
                break;
            }
        }
        let rem = rem_count(fwd && nan, it);
        let Some(mut b) = chosen else {
            let nr = nan && rank > 0.0;
            return (f64::NAN, if nr { NI::NanResult } else { NI::None });
        };
        cnt = cnt.min(self.count);
        if cnt < rank {
            return match nan {
                true => (f64::NAN, NI::NanResult),
                false => (b.upper, NI::None),
            };
        }
        let skewed = nan && (cnt + rem) < self.count;
        let ni = if skewed { NI::NanSkew } else { NI::None };
        if !self.is_custom() && b.lower < 0.0 && b.upper > 0.0 {
            let hn = !self.negative_buckets.is_empty();
            let hp = !self.positive_buckets.is_empty();
            clamp_zero_bucket(&mut b, hn, hp);
        } else if self.is_custom() {
            match (b.lower == f64::NEG_INFINITY, b.upper == f64::INFINITY) {
                (true, _) if b.upper <= 0.0 => return (b.upper, ni),
                (true, _) => b.lower = 0.0,
                (_, true) => return (b.lower, ni),
                _ => {}
            }
        }
        let prev = cnt - b.count;
        rank = if fwd { rank - prev } else { cnt - rank };
        let frac = rank / b.count;
        if self.is_custom() || (b.lower <= 0.0 && b.upper >= 0.0) {
            return (b.lower + (b.upper - b.lower) * frac, ni);
        }
        let (ll, lh) = (b.lower.abs().log2(), b.upper.abs().log2());
        if b.lower > 0.0 {
            ((ll + (lh - ll) * frac).exp2(), ni)
        } else {
            (-(lh + (ll - lh) * (1.0 - frac)).exp2(), ni)
        }
    }
    pub fn fraction(&self, lower: f64, upper: f64) -> (f64, bool) {
        if self.count == 0.0 || lower.is_nan() || upper.is_nan() {
            return (f64::NAN, false);
        } else if lower >= upper {
            return (0.0, false);
        }
        let hneg = !self.negative_buckets.is_empty();
        let hpos = !self.positive_buckets.is_empty();
        let (cust, nan) = (self.is_custom(), self.sum.is_nan());
        let (mut tr, mut cnt, mut rank) = (FractionTracker::new(lower, upper), 0.0, 0.0);
        let mut it = self.all_buckets().into_iter();
        for mut b in it.by_ref() {
            cnt += b.count;
            let zb = !cust && b.lower <= 0.0 && b.upper >= 0.0;
            if cust && b.lower == f64::NEG_INFINITY && b.upper > 0.0 {
                b.lower = 0.0;
            } else if zb {
                clamp_zero_bucket(&mut b, hneg, hpos);
            }
            let lin = cust || zb;
            let f = |v| match lin && b.lower == -f64::INFINITY {
                true => b.count,
                false => rank + b.count * bucket_fraction_below(&b, v, lin),
            };
            if tr.advance(b.lower, b.upper, rank, f) {
                break;
            }
            rank = cnt;
        }
        let rem = rem_count(nan, it);
        let tot = self.count.max(cnt);
        let v = if tot != 0.0 {
            tr.finish(cnt, tot)
        } else {
            f64::NAN
        };
        (v, nan && (cnt + rem) < self.count)
    }
}
fn rem_count(cond: bool, it: impl Iterator<Item = Bucket>) -> f64 {
    if cond { it.map(|b| b.count).sum() } else { 0.0 }
}
fn clamp_zero_bucket(b: &mut Bucket, has_neg: bool, has_pos: bool) {
    if !has_neg && has_pos {
        b.lower = 0.0;
    } else if !has_pos && has_neg {
        b.upper = 0.0;
    }
}
struct FractionTracker(f64, f64, Option<f64>, Option<f64>);
impl FractionTracker {
    fn new(lo: f64, hi: f64) -> Self {
        Self(lo, hi, None, None)
    }
    fn advance(&mut self, lb: f64, ub: f64, rank: f64, interp: impl Fn(f64) -> f64) -> bool {
        for (slot, bnd) in [(&mut self.2, self.0), (&mut self.3, self.1)] {
            if slot.is_none() {
                if lb >= bnd {
                    *slot = Some(rank);
                } else if ub > bnd {
                    *slot = Some(interp(bnd));
                }
            }
        }
        self.2.is_some() && self.3.is_some()
    }
    fn finish(self, cap: f64, total: f64) -> f64 {
        let f = |o: Option<f64>| o.map_or(cap, |r| if r > cap { cap } else { r });
        ((f(self.3) - f(self.2)) / total).clamp(0.0, 1.0)
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuantileNanInfo {
    None,
    NanResult,
    NanSkew,
}
#[derive(Clone, Copy, Debug)]
pub struct ClassicMonoFix {
    pub min_bucket: f64,
    pub max_bucket: f64,
    pub max_diff: f64,
}
pub struct HistAccumulator {
    acc: FloatHistogram,
    comp: HistComp,
    n: usize,
    is_avg: bool,
    incremental: bool,
    counter_reset_seen: bool,
    not_counter_reset_seen: bool,
    reconciled: bool,
}
impl HistAccumulator {
    pub fn new(first: FloatHistogram, is_avg: bool) -> Self {
        let (pl, nl) = (first.positive_buckets.len(), first.negative_buckets.len());
        let h = first.counter_reset_hint;
        let comp = HistComp {
            pos: vec![0.0; pl],
            neg: vec![0.0; nl],
            ..Default::default()
        };
        Self {
            acc: first,
            comp,
            n: 1,
            is_avg,
            incremental: false,
            counter_reset_seen: h == CounterResetHint::CounterReset,
            not_counter_reset_seen: h == CounterResetHint::NotCounterReset,
            reconciled: false,
        }
    }
    pub fn counter_reset_collision(&self) -> bool {
        self.counter_reset_seen && self.not_counter_reset_seen
    }
    pub fn reconciled(&self) -> bool {
        self.reconciled
    }
    pub(crate) fn retained_bytes(&self) -> usize {
        size_of::<Self>()
            + (self.acc.positive_buckets.len() + self.acc.negative_buckets.len()) * 16
            + (self.acc.positive_spans.len()
                + self.acc.negative_spans.len()
                + self.acc.custom_values.len())
                * 8
    }
    fn for_each_pair(&mut self, mut f: impl FnMut(&mut f64, &mut f64)) {
        let (a, c) = (&mut self.acc, &mut self.comp);
        f(&mut a.count, &mut c.cnt);
        f(&mut a.sum, &mut c.sum);
        f(&mut a.zero_count, &mut c.zero);
        let (pb, pc) = (&mut a.positive_buckets, &mut c.pos);
        pb.iter_mut().zip(pc).for_each(|(v, m)| f(v, m));
        let (nb, nc) = (&mut a.negative_buckets, &mut c.neg);
        nb.iter_mut().zip(nc).for_each(|(v, m)| f(v, m));
    }
    fn scale_all(&mut self, f: f64, div: bool) {
        let op = |x: &mut f64| if div { *x /= f } else { *x *= f };
        self.for_each_pair(|v, c| {
            op(v);
            op(c);
        });
    }
    pub fn add(&mut self, other: &FloatHistogram) -> Result<bool> {
        check_same_kind(&self.acc, other)?;
        let h = other.counter_reset_hint;
        self.counter_reset_seen |= h == CounterResetHint::CounterReset;
        self.not_counter_reset_seen |= h == CounterResetHint::NotCounterReset;
        self.acc.adjust_counter_reset(other);
        self.n += 1;
        let (nf, pn) = (self.n as f64, (self.n - 1) as f64);
        let mut owned = None;
        let (rhs, rec) = reconcile(&mut self.acc, Some(&mut self.comp), other, &mut owned);
        self.reconciled |= rec;
        if self.is_avg && !self.incremental && would_overflow_hist(&self.acc, rhs) {
            self.incremental = true;
            self.scale_all(pn, true);
        }
        let rhs_div = if self.incremental {
            self.scale_all(pn / nf, false);
            nf
        } else {
            1.0
        };
        combine_into(
            &mut self.acc,
            Some(&mut self.comp),
            rhs,
            rhs_div,
            true,
            false,
        );
        Ok(rec)
    }
    pub fn finish(mut self) -> FloatHistogram {
        let avg = self.is_avg && !self.incremental;
        let d = if avg { self.n as f64 } else { 1.0 };
        self.for_each_pair(|v, c| *v = if d == 1.0 { *v + *c } else { *v / d + *c / d });
        self.acc.compact();
        self.acc
    }
}
fn would_overflow_hist(a: &FH, b: &FH) -> bool {
    let ovf = |x: f64, y: f64| (x + y).is_infinite() && !y.is_infinite();
    if ovf(a.count, b.count) || ovf(a.sum, b.sum) || ovf(a.zero_count, b.zero_count) {
        return true;
    }
    let n = 1 + usize::from(!a.is_custom());
    for &pos in &[true, false][..n] {
        let ((sa, ba), (sb, bb)) = (a.side(pos), b.side(pos));
        if sa == sb && ba.len() == bb.len() {
            if ba.iter().zip(bb).any(|(&x, &y)| ovf(x, y)) {
                return true;
            }
            continue;
        }
        let (pa, pb, mut i, mut j) = (expand_spans(sa, ba), expand_spans(sb, bb), 0, 0);
        while i < pa.len() && j < pb.len() {
            match pa[i].0.cmp(&pb[j].0) {
                Ordering::Less => i += 1,
                Ordering::Greater => j += 1,
                Ordering::Equal => {
                    if ovf(pa[i].1, pb[j].1) {
                        return true;
                    }
                    (i, j) = (i + 1, j + 1);
                }
            }
        }
    }
    false
}
fn bucket_fraction_below(b: &Bucket, v: f64, linear: bool) -> f64 {
    if linear {
        (v - b.lower) / (b.upper - b.lower)
    } else if b.upper > 0.0 {
        (v.log2() - b.lower.log2()) / (b.upper.log2() - b.lower.log2())
    } else {
        ((-b.lower).log2() - (-v).log2()) / ((-b.lower).log2() - (-b.upper).log2())
    }
}
fn trim_single_bucket(b: &Bucket, rhs: f64, up: bool, pos: bool, lin: bool) -> (f64, f64) {
    if if up { b.upper <= rhs } else { b.lower >= rhs } {
        return (b.count, compute_midpoint(b.lower, b.upper, pos, lin));
    } else if if up { b.lower >= rhs } else { b.upper <= rhs } {
        return (0.0, 0.0);
    }
    if b.lower.is_infinite() || b.upper.is_infinite() {
        let zinf = |x: f64| if x.is_infinite() { 0.0 } else { x };
        let (u, c) = (b.upper, b.count);
        return match (b.lower == f64::NEG_INFINITY, up) {
            (true, true) if rhs >= u => (c, 0.0),
            (true, true) if rhs > 0.0 && u > 0.0 && u.is_finite() => (c * rhs / u, rhs * 0.5),
            (true, true) if u <= 0.0 => (c, rhs),
            (true, true) => (0.0, zinf(u)),
            (true, false) if rhs <= b.lower => (c, 0.0),
            (true, false) if rhs >= 0.0 && u > rhs && u.is_finite() => {
                (c * (1.0 - rhs / u), (rhs + u) * 0.5)
            }
            (true, false) => (0.0, zinf(u)),
            (false, false) if rhs >= b.lower => (c, rhs),
            (false, _) => (0.0, zinf(b.lower)),
        };
    }
    let under = b.count * bucket_fraction_below(b, rhs, lin);
    if up {
        (under, compute_midpoint(b.lower, rhs, pos, lin))
    } else {
        (b.count - under, compute_midpoint(rhs, b.upper, pos, lin))
    }
}
fn compute_midpoint(lo: f64, hi: f64, is_pos: bool, is_lin: bool) -> f64 {
    match (lo.is_infinite(), hi.is_infinite(), is_lin) {
        (true, true, _) => 0.0,
        (true, false, _) if hi > 0.0 => hi * 0.5,
        (true, false, _) => hi,
        (false, true, _) => lo,
        (_, _, true) => (lo + hi) * 0.5,
        _ => {
            let g = lo.abs().sqrt() * hi.abs().sqrt();
            if is_pos { g } else { -g }
        }
    }
}
fn side_decreased(prev: &[(i32, f64)], curr: &[(i32, f64)]) -> bool {
    let mut j = 0;
    for &(pi, pc) in prev {
        if pc <= 0.0 {
            continue;
        }
        while j < curr.len() && curr[j].0 < pi {
            j += 1;
        }
        if j >= curr.len() || curr[j].0 != pi || curr[j].1 < pc {
            return true;
        }
    }
    false
}
fn intersect_custom_bounds(a: &[f64], b: &[f64]) -> Vec<f64> {
    let (mut res, mut i, mut j) = (Vec::new(), 0, 0);
    while i < a.len() && j < b.len() {
        match a[i].total_cmp(&b[j]) {
            Ordering::Equal => {
                res.push(a[i]);
                (i, j) = (i + 1, j + 1);
            }
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
        }
    }
    res
}
fn project_custom(h: &FH, comps: &[f64], inter: &[f64]) -> (Vec<f64>, Vec<f64>) {
    let n = inter.len() + 1;
    let (mut tgt, mut tgt_c, mut idx) = (vec![0.0; n], vec![0.0; n], 0);
    let exp = expand_spans(&h.positive_spans, &h.positive_buckets);
    for (k, (raw, val)) in exp.into_iter().enumerate() {
        let Ok(src) = usize::try_from(raw) else {
            continue;
        };
        let mut ti = n - 1;
        if let Some(&sb) = h.custom_values.get(src) {
            if idx > 0 && inter.get(idx - 1).is_some_and(|&p| p >= sb) {
                idx = inter.partition_point(|&b| b < sb);
            }
            while idx < inter.len() && inter[idx] < sb {
                idx += 1;
            }
            if idx < inter.len() {
                ti = idx;
            }
        }
        let c = comps.get(k).copied().unwrap_or(0.0);
        acc_add(&mut tgt[ti], Some(&mut tgt_c[ti]), val, c);
    }
    (tgt, tgt_c)
}
fn prepare_classic_buckets(bs: &mut Vec<(f64, f64)>, tol: bool) -> Option<Option<ClassicMonoFix>> {
    bs.sort_by(|a, b| a.0.total_cmp(&b.0));
    if !bs.last().is_some_and(|&(u, _)| u == f64::INFINITY) {
        return None;
    }
    let mut w = 0usize;
    for r in 1..bs.len() {
        if bs[r].0 == bs[w].0 {
            bs[w].1 += bs[r].1;
        } else {
            w += 1;
            bs[w] = bs[r];
        }
    }
    bs.truncate(w + 1);
    let (mut forced, mut min_b, mut max_b, mut max_d) =
        (false, f64::INFINITY, -f64::INFINITY, 0.0f64);
    let mut prev = bs[0].1;
    for b in bs.iter_mut().skip(1) {
        let curr = b.1;
        if curr == prev {
            continue;
        }
        let diff = (prev - curr).abs();
        let tiny = prev == 0.0 || curr == 0.0 || diff < f64::MIN_POSITIVE;
        let denom = (prev.abs() + curr.abs()).min(f64::MAX);
        let almost =
            tol && ((tiny && diff < 1e-12 * f64::MIN_POSITIVE) || (!tiny && diff / denom < 1e-12));
        if almost {
            b.1 = prev;
        } else if curr < prev {
            (b.1, forced) = (prev, true);
            (min_b, max_b, max_d) = (min_b.min(b.0), max_b.max(b.0), max_d.max(prev - curr));
        } else {
            prev = curr;
        }
    }
    Some(forced.then_some(ClassicMonoFix {
        min_bucket: min_b,
        max_bucket: max_b,
        max_diff: max_d,
    }))
}
pub fn classic_bucket_fraction(lower: f64, upper: f64, bs: &mut Vec<(f64, f64)>) -> f64 {
    if prepare_classic_buckets(bs, false).is_none() {
        return f64::NAN;
    }
    let cnt = bs.last().map_or(0.0, |b| b.1);
    if cnt == 0.0 || cnt.is_nan() || lower.is_nan() || upper.is_nan() {
        return f64::NAN;
    } else if lower >= upper {
        return 0.0;
    }
    let mut lb = if bs[0].0 <= 0.0 { -f64::INFINITY } else { 0.0 };
    let (mut rank, mut tr) = (0.0, FractionTracker::new(lower, upper));
    for &(ub, bc) in bs.iter() {
        let f = |v| match lb == -f64::INFINITY {
            true => bc,
            false => rank + (bc - rank) * (v - lb) / (ub - lb),
        };
        if tr.advance(lb, ub, rank, f) {
            break;
        }
        (lb, rank) = (ub, bc);
    }
    tr.finish(cnt, cnt)
}
pub fn classic_bucket_quantile(q: f64, bs: &mut Vec<(f64, f64)>) -> (f64, Option<ClassicMonoFix>) {
    match q {
        q if q.is_nan() => return (f64::NAN, None),
        q if q < 0.0 => return (f64::NEG_INFINITY, None),
        q if q > 1.0 => return (f64::INFINITY, None),
        _ => {}
    }
    let Some(fix) = prepare_classic_buckets(bs, true) else {
        return (f64::NAN, None);
    };
    let tot = bs.last().map_or(0.0, |b| b.1);
    if bs.len() < 2 || tot.is_nan() || tot <= 0.0 || bs.iter().any(|b| b.1.is_nan()) {
        return (f64::NAN, fix);
    }
    let rank = q * tot;
    let b = bs.partition_point(|x| x.1 < rank);
    if b == bs.len() - 1 {
        return (bs[bs.len() - 2].0, fix);
    } else if b == 0 && bs[0].0 <= 0.0 {
        return (bs[0].0, fix);
    }
    let (lo, prev) = if b > 0 { bs[b - 1] } else { (0.0, 0.0) };
    let (hi, cnt) = (bs[b].0, bs[b].1 - prev);
    let f = (rank - prev) / cnt;
    (if cnt == 0.0 { lo } else { lo + (hi - lo) * f }, fix)
}

#[cfg(test)]
mod p1_5_tests {
    use super::*;

    #[allow(clippy::too_many_arguments)]
    fn make_exp(
        schema: i32,
        zt: f64,
        zc: f64,
        cnt: f64,
        sum: f64,
        ps: Vec<(i32, u32)>,
        pb: Vec<f64>,
        ns: Vec<(i32, u32)>,
        nb: Vec<f64>,
    ) -> FloatHistogram {
        FloatHistogram {
            counter_reset_hint: CounterResetHint::NotCounterReset,
            schema,
            zero_threshold: zt,
            zero_count: zc,
            count: cnt,
            sum,
            positive_spans: ps.into_iter().map(|(o, l)| span(o, l)).collect(),
            positive_buckets: pb,
            negative_spans: ns.into_iter().map(|(o, l)| span(o, l)).collect(),
            negative_buckets: nb,
            custom_values: Vec::new(),
        }
    }

    #[test]
    fn scaled_diff_matches_sub_then_mul_bit_for_bit() {
        let cases = [
            // Normal positive + negative diff with zero bucket in the middle
            (
                make_exp(
                    3,
                    1e-6,
                    10.0,
                    100.0,
                    250.5,
                    vec![(0, 4)],
                    vec![5.0, 12.0, 20.0, 30.0],
                    vec![(1, 2)],
                    vec![3.0, 7.0],
                ),
                make_exp(
                    3,
                    1e-6,
                    4.0,
                    40.0,
                    90.25,
                    vec![(0, 4)],
                    vec![5.0, 8.0, 20.0, 10.0],
                    vec![(1, 2)],
                    vec![3.0, 2.0],
                ),
                1.0 / 300.0,
            ),
            // Negative zero and NaN sum preservation
            (
                make_exp(
                    2,
                    1e-9,
                    -0.0,
                    15.0,
                    f64::NAN,
                    vec![(-2, 3)],
                    vec![4.0, 6.0, 5.0],
                    vec![],
                    vec![],
                ),
                make_exp(
                    2,
                    1e-9,
                    0.0,
                    5.0,
                    1.0,
                    vec![(-2, 3)],
                    vec![1.0, 6.0, 2.0],
                    vec![],
                    vec![],
                ),
                0.25,
            ),
            // Custom buckets with exact matching bounds
            (
                FloatHistogram {
                    counter_reset_hint: CounterResetHint::NotCounterReset,
                    schema: CUSTOM_BUCKETS_SCHEMA,
                    zero_threshold: 0.0,
                    zero_count: 0.0,
                    count: 50.0,
                    sum: 120.0,
                    positive_spans: vec![span(0, 3)],
                    positive_buckets: vec![10.0, 20.0, 20.0],
                    negative_spans: vec![],
                    negative_buckets: vec![],
                    custom_values: vec![0.1, 0.5],
                },
                FloatHistogram {
                    counter_reset_hint: CounterResetHint::NotCounterReset,
                    schema: CUSTOM_BUCKETS_SCHEMA,
                    zero_threshold: 0.0,
                    zero_count: 0.0,
                    count: 20.0,
                    sum: 45.0,
                    positive_spans: vec![span(0, 3)],
                    positive_buckets: vec![10.0, 5.0, 5.0],
                    negative_spans: vec![],
                    negative_buckets: vec![],
                    custom_values: vec![0.1, 0.5],
                },
                1.2,
            ),
        ];
        for (lhs, rhs, factor) in cases {
            let fast = FloatHistogram::scaled_diff(&lhs, &rhs, factor).expect("fast path");
            let mut slow = lhs.clone();
            slow.sub(&rhs).unwrap();
            slow.mul(factor);
            slow.counter_reset_hint = CounterResetHint::GaugeType;
            assert_eq!(fast.schema, slow.schema);
            assert_eq!(fast.count.to_bits(), slow.count.to_bits());
            assert_eq!(fast.sum.to_bits(), slow.sum.to_bits());
            assert_eq!(fast.zero_count.to_bits(), slow.zero_count.to_bits());
            assert_eq!(fast.positive_spans, slow.positive_spans);
            assert_eq!(fast.negative_spans, slow.negative_spans);
            assert_eq!(
                fast.positive_buckets
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>(),
                slow.positive_buckets
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>()
            );
            assert_eq!(
                fast.negative_buckets
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>(),
                slow.negative_buckets
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>()
            );
        }
    }

    #[test]
    fn hist_accumulator_subset_and_uncompacted_fast_paths_match_reference() {
        // First histogram has full contiguous span [0..6), subsequent ones have strict subsets
        // with gaps (simulating rate() dropping empty buckets), plus cancellation to zero.
        let h0 = make_exp(
            3,
            1e-6,
            1.0,
            21.0,
            42.0,
            vec![(0, 6)],
            vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0],
            vec![],
            vec![],
        );
        let h1 = make_exp(
            3,
            1e-6,
            2.0,
            9.0,
            18.0,
            vec![(0, 2), (2, 2)],
            vec![0.5, 1.5, 3.5, 3.5],
            vec![],
            vec![],
        );
        let h2 = make_exp(
            3,
            1e-6,
            0.0,
            -2.0,
            -4.0,
            vec![(1, 1)],
            vec![-3.5], // cancels bucket 1 back to 0.0!
            vec![],
            vec![],
        );
        let h3 = make_exp(
            3,
            1e-6,
            0.5,
            10.0,
            20.0,
            vec![(0, 6)],
            vec![0.25, 0.0, 1.25, 2.25, 3.25, 3.0],
            vec![],
            vec![],
        );

        let mut acc = HistAccumulator::new(h0.clone(), false);
        acc.add(&h1).unwrap();
        acc.add(&h2).unwrap();
        acc.add(&h3).unwrap();
        let got = acc.finish();

        // Compare against expanded per-bucket reference with exact Kahan summation.
        let mut ref_buckets = [0.0f64; 6];
        let mut ref_comp = [0.0f64; 6];
        for h in [&h0, &h1, &h2, &h3] {
            for (idx, v) in expand_spans(&h.positive_spans, &h.positive_buckets) {
                kahan_add(
                    &mut ref_buckets[idx as usize],
                    &mut ref_comp[idx as usize],
                    v,
                );
            }
        }
        let expected: Vec<(i32, f64)> = ref_buckets
            .iter()
            .zip(&ref_comp)
            .enumerate()
            .map(|(i, (&s, &c))| (i as i32, s + c))
            .filter(|&(_, v)| v != 0.0)
            .collect();
        let (exp_sp, exp_bk) = pairs_to_spans(&expected);
        assert_eq!(got.positive_spans, exp_sp);
        assert_eq!(
            got.positive_buckets
                .iter()
                .map(|v| v.to_bits())
                .collect::<Vec<_>>(),
            exp_bk.iter().map(|v| v.to_bits()).collect::<Vec<_>>()
        );
        assert_eq!(got.count, 38.0);
        assert_eq!(got.sum, 76.0);
        assert_eq!(got.zero_count, 3.5);
    }
}

#[cfg(test)]
mod kahan_combine_tests {
    use super::*;
    use std::collections::BTreeMap;

    fn sp(v: &[(i32, u32)]) -> Vec<BucketSpan> {
        v.iter()
            .map(|&(offset, length)| BucketSpan { offset, length })
            .collect()
    }
    fn hist(pos: (&[(i32, u32)], Vec<f64>), neg: (&[(i32, u32)], Vec<f64>)) -> FH {
        FH {
            count: 10.0,
            sum: 3.0,
            positive_spans: sp(pos.0),
            positive_buckets: pos.1,
            negative_spans: sp(neg.0),
            negative_buckets: neg.1,
            ..Default::default()
        }
    }
    fn vals(n: usize, f: impl Fn(usize) -> f64) -> Vec<f64> {
        (0..n).map(f).collect()
    }
    type Model = BTreeMap<i32, (f64, f64)>;
    fn model_of(h: &FH, pos: bool) -> Model {
        let (s, b) = h.side(pos);
        expand_spans(s, b)
            .into_iter()
            .map(|(i, v)| (i, (v, 0.0)))
            .collect()
    }
    fn bits(v: impl IntoIterator<Item = (i32, f64)>) -> Vec<(i32, u64)> {
        v.into_iter().map(|(i, x)| (i, x.to_bits())).collect()
    }

    type SpanSpec = Vec<(i32, u32)>;

    /// `(a spans, b spans)` exercising the same-spans, single-span superset (with an
    /// out-of-range zero-length span), and general merge paths.
    fn layouts() -> Vec<(SpanSpec, SpanSpec)> {
        vec![
            (vec![(-3, 40)], vec![(-3, 40)]),
            (vec![(-3, 3)], vec![(-3, 3)]),
            (vec![(-3, 40)], vec![(-50, 0), (52, 10), (0, 0), (5, 12)]),
            (vec![(-3, 40)], vec![(0, 1), (30, 2)]),
            (vec![(0, 5), (3, 20)], vec![(-10, 5), (50, 3)]),
            (vec![(0, 5), (3, 20)], vec![(0, 5), (3, 20)]),
        ]
    }
    fn blen(s: &[(i32, u32)]) -> usize {
        s.iter().map(|&(_, l)| l as usize).sum()
    }

    #[test]
    fn hist_add_sub_match_scalar_model_and_compact_zeros() {
        for (la, lb) in layouts() {
            let (na, nb) = (blen(&la), blen(&lb));
            let a = hist(
                (&la, vals(na, |i| [1e16, 3.0, 0.5, -2.0, 7.25][i % 5])),
                (&la, vals(na, |i| i as f64 + 0.25)),
            );
            // Chosen so some buckets cancel to exactly zero (compaction) under both add and sub.
            let b = hist(
                (&lb, vals(nb, |i| [-1e16, -3.0, 0.5, 2.0, 1.0][i % 5])),
                (
                    &lb,
                    vals(nb, |i| if i % 3 == 0 { 0.25 } else { -(i as f64) }),
                ),
            );
            for sign in [1.0, -1.0] {
                let mut got = a.clone();
                if sign > 0.0 {
                    got.add(&b).unwrap();
                } else {
                    got.sub(&b).unwrap();
                }
                for pos in [true, false] {
                    let mut m = model_of(&a, pos);
                    let (bs, bb) = b.side(pos);
                    for (i, x) in expand_spans(bs, bb) {
                        m.entry(i).or_insert((0.0, 0.0));
                        let e = m.get_mut(&i).unwrap();
                        if model_of(&a, pos).contains_key(&i) {
                            e.0 += sign * x;
                        } else {
                            e.0 = sign * x;
                        }
                    }
                    let want = bits(
                        m.into_iter()
                            .filter(|(_, (v, _))| *v != 0.0)
                            .map(|(i, (v, _))| (i, v)),
                    );
                    let (gs, gb) = got.side(pos);
                    let got_b = expand_spans(gs, gb);
                    assert!(
                        got_b.iter().all(|&(_, v)| v != 0.0),
                        "{la:?} {lb:?} zero kept"
                    );
                    assert_eq!(bits(got_b), want, "{la:?} {lb:?} sign={sign} pos={pos}");
                }
            }
        }
    }

    #[test]
    fn hist_accumulator_sum_avg_kahan_match_scalar_model() {
        for (la, lb) in layouts() {
            let (na, nb) = (blen(&la), blen(&lb));
            let hs = [
                hist((&la, vals(na, |_| 1e16)), (&la, vals(na, |i| i as f64))),
                hist((&lb, vals(nb, |_| 1.0)), (&lb, vals(nb, |i| -(i as f64)))),
                hist(
                    (&la, vals(na, |_| -1e16)),
                    (&la, vals(na, |i| 0.1 * i as f64)),
                ),
                hist(
                    (&lb, vals(nb, |i| if i % 2 == 0 { -1.0 } else { 3.0 })),
                    (&lb, vals(nb, |_| -0.0)),
                ),
            ];
            for is_avg in [false, true] {
                let mut acc = HistAccumulator::new(hs[0].clone(), is_avg);
                for h in &hs[1..] {
                    acc.add(h).unwrap();
                }
                let got = acc.finish();
                for pos in [true, false] {
                    let mut m = model_of(&hs[0], pos);
                    for h in &hs[1..] {
                        let (s, b) = h.side(pos);
                        for (i, x) in expand_spans(s, b) {
                            match m.get_mut(&i) {
                                Some((v, c)) => kahan_add(v, c, x),
                                None => {
                                    m.insert(i, (x, 0.0));
                                }
                            }
                        }
                    }
                    let n = if is_avg { hs.len() as f64 } else { 1.0 };
                    let want = bits(
                        m.into_iter()
                            .map(|(i, (v, c))| (i, if n == 1.0 { v + c } else { v / n + c / n }))
                            .filter(|&(_, v)| v != 0.0),
                    );
                    let (gs, gb) = got.side(pos);
                    assert_eq!(
                        bits(expand_spans(gs, gb)),
                        want,
                        "{la:?} {lb:?} avg={is_avg} pos={pos}"
                    );
                }
            }
        }
        // Neumaier compensation recovers the `1.0` lost by naive summation.
        let l = [(0, 24u32)];
        let mut acc = HistAccumulator::new(hist((&l, vec![1e16; 24]), (&[], vec![])), false);
        acc.add(&hist((&l, vec![1.0; 24]), (&[], vec![]))).unwrap();
        acc.add(&hist((&l, vec![-1e16; 24]), (&[], vec![])))
            .unwrap();
        let got = acc.finish();
        assert_eq!(got.positive_buckets, vec![1.0; 24]);
    }
}
