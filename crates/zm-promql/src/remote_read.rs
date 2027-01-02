//! Pure-Rust Prometheus Remote Read (`SAMPLES` + Snappy & `STREAMED_XOR_CHUNKS`).
use crate::{
    histogram::{BucketSpan, FloatHistogram, PbCount, PbHistogram, PbSpan, PbZeroCount},
    matcher::{CompiledSelector, MatchOp, Matcher},
    options::SAMPLE_LIMIT,
    rbac::{RbacMatcher, enforce_selector_matchers},
    value::{FPoint, HPoint, Queryable, SelectedSeries},
};
use bytes::{Bytes, BytesMut};
use prost::Message;

#[derive(Clone, PartialEq, Message)]
struct ReadRequest {
    #[prost(message, repeated, tag = "1")]
    queries: Vec<ReadQuery>,
    #[prost(int32, repeated, tag = "2")]
    accepted_response_types: Vec<i32>,
}
#[derive(Clone, PartialEq, Message)]
struct ReadQuery {
    #[prost(int64, tag = "1")]
    start_timestamp_ms: i64,
    #[prost(int64, tag = "2")]
    end_timestamp_ms: i64,
    #[prost(message, repeated, tag = "3")]
    matchers: Vec<LabelMatcher>,
}
#[derive(Clone, PartialEq, Message)]
struct LabelMatcher {
    #[prost(int32, tag = "1")]
    r#type: i32,
    #[prost(string, tag = "2")]
    name: String,
    #[prost(string, tag = "3")]
    value: String,
}
#[derive(Clone, PartialEq, Message)]
struct ReadResponse {
    #[prost(message, repeated, tag = "1")]
    results: Vec<QueryResult>,
}
#[derive(Clone, PartialEq, Message)]
struct QueryResult {
    #[prost(message, repeated, tag = "1")]
    timeseries: Vec<TimeSeries>,
}
#[derive(Clone, PartialEq, Message)]
struct TimeSeries {
    #[prost(message, repeated, tag = "1")]
    l: Vec<PbLabel>,
    #[prost(message, repeated, tag = "2")]
    s: Vec<PbSample>,
    #[prost(message, repeated, tag = "4")]
    h: Vec<PbHistogram>,
}
#[derive(Clone, PartialEq, Message)]
struct PbLabel {
    #[prost(string, tag = "1")]
    k: String,
    #[prost(string, tag = "2")]
    v: String,
}
#[derive(Clone, PartialEq, Message)]
struct PbSample {
    #[prost(double, tag = "1")]
    v: f64,
    #[prost(int64, tag = "2")]
    t: i64,
}
#[derive(Clone, PartialEq, Message)]
struct ChunkedReadResponse {
    #[prost(message, repeated, tag = "1")]
    s: Vec<ChunkedSeries>,
    #[prost(int64, tag = "2")]
    q: i64,
}
#[derive(Clone, PartialEq, Message)]
struct ChunkedSeries {
    #[prost(message, repeated, tag = "1")]
    l: Vec<PbLabel>,
    #[prost(message, repeated, tag = "2")]
    c: Vec<PbChunk>,
}
#[derive(Clone, PartialEq, Message)]
struct PbChunk {
    #[prost(int64, tag = "1")]
    lo: i64,
    #[prost(int64, tag = "2")]
    hi: i64,
    #[prost(int32, tag = "3")]
    ty: i32,
    #[prost(bytes = "vec", tag = "4")]
    d: Vec<u8>,
}
pub enum RemoteReadStatus {
    Samples(Vec<u8>),
    Streamed { frames: Vec<Bytes>, bytes: usize },
    BadRequest,
    Quota,
    Unavailable,
}
fn read_varint(data: &[u8]) -> Option<(u64, &[u8])> {
    let (mut val, mut shift) = (0u64, 0u32);
    for (i, &b) in data.iter().enumerate() {
        if shift >= 64 {
            return None;
        }
        val |= u64::from(b & 0x7f) << shift;
        if b < 0x80 {
            return Some((val, &data[i + 1..]));
        }
        shift += 7;
    }
    None
}
fn check_field_budget(mut data: &[u8], top: bool, budget: &mut i32) -> Option<()> {
    let mut queries = 0;
    while !data.is_empty() {
        let (tag, rest) = read_varint(data)?;
        data = match tag & 7 {
            0 => read_varint(rest)?.1,
            1 => rest.get(8..)?,
            5 => rest.get(4..)?,
            2 => {
                let (len, r) = read_varint(rest)?;
                let (inner, tail) = r.split_at_checked(len as usize)?;
                if top && (tag >> 3) == 1 {
                    queries += 1;
                    (queries <= 1024).then_some(())?;
                    check_field_budget(inner, false, budget)?;
                } else if !top && (tag >> 3) == 3 {
                    *budget -= 1;
                    (*budget >= 0).then_some(())?;
                }
                tail
            }
            _ => return None,
        };
    }
    Some(())
}
fn pb_labels(s: &SelectedSeries) -> Vec<PbLabel> {
    let mut out = Vec::with_capacity(s.metric.0.len());
    for (k, v) in s.metric.iter() {
        let (k, v) = (k.into(), v.into());
        out.push(PbLabel { k, v });
    }
    out
}
pub fn execute_remote_read(
    db: &dyn Queryable,
    raw_request: &[u8],
    max_span: u64,
    max_points: u64,
    max_series: u64,
    output_limit: usize,
) -> RemoteReadStatus {
    execute_remote_read_scoped(
        db,
        raw_request,
        max_span,
        max_points,
        max_series,
        output_limit,
        None,
    )
}

pub fn execute_remote_read_scoped(
    db: &dyn Queryable,
    raw_request: &[u8],
    max_span: u64,
    max_points: u64,
    max_series: u64,
    output_limit: usize,
    rbac_scopes: Option<&[Vec<RbacMatcher>]>,
) -> RemoteReadStatus {
    use RemoteReadStatus as S;
    let run = || -> Result<S, S> {
        check_field_budget(raw_request, true, &mut 65536).ok_or(S::BadRequest)?;
        let req = ReadRequest::decode(raw_request).map_err(|_| S::BadRequest)?;
        let rt = &req.accepted_response_types;
        let ok = |t: &i32| *t == 0 || *t == 1;
        let streamed = !rt.is_empty() && *rt.iter().find(|t| ok(t)).ok_or(S::BadRequest)? == 1;
        let (mut samples_tot, mut series_tot, mut est_bytes) = (0u64, 0u64, 0usize);
        let (mut results, mut frames) = (Vec::new(), Vec::new());
        let (mut pending, mut bytes) = (BytesMut::new(), 0usize);
        let mut emit = |data: &[u8]| -> bool {
            if data.len() > output_limit.saturating_sub(bytes) {
                return false;
            }
            bytes += data.len();
            if data.len() >= 64 << 10 {
                if !pending.is_empty() {
                    frames.push(pending.split().freeze());
                }
                frames.push(Bytes::copy_from_slice(data));
            } else {
                pending.extend_from_slice(data);
                if pending.len() >= 64 << 10 {
                    frames.push(pending.split().freeze());
                }
            }
            true
        };
        let to_s = |p: &FPoint| PbSample { v: p.val, t: p.ts };
        for (qi, q) in req.queries.iter().enumerate() {
            let (t0, t1) = (q.start_timestamp_ms, q.end_timestamp_ms);
            if t0 > t1 {
                return Err(S::BadRequest);
            }
            if (t1 as u64).wrapping_sub(t0 as u64) > max_span {
                return Err(S::Quota);
            }
            let mut ms = Vec::with_capacity(q.matchers.len());
            for m in &q.matchers {
                let op = u8::try_from(m.r#type)
                    .ok()
                    .and_then(|v| MatchOp::from_u8(v).ok());
                let (Some(op), false) = (op, m.name.is_empty()) else {
                    return Err(S::BadRequest);
                };
                ms.push(Matcher::new(m.name.clone(), op, m.value.clone()));
            }
            let mut rows = match rbac_scopes {
                None => {
                    let sel = CompiledSelector::from_matchers(ms).map_err(|_| S::BadRequest)?;
                    db.select(t0, t1, &sel).map_err(|_| S::Unavailable)?
                }
                Some([]) => return Err(S::BadRequest),
                Some(scopes) if scopes.iter().any(Vec::is_empty) => {
                    let sel = CompiledSelector::from_matchers(ms).map_err(|_| S::BadRequest)?;
                    db.select(t0, t1, &sel).map_err(|_| S::Unavailable)?
                }
                Some(scopes) => {
                    let mut combined = Vec::new();
                    for scope in scopes {
                        let mut scoped = ms.clone();
                        enforce_selector_matchers(&mut scoped, scope);
                        let sel =
                            CompiledSelector::from_matchers(scoped).map_err(|_| S::BadRequest)?;
                        let part = db.select(t0, t1, &sel).map_err(|_| S::Unavailable)?;
                        combined.extend(part);
                    }
                    combined
                }
            };
            rows.sort_by(|a, b| a.metric.cmp(&b.metric));
            rows.dedup_by(|a, b| a.metric == b.metric);
            series_tot = series_tot.saturating_add(rows.len() as u64);
            for r in &rows {
                let mut hs = r.floats.len() as u64;
                for h in &r.histograms {
                    hs += h.hist.sample_size().max(1) as u64;
                }
                samples_tot = samples_tot.saturating_add(hs);
            }
            if samples_tot > (SAMPLE_LIMIT as u64).min(max_points) || series_tot > max_series {
                return Err(S::Quota);
            }
            if streamed {
                for s in &rows {
                    if db.is_cancelled() {
                        return Err(S::Unavailable);
                    }
                    let (lbls, mut batch, mut bsz) = (pb_labels(s), Vec::new(), 0usize);
                    let mut flush = |b: &mut Vec<PbChunk>| {
                        b.is_empty() || emit_frame(qi as i64, &lbls, std::mem::take(b), &mut emit)
                    };
                    for c in encode_series_chunks(s) {
                        let sz = c.d.len() + 32;
                        if !batch.is_empty() && bsz + sz > (1 << 20) {
                            if !flush(&mut batch) {
                                return Err(S::Quota);
                            }
                            bsz = 0;
                        }
                        (bsz, _) = (bsz + sz, batch.push(c));
                    }
                    if !flush(&mut batch) {
                        return Err(S::Quota);
                    }
                }
            } else {
                let mut timeseries = Vec::with_capacity(rows.len());
                for r in rows {
                    if db.is_cancelled() {
                        return Err(S::Unavailable);
                    }
                    let l = pb_labels(&r);
                    let s = r.floats.iter().map(to_s).collect();
                    let h = r.histograms.iter().map(hpoint_to_pb).collect();
                    let ts = TimeSeries { l, s, h };
                    est_bytes = est_bytes.saturating_add(ts.encoded_len());
                    if est_bytes > output_limit {
                        return Err(S::Quota);
                    }
                    timeseries.push(ts);
                }
                results.push(QueryResult { timeseries });
            }
        }
        if streamed {
            if !pending.is_empty() {
                frames.push(pending.split().freeze());
            }
            return Ok(S::Streamed { frames, bytes });
        }
        let resp = ReadResponse { results };
        (resp.encoded_len() <= output_limit)
            .then(|| S::Samples(resp.encode_to_vec()))
            .ok_or(S::Quota)
    };
    run().unwrap_or_else(|e| e)
}
fn hpoint_to_pb(hp: &HPoint) -> PbHistogram {
    let h = &hp.hist;
    let sp = |s: &[BucketSpan]| -> Vec<_> {
        let f = |x: &BucketSpan| {
            let (offset, length) = (x.offset, x.length);
            PbSpan { offset, length }
        };
        s.iter().map(f).collect()
    };
    PbHistogram {
        count: Some(PbCount::Float(h.count)),
        sum: h.sum,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: Some(PbZeroCount::Float(h.zero_count)),
        negative_spans: sp(&h.negative_spans),
        negative_counts: h.negative_buckets.clone(),
        positive_spans: sp(&h.positive_spans),
        positive_counts: h.positive_buckets.clone(),
        reset_hint: h.counter_reset_hint as i32,
        timestamp: hp.ts,
        custom_values: h.custom_values.clone(),
        ..Default::default()
    }
}
fn emit_frame(q: i64, l: &[PbLabel], c: Vec<PbChunk>, f: &mut impl FnMut(&[u8]) -> bool) -> bool {
    let cs = ChunkedSeries { l: l.to_vec(), c };
    let body = ChunkedReadResponse { s: vec![cs], q }.encode_to_vec();
    let (mut pfx, mut v) = (Vec::with_capacity(14), body.len() as u64);
    while v >= 0x80 {
        pfx.push((v as u8) | 0x80);
        v >>= 7;
    }
    pfx.push(v as u8);
    let mut crc = !0u32;
    for &b in &body {
        crc ^= u32::from(b);
        for _ in 0..8 {
            crc = (crc >> 1) ^ (0x82F6_3B78 & 0u32.wrapping_sub(crc & 1));
        }
    }
    pfx.extend_from_slice(&(!crc).to_be_bytes());
    f(&pfx) && f(&body)
}
struct FastBitWriter(Vec<u8>, u64, u32);
impl FastBitWriter {
    fn with_header(hdr: &[u8], cap: usize) -> Self {
        let mut buf = Vec::with_capacity(cap.max(hdr.len()));
        buf.extend_from_slice(hdr);
        Self(buf, 0, 0)
    }
    fn write_zero_bit(&mut self) {
        self.2 += 1;
        if self.2 == 64 {
            self.0.extend_from_slice(&self.1.to_be_bytes());
            (self.1, self.2) = (0, 0);
        }
    }
    fn write_bits(&mut self, val: u64, k: u32) {
        let m = val & (u64::MAX >> (64 - k));
        let rem = 64 - self.2;
        if k < rem {
            self.1 |= m << (rem - k);
            self.2 += k;
        } else {
            let sh = k - rem;
            self.0
                .extend_from_slice(&(self.1 | (m >> sh)).to_be_bytes());
            let n = 64 - sh;
            (self.1, self.2) = if sh == 0 { (0, 0) } else { (m << n, sh) };
        }
    }
    fn write_uvarint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.write_bits((v & 0x7f) | 0x80, 8);
            v >>= 7;
        }
        self.write_bits(v, 8);
    }
    fn write_varint(&mut self, v: i64) {
        let ux = (v as u64) << 1;
        self.write_uvarint(if v < 0 { !ux } else { ux });
    }
    fn write_xor(&mut self, nb: u64, cb: u64, ld: &mut u32, tr: &mut u32) {
        let d = nb ^ cb;
        if d == 0 {
            return self.write_zero_bit();
        }
        let (nl, nt) = (d.leading_zeros().min(31), d.trailing_zeros());
        if *ld != 0xff && nl >= *ld && nt >= *tr {
            self.write_bits(2, 2);
            self.write_bits(d >> *tr, 64 - *ld - *tr);
        } else {
            (*ld, *tr) = (nl, nt);
            let sig = 64 - nl - nt;
            self.write_bits(0x1800 | (u64::from(nl) << 6) | u64::from(sig & 63), 13);
            self.write_bits(d >> nt, sig);
        }
    }
    fn finish_bytes(mut self) -> Vec<u8> {
        let r = (self.2 as usize).div_ceil(8);
        if r > 0 {
            self.0.extend_from_slice(&self.1.to_be_bytes()[..r]);
        }
        self.0
    }
}
fn encode_xor_chunk(pts: &[(i64, f64)]) -> PbChunk {
    let mut b = FastBitWriter::with_header(&[0, 0], pts.len() * 10 + 16);
    let (mut tp, mut vp, mut td, mut ld, mut tr) = (0i64, 0u64, 0u64, 0xffu32, 0u32);
    for (idx, &(t, v)) in pts.iter().enumerate() {
        let vb = v.to_bits();
        if idx == 0 {
            b.write_varint(t);
            b.write_bits(vb, 64);
        } else {
            let cd = t.wrapping_sub(tp) as u64;
            if idx == 1 {
                b.write_uvarint(cd);
            } else {
                let dod = cd.wrapping_sub(td) as i64;
                let (u, w) = (dod as u64, |o: i64, m: u64| {
                    (dod.wrapping_add(o) as u64) <= m
                });
                match () {
                    _ if dod == 0 => b.write_zero_bit(),
                    _ if w(8191, 16383) => b.write_bits(0x8000 | (u & 0x3fff), 16),
                    _ if w(65535, 131071) => b.write_bits(0xc0000 | (u & 0x1ffff), 20),
                    _ if w(524287, 1048575) => b.write_bits(0xe00000 | (u & 0xfffff), 24),
                    _ => {
                        b.write_bits(0xf, 4);
                        b.write_bits(u, 64);
                    }
                }
            }
            b.write_xor(vb, vp, &mut ld, &mut tr);
            td = cd;
        }
        (tp, vp) = (t, vb);
    }
    let mut d = b.finish_bytes();
    d[0..2].copy_from_slice(&(pts.len() as u16).to_be_bytes());
    let lo = pts.first().map_or(0, |p| p.0);
    let hi = pts.last().map_or(0, |p| p.0);
    PbChunk { lo, hi, ty: 1, d }
}
fn put_varbit(b: &mut FastBitWriter, val: u64, signed: bool) {
    if val == 0 {
        return b.write_zero_bit();
    }
    for (i, &nb) in [3u32, 6, 9, 12, 18, 25, 56].iter().enumerate() {
        let (h, s) = (1i64 << (nb - 1), val as i64);
        if (signed && -(h - 1) <= s && s <= h) || (!signed && val < (1u64 << nb)) {
            b.write_bits((1u64 << (i + 2)) - 2, (i + 2) as u32);
            return b.write_bits(val, nb);
        }
    }
    b.write_bits(0xff, 8);
    b.write_bits(val, 64);
}
fn encode_float_histogram_chunk(hp: &HPoint) -> PbChunk {
    let flag = [0x00u8, 0x80, 0x40, 0xc0][hp.hist.counter_reset_hint as usize];
    let mut b = FastBitWriter::with_header(&[0, 1, flag], 128);
    let stale = FloatHistogram {
        sum: hp.hist.sum,
        ..Default::default()
    };
    let h = if hp.hist.is_stale() { &stale } else { &hp.hist };
    let bits = h.zero_threshold.to_bits();
    let (er, mant) = (((bits >> 52) & 0x7ff) as i32, bits & ((1 << 52) - 1));
    let exp = er - 1022;
    if h.zero_threshold == 0.0 {
        b.write_bits(0, 8);
    } else if (bits >> 63) == 0 && mant == 0 && er > 0 && er < 0x7ff && (-242..=11).contains(&exp) {
        b.write_bits((exp + 243) as u64, 8);
    } else {
        b.write_bits(255, 8);
        b.write_bits(bits, 64);
    }
    put_varbit(&mut b, i64::from(h.schema) as u64, true);
    for spans in [&h.positive_spans, &h.negative_spans] {
        put_varbit(&mut b, spans.len() as u64, false);
        for s in spans {
            put_varbit(&mut b, u64::from(s.length), false);
            put_varbit(&mut b, i64::from(s.offset) as u64, true);
        }
    }
    if h.is_custom() {
        put_varbit(&mut b, h.custom_values.len() as u64, false);
        for &v in &h.custom_values {
            b.write_zero_bit();
            b.write_bits(v.to_bits(), 64);
        }
    }
    put_varbit(&mut b, hp.ts as u64, true);
    let mut w64 = |xs: &[f64]| xs.iter().for_each(|v| b.write_bits(v.to_bits(), 64));
    w64(&[h.count, h.zero_count, h.sum]);
    w64(&h.positive_buckets);
    w64(&h.negative_buckets);
    let (lo, hi, ty, d) = (hp.ts, hp.ts, 3, b.finish_bytes());
    PbChunk { lo, hi, ty, d }
}
fn encode_series_chunks(s: &SelectedSeries) -> Vec<PbChunk> {
    let (mut chunks, mut fbuf, mut fi, mut hi) = (Vec::new(), Vec::new(), 0, 0);
    let (fs, hs) = (&s.floats, &s.histograms);
    let flush = |buf: &mut Vec<(i64, f64)>, out: &mut Vec<PbChunk>| {
        out.extend(buf.chunks(120).map(encode_xor_chunk));
        buf.clear();
    };
    while fi < fs.len() || hi < hs.len() {
        if fi < fs.len() && (hi >= hs.len() || fs[fi].ts <= hs[hi].ts) {
            fbuf.push((fs[fi].ts, fs[fi].val));
            fi += 1;
        } else {
            flush(&mut fbuf, &mut chunks);
            chunks.push(encode_float_histogram_chunk(&hs[hi]));
            hi += 1;
        }
    }
    flush(&mut fbuf, &mut chunks);
    chunks
}
