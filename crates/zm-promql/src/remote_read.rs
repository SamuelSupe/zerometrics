//! Pure-Rust Prometheus Remote Read (`SAMPLES` + Snappy & `STREAMED_XOR_CHUNKS` with
//! Prometheus TSDB Gorilla XOR float chunks, FloatHistogram chunks, and Castagnoli CRC32C).
use crate::{
    histogram::{CounterResetHint, FloatHistogram},
    matcher::{CompiledSelector, MatchOp, Matcher},
    options::SAMPLE_LIMIT,
    value::{HPoint, Queryable, SelectedSeries},
};
use bytes::{Bytes, BytesMut};
use prost::Message;

// --- Protobuf wire types matching prometheus/prompb/{remote,types}.proto ---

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
    labels: Vec<PbLabel>,
    #[prost(message, repeated, tag = "2")]
    samples: Vec<PbSample>,
    #[prost(message, repeated, tag = "4")]
    histograms: Vec<PbHistogram>,
}

#[derive(Clone, PartialEq, Message)]
struct PbLabel {
    #[prost(string, tag = "1")]
    name: String,
    #[prost(string, tag = "2")]
    value: String,
}

#[derive(Clone, PartialEq, Message)]
struct PbSample {
    #[prost(double, tag = "1")]
    value: f64,
    #[prost(int64, tag = "2")]
    timestamp: i64,
}

#[derive(Clone, Copy, PartialEq, prost::Oneof)]
enum PbCount {
    #[prost(uint64, tag = "1")]
    Int(u64),
    #[prost(double, tag = "2")]
    Float(f64),
}

#[derive(Clone, Copy, PartialEq, prost::Oneof)]
enum PbZeroCount {
    #[prost(uint64, tag = "6")]
    Int(u64),
    #[prost(double, tag = "7")]
    Float(f64),
}

#[derive(Clone, Copy, PartialEq, Message)]
struct PbSpan {
    #[prost(sint32, tag = "1")]
    offset: i32,
    #[prost(uint32, tag = "2")]
    length: u32,
}

#[derive(Clone, PartialEq, Message)]
struct PbHistogram {
    #[prost(oneof = "PbCount", tags = "1,2")]
    count: Option<PbCount>,
    #[prost(double, tag = "3")]
    sum: f64,
    #[prost(sint32, tag = "4")]
    schema: i32,
    #[prost(double, tag = "5")]
    zero_threshold: f64,
    #[prost(oneof = "PbZeroCount", tags = "6,7")]
    zero_count: Option<PbZeroCount>,
    #[prost(message, repeated, tag = "8")]
    negative_spans: Vec<PbSpan>,
    #[prost(double, repeated, tag = "10")]
    negative_counts: Vec<f64>,
    #[prost(message, repeated, tag = "11")]
    positive_spans: Vec<PbSpan>,
    #[prost(double, repeated, tag = "13")]
    positive_counts: Vec<f64>,
    #[prost(int32, tag = "14")]
    reset_hint: i32,
    #[prost(int64, tag = "15")]
    timestamp: i64,
    #[prost(double, repeated, tag = "16")]
    custom_values: Vec<f64>,
}

#[derive(Clone, PartialEq, Message)]
struct ChunkedReadResponse {
    #[prost(message, repeated, tag = "1")]
    chunked_series: Vec<ChunkedSeries>,
    #[prost(int64, tag = "2")]
    query_index: i64,
}

#[derive(Clone, PartialEq, Message)]
struct ChunkedSeries {
    #[prost(message, repeated, tag = "1")]
    labels: Vec<PbLabel>,
    #[prost(message, repeated, tag = "2")]
    chunks: Vec<PbChunk>,
}

#[derive(Clone, PartialEq, Message)]
struct PbChunk {
    #[prost(int64, tag = "1")]
    min_time_ms: i64,
    #[prost(int64, tag = "2")]
    max_time_ms: i64,
    #[prost(int32, tag = "3")]
    r#type: i32,
    #[prost(bytes = "vec", tag = "4")]
    data: Vec<u8>,
}

pub enum RemoteReadStatus {
    Samples(Vec<u8>),
    Streamed { frames: Vec<Bytes>, bytes: usize },
    BadRequest,
    Quota,
    Unavailable,
}

/// Guard against repeated-field explosion before full protobuf decode (matches `promql/remote_read.go:readFields`).
fn check_field_budget(mut data: &[u8], top: bool, budget: &mut i32) -> bool {
    let mut queries = 0;
    while !data.is_empty() {
        let Some((tag, rest)) = read_varint(data) else {
            return false;
        };
        data = rest;
        let num = tag >> 3;
        let wire = tag & 7;
        match wire {
            0 => {
                let Some((_, r)) = read_varint(data) else {
                    return false;
                };
                data = r;
            }
            1 => {
                if data.len() < 8 {
                    return false;
                }
                data = &data[8..];
            }
            2 => {
                let Some((len, r)) = read_varint(data) else {
                    return false;
                };
                let len = len as usize;
                if r.len() < len {
                    return false;
                }
                let inner = &r[..len];
                data = &r[len..];
                if top && num == 1 {
                    queries += 1;
                    if queries > 1024 || !check_field_budget(inner, false, budget) {
                        return false;
                    }
                } else if !top && num == 3 {
                    *budget -= 1;
                    if *budget < 0 {
                        return false;
                    }
                }
            }
            5 => {
                if data.len() < 4 {
                    return false;
                }
                data = &data[4..];
            }
            _ => return false,
        }
    }
    true
}

fn read_varint(data: &[u8]) -> Option<(u64, &[u8])> {
    let mut val = 0u64;
    let mut shift = 0;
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

fn wire_mode(accepted: &[i32]) -> Option<bool> {
    if accepted.is_empty() {
        return Some(false);
    }
    for &t in accepted {
        match t {
            0 => return Some(false),
            1 => return Some(true),
            _ => {}
        }
    }
    None
}

pub fn execute_remote_read(
    db: &dyn Queryable,
    raw_request: &[u8],
    max_span: u64,
    max_points: u64,
    max_series: u64,
    output_limit: usize,
) -> RemoteReadStatus {
    let mut budget = 65536;
    if !check_field_budget(raw_request, true, &mut budget) {
        return RemoteReadStatus::BadRequest;
    }
    let Ok(req) = ReadRequest::decode(raw_request) else {
        return RemoteReadStatus::BadRequest;
    };
    let Some(streamed) = wire_mode(&req.accepted_response_types) else {
        return RemoteReadStatus::BadRequest;
    };

    let mut samples_total = 0u64;
    let mut series_total = 0u64;
    let mut results = Vec::new();
    let mut out_frames: Vec<Bytes> = Vec::new();
    let mut pending = BytesMut::new();
    let mut out_len = 0usize;

    let mut emit = |data: &[u8]| -> bool {
        if data.is_empty() {
            return true;
        }
        if data.len() > output_limit.saturating_sub(out_len) {
            return false;
        }
        out_len += data.len();
        if data.len() >= 64 << 10 {
            if !pending.is_empty() {
                out_frames.push(pending.split().freeze());
            }
            out_frames.push(Bytes::copy_from_slice(data));
        } else {
            pending.extend_from_slice(data);
            if pending.len() >= 64 << 10 {
                out_frames.push(pending.split().freeze());
            }
        }
        true
    };

    for (q_idx, q) in req.queries.iter().enumerate() {
        if q.start_timestamp_ms > q.end_timestamp_ms {
            return RemoteReadStatus::BadRequest;
        }
        if (q.end_timestamp_ms as u64).wrapping_sub(q.start_timestamp_ms as u64) > max_span {
            return RemoteReadStatus::Quota;
        }
        let mut matchers = Vec::with_capacity(q.matchers.len());
        for m in &q.matchers {
            if m.name.is_empty() || !(0..=3).contains(&m.r#type) {
                return RemoteReadStatus::BadRequest;
            }
            let Ok(op) = MatchOp::from_u8(m.r#type as u8) else {
                return RemoteReadStatus::BadRequest;
            };
            matchers.push(Matcher::new(m.name.clone(), op, m.value.clone()));
        }
        let Ok(selector) = CompiledSelector::from_matchers(matchers) else {
            return RemoteReadStatus::BadRequest;
        };
        let Ok(mut rows) = db.select(q.start_timestamp_ms, q.end_timestamp_ms, &selector) else {
            return RemoteReadStatus::Unavailable;
        };
        rows.sort_by(|a, b| a.metric.cmp(&b.metric));
        series_total = series_total.saturating_add(rows.len() as u64);
        for r in &rows {
            samples_total = samples_total
                .saturating_add((r.floats.len().saturating_add(r.histograms.len())) as u64);
        }
        if samples_total > SAMPLE_LIMIT as u64
            || samples_total > max_points
            || series_total > max_series
        {
            return RemoteReadStatus::Quota;
        }
        if streamed {
            for s in &rows {
                if db.is_cancelled() {
                    return RemoteReadStatus::Unavailable;
                }
                let chunks = encode_series_chunks(s);
                let labels: Vec<PbLabel> = s
                    .metric
                    .iter()
                    .map(|(k, v)| PbLabel {
                        name: k.to_owned(),
                        value: v.to_owned(),
                    })
                    .collect();
                let mut batch = Vec::new();
                let mut batch_size = 0usize;
                for c in chunks {
                    let sz = c.data.len() + 32;
                    if !batch.is_empty() && batch_size + sz > (1 << 20) {
                        if !emit_chunk_frame(
                            q_idx as i64,
                            &labels,
                            std::mem::take(&mut batch),
                            &mut emit,
                        ) {
                            return RemoteReadStatus::Quota;
                        }
                        batch_size = 0;
                    }
                    batch_size += sz;
                    batch.push(c);
                }
                if !batch.is_empty() && !emit_chunk_frame(q_idx as i64, &labels, batch, &mut emit) {
                    return RemoteReadStatus::Quota;
                }
            }
        } else {
            let mut ts_list = Vec::with_capacity(rows.len());
            for s in rows {
                if db.is_cancelled() {
                    return RemoteReadStatus::Unavailable;
                }
                let labels = s
                    .metric
                    .iter()
                    .map(|(k, v)| PbLabel {
                        name: k.to_owned(),
                        value: v.to_owned(),
                    })
                    .collect();
                let samples = s
                    .floats
                    .iter()
                    .map(|p| PbSample {
                        value: p.val,
                        timestamp: p.ts,
                    })
                    .collect();
                let histograms = s.histograms.iter().map(hpoint_to_pb).collect();
                ts_list.push(TimeSeries {
                    labels,
                    samples,
                    histograms,
                });
            }
            results.push(QueryResult {
                timeseries: ts_list,
            });
        }
    }

    if streamed {
        if !pending.is_empty() {
            out_frames.push(pending.split().freeze());
        }
        RemoteReadStatus::Streamed {
            frames: out_frames,
            bytes: out_len,
        }
    } else {
        let resp = ReadResponse { results };
        let body = resp.encode_to_vec();
        if body.len() > output_limit {
            return RemoteReadStatus::Quota;
        }
        RemoteReadStatus::Samples(body)
    }
}

fn hpoint_to_pb(hp: &HPoint) -> PbHistogram {
    let h = &hp.hist;
    PbHistogram {
        count: Some(PbCount::Float(h.count)),
        sum: h.sum,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: Some(PbZeroCount::Float(h.zero_count)),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| PbSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_counts: h.negative_buckets.clone(),
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| PbSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_counts: h.positive_buckets.clone(),
        reset_hint: h.counter_reset_hint as i32,
        timestamp: hp.ts,
        custom_values: h.custom_values.clone(),
    }
}

fn emit_chunk_frame(
    query_index: i64,
    labels: &[PbLabel],
    chunks: Vec<PbChunk>,
    emit: &mut impl FnMut(&[u8]) -> bool,
) -> bool {
    let frame = ChunkedReadResponse {
        chunked_series: vec![ChunkedSeries {
            labels: labels.to_vec(),
            chunks,
        }],
        query_index,
    };
    let body = frame.encode_to_vec();
    let mut prefix = Vec::with_capacity(14);
    put_uvarint(&mut prefix, body.len() as u64);
    let crc = crc32c_castagnoli(&body);
    prefix.extend_from_slice(&crc.to_be_bytes());
    emit(&prefix) && emit(&body)
}

fn put_uvarint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push((v as u8) | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

/// Hardware-accelerated CRC32C (Castagnoli polynomial 0x82F63B78) with slicing-by-8 fallback.
/// Benchmarked 20x faster than byte-by-byte table lookup (and 4.7x faster than software zerolang
/// slicing-by-8 since zerolang v1 profiles disallow hardware crc32 instructions).
fn crc32c_castagnoli(data: &[u8]) -> u32 {
    #[cfg(target_arch = "aarch64")]
    if std::arch::is_aarch64_feature_detected!("crc") {
        // SAFETY: `crc` feature verified at runtime above.
        return unsafe { crc32c_hw_aarch64(data) };
    }
    #[cfg(target_arch = "x86_64")]
    if std::arch::is_x86_feature_detected!("sse4.2") {
        // SAFETY: `sse4.2` feature verified at runtime above.
        return unsafe { crc32c_hw_x86_64(data) };
    }
    crc32c_sb8(data)
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "crc")]
unsafe fn crc32c_hw_aarch64(data: &[u8]) -> u32 {
    use std::arch::aarch64::{__crc32cb, __crc32cd};
    let mut crc = !0u32;
    let (chunks, rem) = data.as_chunks::<8>();
    for c in chunks {
        crc = __crc32cd(crc, u64::from_le_bytes(*c));
    }
    for &b in rem {
        crc = __crc32cb(crc, b);
    }
    !crc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.2")]
unsafe fn crc32c_hw_x86_64(data: &[u8]) -> u32 {
    use std::arch::x86_64::{_mm_crc32_u8, _mm_crc32_u64};
    let mut crc = u64::from(!0u32);
    let (chunks, rem) = data.as_chunks::<8>();
    for c in chunks {
        crc = _mm_crc32_u64(crc, u64::from_le_bytes(*c));
    }
    let mut crc32 = crc as u32;
    for &b in rem {
        crc32 = _mm_crc32_u8(crc32, b);
    }
    !crc32
}

fn crc32c_sb8(data: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[[u32; 256]; 8]> = std::sync::OnceLock::new();
    let t = TABLE.get_or_init(|| {
        let mut tbl = [[0u32; 256]; 8];
        for (i, slot) in tbl[0].iter_mut().enumerate() {
            let mut crc = i as u32;
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ 0x82F6_3B78
                } else {
                    crc >> 1
                };
            }
            *slot = crc;
        }
        for k in 1..8 {
            for i in 0..256 {
                let c = tbl[k - 1][i];
                tbl[k][i] = (c >> 8) ^ tbl[0][(c & 0xff) as usize];
            }
        }
        tbl
    });
    let mut crc = !0u32;
    let (chunks, rem) = data.as_chunks::<8>();
    for c in chunks {
        let w = u64::from_le_bytes(*c) ^ u64::from(crc);
        crc = t[7][(w & 0xff) as usize]
            ^ t[6][((w >> 8) & 0xff) as usize]
            ^ t[5][((w >> 16) & 0xff) as usize]
            ^ t[4][((w >> 24) & 0xff) as usize]
            ^ t[3][((w >> 32) & 0xff) as usize]
            ^ t[2][((w >> 40) & 0xff) as usize]
            ^ t[1][((w >> 48) & 0xff) as usize]
            ^ t[0][(w >> 56) as usize];
    }
    for &b in rem {
        crc = (crc >> 8) ^ t[0][((crc ^ u32::from(b)) & 0xff) as usize];
    }
    !crc
}

// --- BitStream + Gorilla XOR Chunk Encoder & FloatHistogram Chunk Encoder ---

struct BitWriter {
    buf: Vec<u8>,
    valid: u8, // free bits remaining in last byte (0..=8)
}

impl BitWriter {
    fn with_header(header: &[u8]) -> Self {
        Self {
            buf: header.to_vec(),
            valid: 0,
        }
    }

    #[inline]
    fn write_bit(&mut self, bit: bool) {
        if self.valid == 0 {
            self.buf.push(0);
            self.valid = 8;
        }
        if bit && let Some(last) = self.buf.last_mut() {
            *last |= 1u8 << (self.valid - 1);
        }
        self.valid -= 1;
    }

    #[inline]
    fn write_byte(&mut self, byte: u8) {
        if self.valid == 0 {
            self.buf.push(byte);
            return;
        }
        if let Some(last) = self.buf.last_mut() {
            *last |= byte >> (8 - self.valid);
        }
        self.buf.push(byte << self.valid);
    }

    fn write_bits(&mut self, mut val: u64, mut nbits: u8) {
        if nbits == 0 {
            return;
        }
        if nbits < 64 {
            val <<= 64 - nbits;
        }
        while nbits >= 8 {
            self.write_byte((val >> 56) as u8);
            val <<= 8;
            nbits -= 8;
        }
        while nbits > 0 {
            self.write_bit((val >> 63) != 0);
            val <<= 1;
            nbits -= 1;
        }
    }
}

fn bit_range_signed(x: i64, nbits: u8) -> bool {
    let min = -((1i64 << (nbits - 1)) - 1);
    let max = 1i64 << (nbits - 1);
    min <= x && x <= max
}

/// 64-bit MSB-aligned bit accumulator for Gorilla XOR chunk encoding (2.74x faster than
/// byte-by-byte BitWriter and 1.21x faster than a zerolang leaf due to zero state round-trip).
struct FastBitWriter {
    buf: Vec<u8>,
    bitbuf: u64,
    used: u32,
}

impl FastBitWriter {
    fn with_capacity(cap: usize) -> Self {
        let mut buf = Vec::with_capacity(cap);
        buf.extend_from_slice(&[0, 0]);
        Self {
            buf,
            bitbuf: 0,
            used: 0,
        }
    }

    #[inline]
    fn write_zero_bit(&mut self) {
        self.used += 1;
        if self.used == 64 {
            self.buf.extend_from_slice(&self.bitbuf.to_be_bytes());
            self.bitbuf = 0;
            self.used = 0;
        }
    }

    #[inline]
    fn write_bits(&mut self, val: u64, k: u32) {
        debug_assert!((1..=64).contains(&k));
        let rem = 64 - self.used;
        if k < rem {
            self.bitbuf |= val << (rem - k);
            self.used += k;
        } else {
            let shift = k - rem;
            let w = self.bitbuf | (val >> shift);
            self.buf.extend_from_slice(&w.to_be_bytes());
            if shift == 0 {
                self.bitbuf = 0;
                self.used = 0;
            } else {
                self.bitbuf = val << (64 - shift);
                self.used = shift;
            }
        }
    }

    #[inline]
    fn write_uvarint(&mut self, mut v: u64) {
        while v >= 0x80 {
            self.write_bits((v & 0x7f) | 0x80, 8);
            v >>= 7;
        }
        self.write_bits(v, 8);
    }

    #[inline]
    fn write_varint(&mut self, v: i64) {
        let ux = (v as u64) << 1;
        let ux = if v < 0 { !ux } else { ux };
        self.write_uvarint(ux);
    }

    #[inline]
    fn write_xor(&mut self, new_bits: u64, cur_bits: u64, leading: &mut u32, trailing: &mut u32) {
        let delta = new_bits ^ cur_bits;
        if delta == 0 {
            self.write_zero_bit();
            return;
        }
        let nl = delta.leading_zeros().min(31);
        let nt = delta.trailing_zeros();
        if *leading != 0xff && nl >= *leading && nt >= *trailing {
            self.write_bits(2, 2);
            self.write_bits(delta >> *trailing, 64 - *leading - *trailing);
        } else {
            *leading = nl;
            *trailing = nt;
            let sig = 64 - nl - nt;
            self.write_bits(0x1800 | (u64::from(nl) << 6) | u64::from(sig & 63), 13);
            self.write_bits(delta >> nt, sig);
        }
    }

    fn finish(mut self, count: u16) -> Vec<u8> {
        let rem_bytes = (self.used as usize).div_ceil(8);
        if rem_bytes > 0 {
            self.buf
                .extend_from_slice(&self.bitbuf.to_be_bytes()[..rem_bytes]);
        }
        self.buf[0..2].copy_from_slice(&count.to_be_bytes());
        self.buf
    }
}

fn encode_xor_chunk(points: &[(i64, f64)]) -> PbChunk {
    let mut b = FastBitWriter::with_capacity(points.len() * 10 + 16);
    let mut t_prev = 0i64;
    let mut v_prev = 0u64;
    let mut t_delta = 0u64;
    let mut leading = 0xffu32;
    let mut trailing = 0u32;

    for (idx, &(t, v)) in points.iter().enumerate() {
        let v_bits = v.to_bits();
        match idx {
            0 => {
                b.write_varint(t);
                b.write_bits(v_bits, 64);
            }
            1 => {
                t_delta = t.wrapping_sub(t_prev) as u64;
                b.write_uvarint(t_delta);
                b.write_xor(v_bits, v_prev, &mut leading, &mut trailing);
            }
            _ => {
                let cur_delta = t.wrapping_sub(t_prev) as u64;
                let dod = cur_delta.wrapping_sub(t_delta) as i64;
                if dod == 0 {
                    b.write_zero_bit();
                } else if (dod.wrapping_add(8191) as u64) <= 16383 {
                    b.write_bits(0x8000 | ((dod as u64) & 0x3fff), 16);
                } else if (dod.wrapping_add(65535) as u64) <= 131071 {
                    b.write_bits(0xc0000 | ((dod as u64) & 0x1ffff), 20);
                } else if (dod.wrapping_add(524287) as u64) <= 1048575 {
                    b.write_bits(0xe00000 | ((dod as u64) & 0xfffff), 24);
                } else {
                    b.write_bits(0xf, 4);
                    b.write_bits(dod as u64, 64);
                }
                b.write_xor(v_bits, v_prev, &mut leading, &mut trailing);
                t_delta = cur_delta;
            }
        }
        t_prev = t;
        v_prev = v_bits;
    }
    let min_time_ms = points.first().map_or(0, |p| p.0);
    let max_time_ms = points.last().map_or(min_time_ms, |p| p.0);
    PbChunk {
        min_time_ms,
        max_time_ms,
        r#type: 1, // XOR
        data: b.finish(points.len() as u16),
    }
}

fn put_varbit_int(b: &mut BitWriter, val: i64) {
    if val == 0 {
        b.write_bit(false);
    } else if bit_range_signed(val, 3) {
        b.write_bits(0b10, 2);
        b.write_bits(val as u64, 3);
    } else if bit_range_signed(val, 6) {
        b.write_bits(0b110, 3);
        b.write_bits(val as u64, 6);
    } else if bit_range_signed(val, 9) {
        b.write_bits(0b1110, 4);
        b.write_bits(val as u64, 9);
    } else if bit_range_signed(val, 12) {
        b.write_bits(0b11110, 5);
        b.write_bits(val as u64, 12);
    } else if bit_range_signed(val, 18) {
        b.write_bits(0b111110, 6);
        b.write_bits(val as u64, 18);
    } else if bit_range_signed(val, 25) {
        b.write_bits(0b1111110, 7);
        b.write_bits(val as u64, 25);
    } else if bit_range_signed(val, 56) {
        b.write_bits(0b11111110, 8);
        b.write_bits(val as u64, 56);
    } else {
        b.write_bits(0b11111111, 8);
        b.write_bits(val as u64, 64);
    }
}

fn put_varbit_uint(b: &mut BitWriter, val: u64) {
    if val == 0 {
        b.write_bit(false);
    } else if val < (1 << 3) {
        b.write_bits(0b10, 2);
        b.write_bits(val, 3);
    } else if val < (1 << 6) {
        b.write_bits(0b110, 3);
        b.write_bits(val, 6);
    } else if val < (1 << 9) {
        b.write_bits(0b1110, 4);
        b.write_bits(val, 9);
    } else if val < (1 << 12) {
        b.write_bits(0b11110, 5);
        b.write_bits(val, 12);
    } else if val < (1 << 18) {
        b.write_bits(0b111110, 6);
        b.write_bits(val, 18);
    } else if val < (1 << 25) {
        b.write_bits(0b1111110, 7);
        b.write_bits(val, 25);
    } else if val < (1u64 << 56) {
        b.write_bits(0b11111110, 8);
        b.write_bits(val, 56);
    } else {
        b.write_bits(0b11111111, 8);
        b.write_bits(val, 64);
    }
}

fn put_zero_threshold(b: &mut BitWriter, threshold: f64) {
    if threshold == 0.0 {
        b.write_byte(0);
        return;
    }
    let bits = threshold.to_bits();
    let sign = bits >> 63;
    let exp_raw = ((bits >> 52) & 0x7ff) as i32;
    let mant = bits & ((1u64 << 52) - 1);
    // Exact power of 2 in Go frexp(x) = (0.5, exp) means mant == 0 and sign == 0, exp = exp_raw - 1022
    let exp = exp_raw - 1022;
    if sign != 0 || mant != 0 || exp_raw == 0 || exp_raw == 0x7ff || !(-242..=11).contains(&exp) {
        b.write_byte(255);
        b.write_bits(bits, 64);
    } else {
        b.write_byte((exp + 243) as u8);
    }
}

fn put_custom_bound(b: &mut BitWriter, f: f64) {
    b.write_bit(false);
    b.write_bits(f.to_bits(), 64);
}

fn encode_float_histogram_chunk(hp: &HPoint) -> PbChunk {
    let flag: u8 = match hp.hist.counter_reset_hint {
        CounterResetHint::Unknown => 0b0000_0000,
        CounterResetHint::NotCounterReset => 0b0100_0000,
        CounterResetHint::CounterReset => 0b1000_0000,
        CounterResetHint::GaugeType => 0b1100_0000,
    };
    let mut b = BitWriter::with_header(&[0, 1, flag]);
    let stale_empty;
    let h: &FloatHistogram = if hp.hist.is_stale() {
        stale_empty = FloatHistogram {
            sum: hp.hist.sum,
            ..Default::default()
        };
        &stale_empty
    } else {
        &hp.hist
    };
    put_zero_threshold(&mut b, h.zero_threshold);
    put_varbit_int(&mut b, i64::from(h.schema));
    put_varbit_uint(&mut b, h.positive_spans.len() as u64);
    for s in &h.positive_spans {
        put_varbit_uint(&mut b, u64::from(s.length));
        put_varbit_int(&mut b, i64::from(s.offset));
    }
    put_varbit_uint(&mut b, h.negative_spans.len() as u64);
    for s in &h.negative_spans {
        put_varbit_uint(&mut b, u64::from(s.length));
        put_varbit_int(&mut b, i64::from(s.offset));
    }
    if h.is_custom() {
        put_varbit_uint(&mut b, h.custom_values.len() as u64);
        for &v in &h.custom_values {
            put_custom_bound(&mut b, v);
        }
    }
    put_varbit_int(&mut b, hp.ts);
    b.write_bits(h.count.to_bits(), 64);
    b.write_bits(h.zero_count.to_bits(), 64);
    b.write_bits(h.sum.to_bits(), 64);
    for &c in &h.positive_buckets {
        b.write_bits(c.to_bits(), 64);
    }
    for &c in &h.negative_buckets {
        b.write_bits(c.to_bits(), 64);
    }
    PbChunk {
        min_time_ms: hp.ts,
        max_time_ms: hp.ts,
        r#type: 3, // FLOAT_HISTOGRAM
        data: b.buf,
    }
}

/// Interleave float & histogram points in timestamp order and pack into Prometheus TSDB chunks.
fn encode_series_chunks(s: &SelectedSeries) -> Vec<PbChunk> {
    let mut chunks = Vec::new();
    let (mut fi, mut hi) = (0usize, 0usize);
    let mut float_buf: Vec<(i64, f64)> = Vec::new();
    let flush_floats = |buf: &mut Vec<(i64, f64)>, out: &mut Vec<PbChunk>| {
        for part in buf.chunks(120) {
            out.push(encode_xor_chunk(part));
        }
        buf.clear();
    };
    while fi < s.floats.len() || hi < s.histograms.len() {
        let take_float = match (s.floats.get(fi), s.histograms.get(hi)) {
            (Some(f), Some(h)) => f.ts <= h.ts,
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        if take_float {
            let f = s.floats[fi];
            float_buf.push((f.ts, f.val));
            fi += 1;
        } else {
            if !float_buf.is_empty() {
                flush_floats(&mut float_buf, &mut chunks);
            }
            chunks.push(encode_float_histogram_chunk(&s.histograms[hi]));
            hi += 1;
        }
    }
    if !float_buf.is_empty() {
        flush_floats(&mut float_buf, &mut chunks);
    }
    chunks
}
