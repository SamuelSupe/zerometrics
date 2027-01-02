use super::histogram::validate;
use crate::{
    config::ExemplarMode,
    model::{Batch, HISTOGRAM, Key, Labels, MAX_LABELS, Metadata, MetricKind, NAME, SampleRef},
    storage::{
        Database, ExemplarInput, Outcome, WriteError,
        exemplars::{
            MAX_EXEMPLAR_LABEL_BYTES, MAX_EXEMPLAR_LABELS, MAX_EXEMPLARS_PER_REQUEST,
            MAX_EXEMPLARS_PER_SERIES, MAX_REQUEST_EXEMPLAR_BYTES,
        },
    },
    wire::{self, Histogram, Sample},
};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;

#[derive(Default)]
pub struct DecodedRemote {
    pub batch: Batch,
    pub exemplars: Vec<ExemplarInput>,
    pub exemplars_dropped: usize,
    pub decoded_bytes: usize,
}

#[derive(Debug, thiserror::Error)]
pub enum RemoteWriteError {
    #[error("{0}")]
    Invalid(String),
    #[error(transparent)]
    Write(#[from] WriteError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    V1,
    V2,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum WireCompression {
    #[default]
    Snappy,
    Zstd,
}

#[derive(Debug, thiserror::Error)]
#[error("uncompressed request too large")]
pub struct PayloadTooLarge;

pub fn version(content_type: &str) -> Result<Version> {
    let mut fields = content_type.split(';').map(str::trim);
    ensure!(
        fields
            .next()
            .is_some_and(|s| s.eq_ignore_ascii_case("application/x-protobuf")),
        "expected application/x-protobuf"
    );
    let mut ver = Version::V1;
    for param in fields {
        let Some((k, v)) = param.split_once('=') else {
            continue;
        };
        let v = v.trim().trim_matches('"');
        match k.trim() {
            "proto" => {
                ver = match v {
                    "prometheus.WriteRequest" => Version::V1,
                    "io.prometheus.write.v2.Request" => Version::V2,
                    _ => bail!("unsupported Remote Write message"),
                }
            }
            "mode" => ensure!(v == "none", "unsupported Remote Write mode"),
            _ => {}
        }
    }
    Ok(ver)
}

/// Compress a Remote Write protobuf payload using Snappy block or Zstd compression.
pub fn compress(input: &[u8], compression: WireCompression) -> Result<Vec<u8>> {
    match compression {
        WireCompression::Snappy => snap::raw::Encoder::new()
            .compress_vec(input)
            .context("snappy compression failed"),
        WireCompression::Zstd => zstd::bulk::compress(input, 3).context("zstd compression failed"),
    }
}

/// Decompress a Snappy- or Zstd-compressed Remote Write payload with a strict decoded size cap.
///
/// Uses streaming `zstd::stream::read::Decoder` wrapped with `Read::take((max + 1) as u64)`
/// so a Zstd decompression bomb can never OOM the process and fails immediately with
/// [`PayloadTooLarge`] once decoded bytes exceed `max`.
pub fn decompress(input: &[u8], compression: WireCompression, max: usize) -> Result<Vec<u8>> {
    match compression {
        WireCompression::Snappy => {
            if snap::raw::decompress_len(input)? > max {
                return Err(PayloadTooLarge.into());
            }
            Ok(snap::raw::Decoder::new().decompress_vec(input)?)
        }
        WireCompression::Zstd => {
            use std::io::Read as _;
            ensure!(!input.is_empty(), "empty zstd payload");
            let mut dec = zstd::stream::read::Decoder::new(input).context("invalid zstd stream")?;
            let win_log = if max >= (1 << 27) {
                27
            } else {
                max.max(1)
                    .next_power_of_two()
                    .trailing_zeros()
                    .clamp(23, 27)
            };
            dec.window_log_max(win_log)
                .context("zstd window limit configuration failed")?;
            let mut limited = dec.take(max.saturating_add(1) as u64);
            let mut out = Vec::with_capacity(input.len().saturating_mul(2).min(max).min(64 * 1024));
            limited
                .read_to_end(&mut out)
                .context("zstd decompression failed")?;
            if out.len() > max {
                return Err(PayloadTooLarge.into());
            }
            Ok(out)
        }
    }
}

pub fn decode(input: &[u8], ver: Version, max: usize) -> Result<Batch> {
    decode_with_compression(input, ver, WireCompression::Snappy, max)
}
pub fn decode_with_compression(
    input: &[u8],
    ver: Version,
    compression: WireCompression,
    max: usize,
) -> Result<Batch> {
    decode_sized_with_compression(input, ver, compression, max).map(|(b, _)| b)
}
pub fn decode_sized(input: &[u8], ver: Version, max: usize) -> Result<(Batch, usize)> {
    decode_sized_with_compression(input, ver, WireCompression::Snappy, max)
}
pub fn decode_sized_with_compression(
    input: &[u8],
    ver: Version,
    compression: WireCompression,
    max: usize,
) -> Result<(Batch, usize)> {
    let decoded =
        decode_with_exemplars_compressed(input, ver, compression, max, ExemplarMode::Store)?;
    Ok((decoded.batch, decoded.decoded_bytes))
}
pub fn decode_with_exemplars(
    input: &[u8],
    ver: Version,
    max: usize,
    mode: ExemplarMode,
) -> Result<DecodedRemote> {
    decode_with_exemplars_compressed(input, ver, WireCompression::Snappy, max, mode)
}
pub fn decode_with_exemplars_compressed(
    input: &[u8],
    ver: Version,
    compression: WireCompression,
    max: usize,
    mode: ExemplarMode,
) -> Result<DecodedRemote> {
    let bytes = decompress(input, compression, max)?;
    let (batch, exemplars, exemplars_dropped) = decode_protobuf_with_exemplars(&bytes, ver, mode)?;
    Ok(DecodedRemote {
        batch,
        exemplars,
        exemplars_dropped,
        decoded_bytes: bytes.len(),
    })
}

/// Decode Snappy-compressed Remote Write v1/v2 payload and write both samples and exemplars
/// into `db` according to the active runtime `ExemplarMode`.
pub async fn write_remote(
    db: &Database,
    input: &[u8],
    ver: Version,
    max: usize,
    received: i64,
) -> Result<Outcome, RemoteWriteError> {
    write_remote_with_compression(db, input, ver, WireCompression::Snappy, max, received).await
}

/// Decode Snappy- or Zstd-compressed Remote Write v1/v2 payload and write both samples and
/// exemplars into `db` according to the active runtime `ExemplarMode`.
pub async fn write_remote_with_compression(
    db: &Database,
    input: &[u8],
    ver: Version,
    compression: WireCompression,
    max: usize,
    received: i64,
) -> Result<Outcome, RemoteWriteError> {
    let mode = db.exemplar_config().mode;
    let decoded = match decode_with_exemplars_compressed(input, ver, compression, max, mode) {
        Ok(d) => d,
        Err(e) => {
            if e.is::<PayloadTooLarge>() {
                return Err(RemoteWriteError::Write(WriteError::TooLarge));
            }
            if mode == ExemplarMode::Reject && e.to_string().contains("exemplars are rejected") {
                db.record_rejected_exemplars(1);
            }
            return Err(RemoteWriteError::Invalid(e.to_string()));
        }
    };
    apply_decoded(db, decoded, received).await
}

/// Decode uncompressed Remote Write v1/v2 protobuf payload and write both samples and exemplars
/// into `db` according to the active runtime `ExemplarMode`.
pub async fn write_protobuf(
    db: &Database,
    data: &[u8],
    ver: Version,
    received: i64,
) -> Result<Outcome, RemoteWriteError> {
    let mode = db.exemplar_config().mode;
    let (batch, exemplars, exemplars_dropped) =
        match decode_protobuf_with_exemplars(data, ver, mode) {
            Ok(d) => d,
            Err(e) => {
                if mode == ExemplarMode::Reject && e.to_string().contains("exemplars are rejected")
                {
                    db.record_rejected_exemplars(1);
                }
                return Err(RemoteWriteError::Invalid(e.to_string()));
            }
        };
    apply_decoded(
        db,
        DecodedRemote {
            batch,
            exemplars,
            exemplars_dropped,
            decoded_bytes: data.len(),
        },
        received,
    )
    .await
}

async fn apply_decoded(
    db: &Database,
    decoded: DecodedRemote,
    received: i64,
) -> Result<Outcome, RemoteWriteError> {
    let mut outcome = if decoded.batch.is_empty() {
        Outcome::default()
    } else {
        db.write_at(decoded.batch, received).await?
    };
    if decoded.exemplars_dropped > 0 {
        db.record_dropped_exemplars(decoded.exemplars_dropped);
    }
    if !decoded.exemplars.is_empty() {
        let ex_out = db
            .record_exemplars_at(&decoded.exemplars, received)
            .map_err(|e| RemoteWriteError::Invalid(e.to_string()))?;
        outcome.exemplars_written = ex_out.stored;
    }
    Ok(outcome)
}

#[inline]
fn varint_u64(data: &mut &[u8]) -> Option<u64> {
    let (&b0, mut s) = data.split_first()?;
    if b0 < 128 {
        *data = s;
        return Some(b0 as u64);
    }
    let (mut v, mut shift) = ((b0 & 0x7f) as u64, 7u32);
    while shift < 64 {
        let (&b, next) = s.split_first()?;
        s = next;
        if shift == 63 && b > 1 {
            return None;
        }
        v |= ((b & 0x7f) as u64) << shift;
        if b < 128 {
            *data = s;
            return Some(v);
        }
        shift += 7;
    }
    None
}
#[inline]
fn varint(data: &mut &[u8]) -> Option<usize> {
    varint_u64(data)?.try_into().ok()
}
#[inline]
fn bytes<'a>(data: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = varint(data)?;
    let (v, rest) = data.split_at_checked(n)?;
    *data = rest;
    Some(v)
}
#[inline]
fn tag(data: &mut &[u8], expect: u8) -> Option<()> {
    let (&f, rest) = data.split_first()?;
    (f == expect).then(|| *data = rest)
}

#[inline]
fn decode_float_samples<const V2: bool>(
    batch: &mut Batch,
    key: Key,
    mut ts: &[u8],
) -> Option<Result<()>> {
    if ts.is_empty() {
        return None;
    }
    let start_len = batch.len();
    while !ts.is_empty() {
        #[cfg(zero_native)]
        if crate::kernel::remote::group(batch, key, &mut ts)
            || (V2 && crate::kernel::remote::group_v2_st(batch, key, &mut ts))
        {
            continue;
        }
        let mut one = || -> Option<(u64, i64, i64)> {
            tag(&mut ts, 18)?;
            let mut p = bytes(&mut ts)?;
            let bits = if p.first() == Some(&9) {
                let w = u64::from_le_bytes(p.get(1..9)?.try_into().ok()?);
                p = &p[9..];
                w
            } else {
                0
            };
            let t = if tag(&mut p, 16).is_some() {
                varint_u64(&mut p)? as i64
            } else {
                0
            };
            let st = if V2 && tag(&mut p, 24).is_some() {
                varint_u64(&mut p)? as i64
            } else {
                0
            };
            p.is_empty().then_some((bits, t, st))
        };
        let Some((bits, t, st_ms)) = one() else {
            batch.points.truncate(start_len);
            return None;
        };
        let res = if st_ms == 0 {
            batch.push(
                key,
                SampleRef {
                    ts: t,
                    bits,
                    detail: &[],
                },
            )
        } else {
            start_nanos(st_ms)
                .and_then(|st| batch.push_timed(key, t, f64::from_bits(bits), st, 0, 0, &[]))
        };
        if let Err(e) = res {
            return Some(Err(e));
        }
    }
    Some(Ok(()))
}

fn push_v1_meta(batch: &mut Batch, m: wire::MetricMetadata) -> Result<()> {
    ensure!(!m.metric_family_name.is_empty(), "missing metric family");
    batch.metadata.insert(
        m.metric_family_name,
        Metadata {
            kind: MetricKind::from_wire(m.kind),
            help: m.help,
            unit: m.unit,
        },
    );
    Ok(())
}

fn validate_series_labels(labels: &mut Labels<'_>) -> Result<Vec<(String, String)>> {
    let mut tmp = Vec::new();
    crate::model::encode_key(labels, &mut tmp)?;
    Ok(crate::model::labels(&tmp)
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect())
}

#[inline]
fn series_label_bytes(labels: &[(String, String)]) -> usize {
    labels.iter().fold(0usize, |acc, (k, v)| {
        acc.saturating_add(k.len())
            .saturating_add(v.len())
            .saturating_add(48)
    })
}

fn add_v1_series(
    batch: &mut Batch,
    exemplars: &mut Vec<ExemplarInput>,
    dropped: &mut usize,
    exemplar_bytes: &mut usize,
    mode: ExemplarMode,
    ts: wire::TimeSeries,
) -> Result<()> {
    let mut l: Labels = ts
        .labels
        .iter()
        .map(|x| (x.name.as_str(), x.value.as_str()))
        .collect();
    if !ts.exemplars.is_empty() {
        match mode {
            ExemplarMode::Reject => bail!("exemplars are rejected by configuration"),
            ExemplarMode::Drop => *dropped += ts.exemplars.len(),
            ExemplarMode::Store => {
                let total_in = ts.exemplars.len();
                if exemplars.len() >= MAX_EXEMPLARS_PER_REQUEST
                    || *exemplar_bytes >= MAX_REQUEST_EXEMPLAR_BYTES
                {
                    *dropped += total_in;
                } else {
                    let series_labels = validate_series_labels(&mut l)?;
                    let series_bytes = series_label_bytes(&series_labels);
                    for (idx, ex) in ts.exemplars.into_iter().enumerate() {
                        if idx >= MAX_EXEMPLARS_PER_SERIES
                            || exemplars.len() >= MAX_EXEMPLARS_PER_REQUEST
                            || *exemplar_bytes >= MAX_REQUEST_EXEMPLAR_BYTES
                        {
                            *dropped += total_in - idx;
                            break;
                        }
                        ensure!(
                            ex.labels.len() <= MAX_EXEMPLAR_LABELS,
                            "too many exemplar labels"
                        );
                        let ex_bytes = {
                            let mut seen = smallvec::SmallVec::<[&str; 8]>::new();
                            let mut total_b = 0usize;
                            for lbl in &ex.labels {
                                ensure!(!lbl.name.is_empty(), "empty exemplar label name");
                                ensure!(
                                    !seen.contains(&lbl.name.as_str()),
                                    "duplicate exemplar label name"
                                );
                                seen.push(lbl.name.as_str());
                                if !lbl.value.is_empty() {
                                    total_b = total_b
                                        .saturating_add(lbl.name.len())
                                        .saturating_add(lbl.value.len());
                                    ensure!(
                                        total_b <= MAX_EXEMPLAR_LABEL_BYTES,
                                        "exemplar labels exceed size limit"
                                    );
                                }
                            }
                            total_b
                        };
                        let entry_bytes = series_bytes.saturating_add(ex_bytes).saturating_add(64);
                        if !exemplars.is_empty()
                            && exemplar_bytes.saturating_add(entry_bytes)
                                > MAX_REQUEST_EXEMPLAR_BYTES
                        {
                            *dropped += total_in - idx;
                            break;
                        }
                        let mut ex_labels = Vec::with_capacity(ex.labels.len());
                        for lbl in ex.labels {
                            if !lbl.value.is_empty() {
                                ex_labels.push((lbl.name, lbl.value));
                            }
                        }
                        *exemplar_bytes = exemplar_bytes.saturating_add(entry_bytes);
                        exemplars.push(ExemplarInput {
                            series_labels: series_labels.clone(),
                            exemplar_labels: ex_labels,
                            value: ex.value,
                            ts_ms: ex.timestamp,
                        });
                    }
                }
            }
        }
    }
    if !ts.samples.is_empty() || !ts.histograms.is_empty() {
        add_series(batch, &mut l, ts.samples, ts.histograms, Version::V1)?;
    } else {
        let _ = validate_series_labels(&mut l)?;
    }
    Ok(())
}

fn parse_v1_labels<'a>(
    ts: &mut &'a [u8],
    out: &mut smallvec::SmallVec<[(&'a [u8], &'a [u8]); 12]>,
) -> bool {
    out.clear();
    while tag(ts, 10).is_some() {
        let Some(mut l) = bytes(ts) else { return false };
        let (Some(()), Some(k)) = (tag(&mut l, 10), bytes(&mut l)) else {
            return false;
        };
        let v = if l.is_empty() {
            &b""[..]
        } else if let (Some(()), Some(v)) = (tag(&mut l, 18), bytes(&mut l)) {
            v
        } else {
            return false;
        };
        if !l.is_empty() || out.len() == MAX_LABELS {
            return false;
        }
        out.push((k, v));
    }
    true
}

fn parse_v2_labels<'a>(
    ts: &mut &[u8],
    syms: &[&'a [u8]],
    out: &mut smallvec::SmallVec<[(&'a [u8], &'a [u8]); 12]>,
) -> bool {
    out.clear();
    let mut push = |ki: usize, vi: usize| -> bool {
        let (Some(&k), Some(&v)) = (syms.get(ki), syms.get(vi)) else {
            return false;
        };
        if out.len() == MAX_LABELS {
            return false;
        }
        out.push((k, v));
        true
    };
    while let Some(&b) = ts.first() {
        if b == 10 {
            *ts = &ts[1..];
            let Some(mut refs) = bytes(ts) else {
                return false;
            };
            while !refs.is_empty() {
                let (Some(ki), Some(vi)) = (varint(&mut refs), varint(&mut refs)) else {
                    return false;
                };
                if !push(ki, vi) {
                    return false;
                }
            }
        } else if b == 8 {
            *ts = &ts[1..];
            let (Some(ki), Some(()), Some(vi)) = (varint(ts), tag(ts, 8), varint(ts)) else {
                return false;
            };
            if !push(ki, vi) {
                return false;
            }
        } else {
            break;
        }
    }
    true
}

type DecodedParts = (Batch, Vec<ExemplarInput>, usize);

fn decode_v1_stream(mut data: &[u8], mode: ExemplarMode) -> Option<Result<DecodedParts>> {
    let (mut batch, mut labels, mut exemplars, mut dropped, mut exemplar_bytes) = (
        Batch::with_capacity((data.len() / 120).min(32768)),
        smallvec::SmallVec::new(),
        Vec::new(),
        0usize,
        0usize,
    );
    while !data.is_empty() {
        match *data.first()? {
            10 => {
                data = &data[1..];
                let raw_ts = bytes(&mut data)?;
                let mut ts = raw_ts;
                if parse_v1_labels(&mut ts, &mut labels)
                    && let Some(key) = batch.wire_key(&labels)
                    && let Some(res) = decode_float_samples::<false>(&mut batch, key, ts)
                {
                    if let Err(e) = res {
                        return Some(Err(e));
                    }
                    continue;
                }
                let res = wire::TimeSeries::decode(raw_ts)
                    .map_err(Into::into)
                    .and_then(|d| {
                        add_v1_series(
                            &mut batch,
                            &mut exemplars,
                            &mut dropped,
                            &mut exemplar_bytes,
                            mode,
                            d,
                        )
                    });
                if let Err(e) = res {
                    return Some(Err(e));
                }
            }
            26 => {
                data = &data[1..];
                let res = wire::MetricMetadata::decode(bytes(&mut data)?)
                    .map_err(Into::into)
                    .and_then(|m| push_v1_meta(&mut batch, m));
                if let Err(e) = res {
                    return Some(Err(e));
                }
            }
            _ => return None,
        }
    }
    Some(Ok((batch, exemplars, dropped)))
}

fn decode_v2_stream(mut data: &[u8], mode: ExemplarMode) -> Option<Result<DecodedParts>> {
    let mut syms: Vec<&[u8]> = Vec::new();
    while tag(&mut data, 34).is_some() {
        let s = bytes(&mut data)?;
        if !crate::kernel::ascii(s) && std::str::from_utf8(s).is_err() {
            return None;
        }
        syms.push(s);
    }
    if syms.first().is_none_or(|s| !s.is_empty()) {
        return None;
    }
    let (mut batch, mut labels, mut exemplars, mut dropped, mut exemplar_bytes) = (
        Batch::with_capacity((data.len() / 64).min(32768)),
        smallvec::SmallVec::new(),
        Vec::new(),
        0usize,
        0usize,
    );
    while !data.is_empty() {
        tag(&mut data, 42)?;
        let raw_ts = bytes(&mut data)?;
        let mut ts = raw_ts;
        if parse_v2_labels(&mut ts, &syms, &mut labels)
            && let Some(key) = batch.wire_key(&labels)
            && let Some(res) = decode_float_samples::<true>(&mut batch, key, ts)
        {
            if res.is_err() {
                return None;
            }
            continue;
        }
        if wire::TimeSeriesV2::decode(raw_ts)
            .map_err(Into::into)
            .and_then(|d| {
                add_v2_series(
                    &mut batch,
                    &mut exemplars,
                    &mut dropped,
                    &mut exemplar_bytes,
                    mode,
                    &syms,
                    d,
                )
            })
            .is_err()
        {
            return None;
        }
    }
    Some(Ok((batch, exemplars, dropped)))
}

fn add_v2_series(
    batch: &mut Batch,
    exemplars: &mut Vec<ExemplarInput>,
    dropped: &mut usize,
    exemplar_bytes: &mut usize,
    mode: ExemplarMode,
    symbols: &[&[u8]],
    ts: wire::TimeSeriesV2,
) -> Result<()> {
    ensure!(
        ts.labels_refs.len().is_multiple_of(2) && ts.labels_refs.len() <= 2 * MAX_LABELS,
        "invalid v2 label refs"
    );
    ensure!(
        !ts.samples.is_empty() || !ts.histograms.is_empty() || !ts.exemplars.is_empty(),
        "v2 series requires either samples or histograms"
    );
    ensure!(
        ts.samples.is_empty() || ts.histograms.is_empty(),
        "v2 series requires either samples or histograms"
    );
    let get = |i: u32| -> Result<&str> {
        Ok(std::str::from_utf8(
            symbols.get(i as usize).context("unknown v2 symbol")?,
        )?)
    };
    let mut labels = Labels::new();
    for &[name, value] in ts.labels_refs.as_chunks::<2>().0 {
        labels.push((get(name)?, get(value)?));
    }
    if let Some(meta) = ts.metadata {
        let name = labels
            .iter()
            .find_map(|(k, v)| (*k == NAME).then_some(*v))
            .context("missing metric name")?;
        batch
            .metadata
            .entry(name.to_owned())
            .or_insert_with(|| Metadata {
                kind: MetricKind::from_wire(meta.kind),
                help: String::new(),
                unit: String::new(),
            });
        if let Some(m) = batch.metadata.get_mut(name)
            && m.help.is_empty()
            && m.unit.is_empty()
        {
            (m.help, m.unit) = (get(meta.help_ref)?.into(), get(meta.unit_ref)?.into());
        }
    }
    if !ts.exemplars.is_empty() {
        match mode {
            ExemplarMode::Reject => bail!("exemplars are rejected by configuration"),
            ExemplarMode::Drop => *dropped += ts.exemplars.len(),
            ExemplarMode::Store => {
                let total_in = ts.exemplars.len();
                if exemplars.len() >= MAX_EXEMPLARS_PER_REQUEST
                    || *exemplar_bytes >= MAX_REQUEST_EXEMPLAR_BYTES
                {
                    *dropped += total_in;
                } else {
                    let series_labels = validate_series_labels(&mut labels)?;
                    let series_bytes = series_label_bytes(&series_labels);
                    let mut seen = smallvec::SmallVec::<[&str; 8]>::new();
                    for (idx, ex) in ts.exemplars.into_iter().enumerate() {
                        if idx >= MAX_EXEMPLARS_PER_SERIES
                            || exemplars.len() >= MAX_EXEMPLARS_PER_REQUEST
                            || *exemplar_bytes >= MAX_REQUEST_EXEMPLAR_BYTES
                        {
                            *dropped += total_in - idx;
                            break;
                        }
                        ensure!(
                            ex.labels_refs.len().is_multiple_of(2)
                                && ex.labels_refs.len() <= 2 * MAX_EXEMPLAR_LABELS,
                            "invalid v2 exemplar label refs"
                        );
                        seen.clear();
                        let mut ex_bytes = 0usize;
                        let mut pairs = smallvec::SmallVec::<[(&str, &str); 8]>::with_capacity(
                            ex.labels_refs.len() / 2,
                        );
                        for &[k_ref, v_ref] in ex.labels_refs.as_chunks::<2>().0 {
                            let (k, v) = (get(k_ref)?, get(v_ref)?);
                            ensure!(!k.is_empty(), "empty exemplar label name");
                            ensure!(!seen.contains(&k), "duplicate exemplar label name");
                            seen.push(k);
                            if !v.is_empty() {
                                ex_bytes = ex_bytes.saturating_add(k.len()).saturating_add(v.len());
                                ensure!(
                                    ex_bytes <= MAX_EXEMPLAR_LABEL_BYTES,
                                    "exemplar labels exceed size limit"
                                );
                                pairs.push((k, v));
                            }
                        }
                        let entry_bytes = series_bytes.saturating_add(ex_bytes).saturating_add(64);
                        if !exemplars.is_empty()
                            && exemplar_bytes.saturating_add(entry_bytes)
                                > MAX_REQUEST_EXEMPLAR_BYTES
                        {
                            *dropped += total_in - idx;
                            break;
                        }
                        let ex_labels: Vec<(String, String)> = pairs
                            .into_iter()
                            .map(|(k, v)| (k.to_owned(), v.to_owned()))
                            .collect();
                        *exemplar_bytes = exemplar_bytes.saturating_add(entry_bytes);
                        exemplars.push(ExemplarInput {
                            series_labels: series_labels.clone(),
                            exemplar_labels: ex_labels,
                            value: ex.value,
                            ts_ms: ex.timestamp,
                        });
                    }
                }
            }
        }
    }
    if !ts.samples.is_empty() || !ts.histograms.is_empty() {
        add_series(batch, &mut labels, ts.samples, ts.histograms, Version::V2)?;
    } else {
        let _ = validate_series_labels(&mut labels)?;
    }
    Ok(())
}

pub fn decode_protobuf(data: &[u8], ver: Version) -> Result<Batch> {
    Ok(decode_protobuf_with_exemplars(data, ver, ExemplarMode::Store)?.0)
}

pub fn decode_protobuf_with_exemplars(
    data: &[u8],
    ver: Version,
    mode: ExemplarMode,
) -> Result<(Batch, Vec<ExemplarInput>, usize)> {
    match ver {
        Version::V1 => {
            if !data.is_empty()
                && let Some(b) = decode_v1_stream(data, mode)
            {
                return b;
            }
            let req = wire::WriteRequest::decode(data)?;
            ensure!(
                data.is_empty() || !req.timeseries.is_empty() || !req.metadata.is_empty(),
                "no Remote Write v1 fields"
            );
            let mut batch = Batch::with_capacity(req.timeseries.len());
            let mut exemplars = Vec::new();
            let mut dropped = 0usize;
            let mut exemplar_bytes = 0usize;
            for m in req.metadata {
                push_v1_meta(&mut batch, m)?;
            }
            for ts in req.timeseries {
                add_v1_series(
                    &mut batch,
                    &mut exemplars,
                    &mut dropped,
                    &mut exemplar_bytes,
                    mode,
                    ts,
                )?;
            }
            Ok((batch, exemplars, dropped))
        }
        Version::V2 => {
            if let Some(b) = decode_v2_stream(data, mode) {
                return b;
            }
            let req = wire::WriteRequestV2::decode(data)?;
            ensure!(
                req.symbols.first().is_some_and(|s| s.is_empty()),
                "v2 symbol zero must be the empty string"
            );
            let syms: Vec<_> = req.symbols.iter().map(String::as_bytes).collect();
            let mut batch = Batch::with_capacity(req.timeseries.len());
            let mut exemplars = Vec::new();
            let mut dropped = 0usize;
            let mut exemplar_bytes = 0usize;
            for ts in req.timeseries {
                add_v2_series(
                    &mut batch,
                    &mut exemplars,
                    &mut dropped,
                    &mut exemplar_bytes,
                    mode,
                    &syms,
                    ts,
                )?;
            }
            Ok((batch, exemplars, dropped))
        }
    }
}

fn add_series(
    batch: &mut Batch,
    labels: &mut Labels<'_>,
    samples: Vec<Sample>,
    histograms: Vec<Histogram>,
    ver: Version,
) -> Result<()> {
    let key = batch.key(labels)?;
    for s in samples {
        let start = if ver == Version::V2 {
            start_nanos(s.start_timestamp)?
        } else {
            0
        };
        batch.push_timed(key, s.timestamp, s.value, start, 0, 0, &[])?;
    }
    let mut enc = Vec::new();
    for mut h in histograms {
        ensure!(
            ver == Version::V2 || h.schema != -53,
            "custom-bucket histograms require Remote Write v2"
        );
        validate(&h)?;
        let (ts, start) = (
            std::mem::take(&mut h.timestamp),
            start_nanos(std::mem::take(&mut h.start_timestamp))?,
        );
        enc.clear();
        h.encode(&mut enc)?;
        batch.push_timed(key, ts, h.sum, start, 0, HISTOGRAM, &enc)?;
    }
    Ok(())
}

fn start_nanos(ms: i64) -> Result<u64> {
    u64::try_from(ms)?
        .checked_mul(1_000_000)
        .context("start timestamp out of range")
}

#[cfg(test)]
mod tests {
    use super::*;
    fn float_v1(data: &[u8]) -> Option<Result<Batch>> {
        decode_v1_stream(data, ExemplarMode::Store).map(|r| r.map(|(b, _, _)| b))
    }
    fn float_v2(data: &[u8]) -> Option<Result<Batch>> {
        decode_v2_stream(data, ExemplarMode::Store).map(|r| r.map(|(b, _, _)| b))
    }
    #[test]
    fn borrowed_v1_labels_preserve_utf8_order_and_reject_invalid_boundaries() {
        use wire::*;
        let make = |name: &str, value: &str, reversed: bool| {
            let mut labels = vec![
                Label {
                    name: NAME.into(),
                    value: "requests_total".into(),
                },
                Label {
                    name: "cluster".into(),
                    value: "生产".into(),
                },
                Label {
                    name: name.into(),
                    value: value.into(),
                },
            ];
            if reversed {
                labels.reverse();
            }
            WriteRequest {
                timeseries: vec![TimeSeries {
                    labels,
                    samples: vec![Sample {
                        timestamp: 7,
                        value: 12.0,
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_to_vec()
        };
        for (name, value) in [
            ("node", "主机 01"),
            ("zone", ""),
            ("节点", &"测试".repeat(44)),
        ] {
            let canonical = make(name, value, false);
            let fast = float_v1(&canonical).unwrap().unwrap();
            let fallback = decode_protobuf(&make(name, value, true), Version::V1).unwrap();
            assert_eq!(
                fast.key_bytes(fast.points[0].key),
                fallback.key_bytes(fallback.points[0].key)
            );
            let mut broken = canonical.clone();
            let i = broken
                .windows(name.len())
                .position(|w| w == name.as_bytes())
                .unwrap();
            broken[i] = 0xff;
            assert!(decode_protobuf(&broken, Version::V1).is_err());
        }
        assert!(decode_protobuf(&make("cluster", "", false), Version::V1).is_err());
    }

    #[test]
    fn canonical_runs_and_mixed_varints_preserve_exact_samples() {
        use wire::*;
        for n in [7, 8, 9, 16, 33, 257] {
            let bits = [
                0x7ff0000000000002,
                0x8000000000000001,
                0x7ff8000000000042,
                1,
                123u64 << 55,
            ];
            let mut samples = (0..n)
                .map(|i| Sample {
                    value: f64::from_bits(bits[i % bits.len()]),
                    timestamp: match i % 5 {
                        0 => 1i64 << 35,
                        1 => (1i64 << 42) - 1,
                        _ => 1_734_572_831_153 + i as i64,
                    },
                    ..Default::default()
                })
                .collect::<Vec<_>>();
            for i in [None, Some(0), Some(3), Some(n - 1)] {
                if let Some(i) = i {
                    samples[i].timestamp = -42;
                    samples[i].value = 0.;
                }
                let req = WriteRequest {
                    timeseries: vec![TimeSeries {
                        labels: vec![Label {
                            name: NAME.into(),
                            value: "rx".into(),
                        }],
                        samples: samples.clone(),
                        ..Default::default()
                    }],
                    ..Default::default()
                };
                let mut body = req.encode_to_vec();
                for i in 0..body.len().saturating_sub(8) {
                    if body[i..i + 9] == [9, 1, 0, 0, 0, 0, 0, 0, 128] {
                        body[i + 1] = 0;
                    }
                }
                let reference = WriteRequest::decode(body.as_slice()).unwrap();
                let got = float_v1(&body).unwrap().unwrap();
                assert_eq!(got.len(), samples.len());
                for (v, reference) in got.points.iter().zip(&reference.timeseries[0].samples) {
                    assert_eq!(v.key, got.points[0].key);
                    let point = got.sample(v);
                    assert!(point.detail.is_empty());
                    assert_eq!(
                        (point.ts, point.bits),
                        (reference.timestamp, reference.value.to_bits())
                    );
                }
                assert!(decode_protobuf(&body[..body.len() - 1], Version::V1).is_err());
            }
        }
    }

    #[test]
    fn snappy_and_symbolized_writes_agree() {
        use wire::*;
        let point = Sample {
            timestamp: 2323456789012,
            value: 123.75,
            ..Default::default()
        };
        let a = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![Label {
                    name: NAME.into(),
                    value: "cpu".into(),
                }],
                samples: vec![point.clone()],
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let b = WriteRequestV2 {
            symbols: vec!["".into(), NAME.into(), "cpu".into()],
            timeseries: vec![TimeSeriesV2 {
                labels_refs: vec![1, 2],
                samples: vec![point],
                ..Default::default()
            }],
        }
        .encode_to_vec();
        let a = decode(
            &snap::raw::Encoder::new().compress_vec(&a).unwrap(),
            Version::V1,
            1024,
        )
        .unwrap();
        let b = decode_protobuf(&b, Version::V2).unwrap();
        assert_eq!(a.key_bytes(a.points[0].key), b.key_bytes(b.points[0].key));
        assert_eq!(a.sample(&a.points[0]), b.sample(&b.points[0]));
        assert!(
            version("application/x-protobuf;proto=io.prometheus.write.v2.Request;mode=stateless")
                .is_err()
        );
    }

    #[test]
    fn v2_fast_path_decodes_st_and_plain_batches_identically_to_prost() {
        use wire::*;
        for with_st in [false, true] {
            for n in [1usize, 7, 8, 9, 25] {
                let samples: Vec<Sample> = (0..n)
                    .map(|i| Sample {
                        value: (i as f64 + 1.25) * 3.5,
                        timestamp: 1_734_572_831_153 + (i as i64) * 15_000,
                        start_timestamp: if with_st {
                            1_734_500_000_000 + (i as i64) * 1_000
                        } else {
                            0
                        },
                    })
                    .collect();
                let req = WriteRequestV2 {
                    symbols: vec![
                        "".into(),
                        NAME.into(),
                        "http_requests_total".into(),
                        "env".into(),
                        "prod".into(),
                    ],
                    timeseries: vec![TimeSeriesV2 {
                        labels_refs: vec![1, 2, 3, 4],
                        samples: samples.clone(),
                        ..Default::default()
                    }],
                };
                let body = req.encode_to_vec();
                let fast = float_v2(&body).unwrap().unwrap();
                assert_eq!(fast.len(), n);
                for (p, s) in fast.points.iter().zip(&samples) {
                    let sr = fast.sample(p);
                    assert_eq!(sr.ts, s.timestamp);
                    assert_eq!(sr.bits, s.value.to_bits());
                    assert_eq!(sr.start_ns(), (s.start_timestamp as u64) * 1_000_000);
                }
            }
        }
    }

    #[test]
    fn rejects_overflowing_10_byte_varints_identically_to_prost() {
        // 10th byte > 1 overflows u64 in protobuf varint encoding (must reject just like prost).
        let mut bad_varint = [0x80u8; 10];
        bad_varint[9] = 0x02;
        let mut sample = vec![9];
        sample.extend_from_slice(&1.5f64.to_le_bytes());
        sample.push(16);
        sample.extend_from_slice(&bad_varint);
        let mut lbl = vec![10, 8];
        lbl.extend_from_slice(b"__name__");
        lbl.extend_from_slice(&[18, 1, b'm']);
        let mut ts = vec![10, lbl.len() as u8];
        ts.extend_from_slice(&lbl);
        ts.push(18);
        ts.push(sample.len() as u8);
        ts.extend_from_slice(&sample);
        let mut req_v1 = vec![10, ts.len() as u8];
        req_v1.extend_from_slice(&ts);
        assert!(wire::WriteRequest::decode(req_v1.as_slice()).is_err());
        assert!(decode_protobuf(&req_v1, Version::V1).is_err());

        // Same overflowing varint in v2 sample timestamp.
        let mut ts_v2 = vec![10, 2, 1, 2, 18, sample.len() as u8];
        ts_v2.extend_from_slice(&sample);
        let mut req_v2 = vec![34, 0, 34, 8];
        req_v2.extend_from_slice(b"__name__");
        req_v2.extend_from_slice(&[34, 1, b'm', 42, ts_v2.len() as u8]);
        req_v2.extend_from_slice(&ts_v2);
        assert!(wire::WriteRequestV2::decode(req_v2.as_slice()).is_err());
        assert!(decode_protobuf(&req_v2, Version::V2).is_err());
    }

    #[test]
    fn v2_interleaved_symbols_after_timeseries_fall_back_cleanly() {
        use wire::*;
        // Valid protobuf v2 wire message with symbols (tag 34) interleaved after timeseries (tag 42).
        let ts = TimeSeriesV2 {
            labels_refs: vec![1, 2],
            samples: vec![Sample {
                timestamp: 1_700_000_000_000,
                value: 42.25,
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let mut body = Vec::new();
        // Symbol 0 ("") before timeseries, then timeseries referencing symbols 1 & 2, then symbols 1 & 2!
        body.extend_from_slice(&[34, 0]);
        body.push(42);
        body.push(ts.len() as u8);
        body.extend_from_slice(&ts);
        for s in [NAME.as_bytes(), b"interleaved_v2"] {
            body.push(34);
            body.push(s.len() as u8);
            body.extend_from_slice(s);
        }
        assert!(float_v2(&body).is_none());
        let batch = decode_protobuf(&body, Version::V2).unwrap();
        assert_eq!(batch.len(), 1);
        let sr = batch.sample(&batch.points[0]);
        assert_eq!((sr.ts, sr.bits), (1_700_000_000_000, 42.25f64.to_bits()));
        assert_eq!(
            crate::model::label(batch.key_bytes(batch.points[0].key), NAME),
            "interleaved_v2"
        );
    }

    #[test]
    fn remote_write_v1_and_v2_exemplars_respect_store_drop_and_reject_modes() {
        use wire::*;
        let v1_body = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: NAME.into(),
                        value: "http_request_duration_seconds_bucket".into(),
                    },
                    Label {
                        name: "le".into(),
                        value: "0.5".into(),
                    },
                ],
                samples: vec![Sample {
                    value: 42.0,
                    timestamp: 1_700_000_000_000,
                    ..Default::default()
                }],
                exemplars: vec![Exemplar {
                    labels: vec![
                        Label {
                            name: "trace_id".into(),
                            value: "abc123".into(),
                        },
                        Label {
                            name: "span_id".into(),
                            value: "def456".into(),
                        },
                    ],
                    value: 0.412,
                    timestamp: 1_700_000_000_100,
                }],
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();

        // Store mode (default) extracts labels, value, and timestamp.
        let (batch, exs, dropped) =
            decode_protobuf_with_exemplars(&v1_body, Version::V1, ExemplarMode::Store).unwrap();
        assert_eq!(batch.len(), 1);
        assert_eq!(dropped, 0);
        assert_eq!(exs.len(), 1);
        assert_eq!(exs[0].ts_ms, 1_700_000_000_100);
        assert_eq!(exs[0].value, 0.412);
        assert!(
            exs[0]
                .exemplar_labels
                .contains(&("trace_id".into(), "abc123".into()))
        );
        assert!(
            exs[0]
                .exemplar_labels
                .contains(&("span_id".into(), "def456".into()))
        );
        // Default decode_protobuf never rejects exemplars.
        assert_eq!(decode_protobuf(&v1_body, Version::V1).unwrap().len(), 1);

        // Drop mode keeps samples and drops exemplars cleanly.
        let (batch_d, exs_d, dropped_d) =
            decode_protobuf_with_exemplars(&v1_body, Version::V1, ExemplarMode::Drop).unwrap();
        assert_eq!(batch_d.len(), 1);
        assert!(exs_d.is_empty());
        assert_eq!(dropped_d, 1);

        // Reject mode errors.
        assert!(
            decode_protobuf_with_exemplars(&v1_body, Version::V1, ExemplarMode::Reject).is_err()
        );

        // Remote Write v2 with symbol table references in ExemplarV2.
        let v2_body = WriteRequestV2 {
            symbols: vec![
                "".into(),
                NAME.into(),
                "rpc_latency_seconds".into(),
                "method".into(),
                "GET".into(),
                "trace_id".into(),
                "0123456789abcdef".into(),
            ],
            timeseries: vec![TimeSeriesV2 {
                labels_refs: vec![1, 2, 3, 4],
                samples: vec![Sample {
                    value: 9.0,
                    timestamp: 1_700_000_005_000,
                    ..Default::default()
                }],
                exemplars: vec![ExemplarV2 {
                    labels_refs: vec![5, 6],
                    value: 0.25,
                    timestamp: 1_700_000_005_050,
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();

        let (b2, ex2, d2) =
            decode_protobuf_with_exemplars(&v2_body, Version::V2, ExemplarMode::Store).unwrap();
        assert_eq!(b2.len(), 1);
        assert_eq!(d2, 0);
        assert_eq!(ex2.len(), 1);
        assert_eq!(
            ex2[0].exemplar_labels,
            vec![("trace_id".into(), "0123456789abcdef".into())]
        );
        assert_eq!(ex2[0].value, 0.25);
        assert_eq!(ex2[0].ts_ms, 1_700_000_005_050);

        let (b2d, ex2d, d2d) =
            decode_protobuf_with_exemplars(&v2_body, Version::V2, ExemplarMode::Drop).unwrap();
        assert_eq!(b2d.len(), 1);
        assert!(ex2d.is_empty());
        assert_eq!(d2d, 1);

        assert!(
            decode_protobuf_with_exemplars(&v2_body, Version::V2, ExemplarMode::Reject).is_err()
        );
    }

    #[test]
    fn remote_write_v1_and_v2_exemplar_dos_bounds_and_special_floats() {
        use wire::*;

        // 1. V1: reject > MAX_EXEMPLAR_LABELS, > MAX_EXEMPLAR_LABEL_BYTES, and duplicate label names.
        let mk_v1 = |ex_labels: Vec<Label>| {
            WriteRequest {
                timeseries: vec![TimeSeries {
                    labels: vec![Label {
                        name: NAME.into(),
                        value: "ex_dos_v1".into(),
                    }],
                    samples: vec![Sample {
                        value: 1.0,
                        timestamp: 1_700_000_000_000,
                        ..Default::default()
                    }],
                    exemplars: vec![Exemplar {
                        labels: ex_labels,
                        value: 1.0,
                        timestamp: 1_700_000_000_000,
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }
            .encode_to_vec()
        };
        let too_many = (0..=MAX_EXEMPLAR_LABELS)
            .map(|i| Label {
                name: format!("k{i}"),
                value: "v".into(),
            })
            .collect();
        assert!(
            decode_protobuf_with_exemplars(&mk_v1(too_many), Version::V1, ExemplarMode::Store)
                .is_err()
        );

        let too_large = vec![Label {
            name: "trace_id".into(),
            value: "a".repeat(MAX_EXEMPLAR_LABEL_BYTES),
        }];
        assert!(
            decode_protobuf_with_exemplars(&mk_v1(too_large), Version::V1, ExemplarMode::Store)
                .is_err()
        );

        let dup = vec![
            Label {
                name: "trace_id".into(),
                value: "a".into(),
            },
            Label {
                name: "trace_id".into(),
                value: "b".into(),
            },
        ];
        assert!(
            decode_protobuf_with_exemplars(&mk_v1(dup), Version::V1, ExemplarMode::Store).is_err()
        );

        // 2. V1: per-series flood cap drops excess exemplars without dropping healthy samples,
        //    and NaN / ±Inf exemplar values decode safely.
        let mut flood_exs: Vec<Exemplar> = (0..MAX_EXEMPLARS_PER_SERIES + 150)
            .map(|i| Exemplar {
                labels: vec![Label {
                    name: "trace_id".into(),
                    value: format!("t{i}"),
                }],
                value: match i {
                    0 => f64::NAN,
                    1 => f64::INFINITY,
                    2 => f64::NEG_INFINITY,
                    3 => f64::MIN,
                    4 => f64::MAX,
                    _ => i as f64,
                },
                timestamp: 1_700_000_000_000 + i as i64,
            })
            .collect();
        let flood_v1 = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![Label {
                    name: NAME.into(),
                    value: "ex_flood_v1".into(),
                }],
                samples: vec![Sample {
                    value: 42.0,
                    timestamp: 1_700_000_000_000,
                    ..Default::default()
                }],
                exemplars: std::mem::take(&mut flood_exs),
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let (b1, ex1, drop1) =
            decode_protobuf_with_exemplars(&flood_v1, Version::V1, ExemplarMode::Store).unwrap();
        assert_eq!(b1.len(), 1);
        assert_eq!(ex1.len(), MAX_EXEMPLARS_PER_SERIES);
        assert_eq!(drop1, 150);
        assert!(ex1[0].value.is_nan());
        assert_eq!(ex1[1].value, f64::INFINITY);
        assert_eq!(ex1[2].value, f64::NEG_INFINITY);
        assert_eq!(ex1[3].value.to_bits(), f64::MIN.to_bits());
        assert_eq!(ex1[4].value.to_bits(), f64::MAX.to_bits());

        // 2b. V1: per-request flood cap across many series stops at MAX_EXEMPLARS_PER_REQUEST.
        let req_flood_v1 = WriteRequest {
            timeseries: (0..25usize)
                .map(|s| TimeSeries {
                    labels: vec![
                        Label {
                            name: NAME.into(),
                            value: "ex_req_flood".into(),
                        },
                        Label {
                            name: "s".into(),
                            value: s.to_string(),
                        },
                    ],
                    samples: vec![Sample {
                        value: s as f64,
                        timestamp: 1_700_000_000_000,
                        ..Default::default()
                    }],
                    exemplars: (0..MAX_EXEMPLARS_PER_SERIES)
                        .map(|i| Exemplar {
                            labels: vec![Label {
                                name: "trace_id".into(),
                                value: format!("t{s}_{i}"),
                            }],
                            value: i as f64,
                            timestamp: 1_700_000_000_000 + i as i64,
                        })
                        .collect(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
        .encode_to_vec();
        let (brf, exrf, drf) =
            decode_protobuf_with_exemplars(&req_flood_v1, Version::V1, ExemplarMode::Store)
                .unwrap();
        assert_eq!(brf.len(), 25);
        assert_eq!(exrf.len(), MAX_EXEMPLARS_PER_REQUEST);
        assert_eq!(
            drf,
            25 * MAX_EXEMPLARS_PER_SERIES - MAX_EXEMPLARS_PER_REQUEST
        );

        // 3. V2: reject > MAX_EXEMPLAR_LABEL_BYTES & duplicate labels via symbol table,
        //    and bound V2 symbol-table memory amplification across many series/exemplars.
        let big_val = "z".repeat(MAX_EXEMPLAR_LABEL_BYTES + 1);
        let bad_v2 = WriteRequestV2 {
            symbols: vec![
                "".into(),
                NAME.into(),
                "m".into(),
                "trace_id".into(),
                big_val,
            ],
            timeseries: vec![TimeSeriesV2 {
                labels_refs: vec![1, 2],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: 1_700_000_000_000,
                    ..Default::default()
                }],
                exemplars: vec![ExemplarV2 {
                    labels_refs: vec![3, 4],
                    value: 1.0,
                    timestamp: 1_700_000_000_000,
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();
        assert!(decode_protobuf_with_exemplars(&bad_v2, Version::V2, ExemplarMode::Store).is_err());

        let dup_v2 = WriteRequestV2 {
            symbols: vec![
                "".into(),
                NAME.into(),
                "m".into(),
                "trace_id".into(),
                "a".into(),
            ],
            timeseries: vec![TimeSeriesV2 {
                labels_refs: vec![1, 2],
                samples: vec![Sample {
                    value: 1.0,
                    timestamp: 1_700_000_000_000,
                    ..Default::default()
                }],
                exemplars: vec![ExemplarV2 {
                    labels_refs: vec![3, 4, 3, 4],
                    value: 1.0,
                    timestamp: 1_700_000_000_000,
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();
        assert!(decode_protobuf_with_exemplars(&dup_v2, Version::V2, ExemplarMode::Store).is_err());

        // V2 amplification bomb: large 40 KiB series label cloned across 1000 exemplars stays bounded
        // by MAX_EXEMPLARS_PER_SERIES and MAX_REQUEST_EXEMPLAR_BYTES.
        let wide_series_val = "s".repeat(40_000);
        let amp_v2 = WriteRequestV2 {
            symbols: vec![
                "".into(),
                NAME.into(),
                "amp_metric".into(),
                "big".into(),
                wide_series_val,
                "trace_id".into(),
                "tr".into(),
            ],
            timeseries: (0..4u32)
                .map(|s| TimeSeriesV2 {
                    labels_refs: vec![1, 2, 3, 4],
                    samples: vec![Sample {
                        value: s as f64,
                        timestamp: 1_700_000_000_000 + s as i64 * 1000,
                        ..Default::default()
                    }],
                    exemplars: (0..300)
                        .map(|i| ExemplarV2 {
                            labels_refs: vec![5, 6],
                            value: i as f64,
                            timestamp: 1_700_000_000_000 + i as i64,
                        })
                        .collect(),
                    ..Default::default()
                })
                .collect(),
        }
        .encode_to_vec();
        let (b_amp, ex_amp, drop_amp) =
            decode_protobuf_with_exemplars(&amp_v2, Version::V2, ExemplarMode::Store).unwrap();
        assert_eq!(b_amp.len(), 4);
        assert!(ex_amp.len() <= MAX_EXEMPLARS_PER_REQUEST);
        assert!(ex_amp.len() * 40_000 <= MAX_REQUEST_EXEMPLAR_BYTES + 40_000);
        assert_eq!(ex_amp.len() + drop_amp, 4 * 300);
    }

    #[test]
    fn zstd_roundtrip_rw_v1_and_v2_with_exemplars_and_bit_exact_floats() {
        use std::io::Write as _;
        use wire::*;

        let neg_val = -42.25f64;
        let stale_nan = f64::from_bits(0x7ff0_0000_0000_0002u64);

        // 1. RW v1 compressed with Zstd (bulk)
        let v1_req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels: vec![
                    Label {
                        name: NAME.into(),
                        value: "zstd_v1_metric".into(),
                    },
                    Label {
                        name: "env".into(),
                        value: "prod".into(),
                    },
                ],
                samples: vec![
                    Sample {
                        value: 123.75,
                        timestamp: 1_734_572_831_000,
                        ..Default::default()
                    },
                    Sample {
                        value: neg_val,
                        timestamp: 1_734_572_846_000,
                        ..Default::default()
                    },
                    Sample {
                        value: stale_nan,
                        timestamp: 1_734_572_861_000,
                        ..Default::default()
                    },
                ],
                exemplars: vec![Exemplar {
                    labels: vec![Label {
                        name: "trace_id".into(),
                        value: "zstdv1trace".into(),
                    }],
                    value: 0.42,
                    timestamp: 1_734_572_831_000,
                }],
                ..Default::default()
            }],
            metadata: vec![MetricMetadata {
                kind: 1,
                metric_family_name: "zstd_v1_metric".into(),
                help: "v1 zstd counter".into(),
                unit: "1".into(),
            }],
        };
        let v1_raw = v1_req.encode_to_vec();
        let v1_zstd = compress(&v1_raw, WireCompression::Zstd).unwrap();
        let dec_v1 = decode_with_exemplars_compressed(
            &v1_zstd,
            Version::V1,
            WireCompression::Zstd,
            1 << 20,
            ExemplarMode::Store,
        )
        .unwrap();
        assert_eq!(dec_v1.decoded_bytes, v1_raw.len());
        assert_eq!(dec_v1.batch.len(), 3);
        assert_eq!(
            dec_v1.batch.sample(&dec_v1.batch.points[0]).bits,
            123.75f64.to_bits()
        );
        assert_eq!(
            dec_v1.batch.sample(&dec_v1.batch.points[1]).bits,
            neg_val.to_bits()
        );
        assert_eq!(
            dec_v1.batch.sample(&dec_v1.batch.points[2]).bits,
            stale_nan.to_bits()
        );
        assert_eq!(dec_v1.exemplars.len(), 1);
        assert_eq!(
            dec_v1.exemplars[0].exemplar_labels,
            vec![("trace_id".into(), "zstdv1trace".into())]
        );
        assert!(dec_v1.batch.metadata.contains_key("zstd_v1_metric"));

        // 2. RW v2 compressed with both bulk Zstd AND streaming Zstd (unknown frame content size)
        let v2_req = WriteRequestV2 {
            symbols: vec![
                "".into(),
                NAME.into(),
                "zstd_v2_metric".into(),
                "service".into(),
                "billing".into(),
                "trace_id".into(),
                "zstdv2trace".into(),
            ],
            timeseries: vec![TimeSeriesV2 {
                labels_refs: vec![1, 2, 3, 4],
                samples: vec![
                    Sample {
                        value: 99.5,
                        timestamp: 1_734_572_900_000,
                        start_timestamp: 1_734_570_000_000,
                    },
                    Sample {
                        value: stale_nan,
                        timestamp: 1_734_572_915_000,
                        start_timestamp: 1_734_570_000_000,
                    },
                ],
                exemplars: vec![ExemplarV2 {
                    labels_refs: vec![5, 6],
                    value: 99.5,
                    timestamp: 1_734_572_900_000,
                }],
                ..Default::default()
            }],
        };
        let v2_raw = v2_req.encode_to_vec();
        let v2_bulk = compress(&v2_raw, WireCompression::Zstd).unwrap();
        let mut stream_enc = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
        stream_enc.write_all(&v2_raw).unwrap();
        let v2_stream = stream_enc.finish().unwrap();

        for payload in [&v2_bulk, &v2_stream] {
            let dec_v2 = decode_with_exemplars_compressed(
                payload,
                Version::V2,
                WireCompression::Zstd,
                1 << 20,
                ExemplarMode::Store,
            )
            .unwrap();
            assert_eq!(dec_v2.decoded_bytes, v2_raw.len());
            assert_eq!(dec_v2.batch.len(), 2);
            let s0 = dec_v2.batch.sample(&dec_v2.batch.points[0]);
            let s1 = dec_v2.batch.sample(&dec_v2.batch.points[1]);
            assert_eq!(s0.bits, 99.5f64.to_bits());
            assert_eq!(s0.start_ns(), 1_734_570_000_000u64 * 1_000_000);
            assert_eq!(s1.bits, stale_nan.to_bits());
            assert_eq!(dec_v2.exemplars.len(), 1);
            assert_eq!(
                dec_v2.exemplars[0].exemplar_labels,
                vec![("trace_id".into(), "zstdv2trace".into())]
            );
        }

        // Backwards-compatible default decode() still expects Snappy.
        let v1_snappy = compress(&v1_raw, WireCompression::Snappy).unwrap();
        assert_eq!(decode(&v1_snappy, Version::V1, 1 << 20).unwrap().len(), 3);
    }

    #[test]
    fn zstd_decompression_bomb_rejected_without_oom() {
        // 8 MiB of zeros compresses to < 1 KiB in Zstd (> 8000x ratio).
        let bomb_raw = vec![0u8; 8 * 1024 * 1024];
        let zstd_bomb = compress(&bomb_raw, WireCompression::Zstd).unwrap();
        assert!(zstd_bomb.len() < 2048);

        let limit = 64 * 1024;
        let err = decompress(&zstd_bomb, WireCompression::Zstd, limit).unwrap_err();
        assert!(err.is::<PayloadTooLarge>(), "unexpected error: {err:#}");

        let err2 = match decode_with_exemplars_compressed(
            &zstd_bomb,
            Version::V2,
            WireCompression::Zstd,
            limit,
            ExemplarMode::Store,
        ) {
            Err(e) => e,
            Ok(_) => panic!("expected Zstd decompression bomb to fail"),
        };
        assert!(err2.is::<PayloadTooLarge>(), "unexpected error: {err2:#}");

        // Exact limit boundary: `limit` bytes succeeds, `limit + 1` bytes fails with PayloadTooLarge.
        let exact = compress(&vec![b'a'; 1024], WireCompression::Zstd).unwrap();
        assert_eq!(
            decompress(&exact, WireCompression::Zstd, 1024)
                .unwrap()
                .len(),
            1024
        );
        let over = compress(&vec![b'a'; 1025], WireCompression::Zstd).unwrap();
        assert!(
            decompress(&over, WireCompression::Zstd, 1024)
                .unwrap_err()
                .is::<PayloadTooLarge>()
        );

        // Empty and corrupt Zstd inputs fail cleanly without panicking and without PayloadTooLarge.
        let empty_err = decompress(&[], WireCompression::Zstd, 1024).unwrap_err();
        assert!(!empty_err.is::<PayloadTooLarge>());
        let corrupt_err = decompress(b"not-a-zstd-frame", WireCompression::Zstd, 1024).unwrap_err();
        assert!(!corrupt_err.is::<PayloadTooLarge>());

        // Snappy bomb also produces PayloadTooLarge consistently.
        let snappy_bomb = compress(&vec![0u8; 256 * 1024], WireCompression::Snappy).unwrap();
        assert!(
            decompress(&snappy_bomb, WireCompression::Snappy, limit)
                .unwrap_err()
                .is::<PayloadTooLarge>()
        );
    }
}
