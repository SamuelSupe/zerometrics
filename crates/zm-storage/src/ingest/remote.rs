use super::histogram::validate;
use crate::{
    model::{Batch, HISTOGRAM, Labels, MAX_LABELS, Metadata, MetricKind, NAME, SampleRef},
    wire::{self, Histogram, Sample},
};
use anyhow::{Context, Result, bail, ensure};
use prost::Message;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Version {
    V1,
    V2,
}

pub fn version(content_type: &str) -> Result<Version> {
    let mut fields = content_type.split(';').map(str::trim);
    ensure!(
        fields
            .next()
            .is_some_and(|s| s.eq_ignore_ascii_case("application/x-protobuf")),
        "expected application/x-protobuf"
    );
    let mut version = Version::V1;
    for param in fields {
        let Some((k, v)) = param.split_once('=') else {
            continue;
        };
        let v = v.trim().trim_matches('"');
        match k.trim() {
            "proto" => {
                version = match v {
                    "prometheus.WriteRequest" => Version::V1,
                    "io.prometheus.write.v2.Request" => Version::V2,
                    _ => bail!("unsupported Remote Write message"),
                }
            }
            "mode" => ensure!(v == "none", "unsupported Remote Write mode"),
            _ => {}
        }
    }
    Ok(version)
}

pub fn decode(input: &[u8], version: Version, max: usize) -> Result<Batch> {
    decode_sized(input, version, max).map(|(batch, _)| batch)
}
pub fn decode_sized(input: &[u8], version: Version, max: usize) -> Result<(Batch, usize)> {
    ensure!(
        snap::raw::decompress_len(input)? <= max,
        "uncompressed request too large"
    );
    let bytes = snap::raw::Decoder::new().decompress_vec(input)?;
    Ok((decode_protobuf(&bytes, version)?, bytes.len()))
}

#[inline]
fn varint(data: &mut &[u8]) -> Option<usize> {
    let (&first, rest) = data.split_first()?;
    if first < 128 {
        *data = rest;
        Some(first as usize)
    } else {
        prost::encoding::decode_varint(data)
            .ok()
            .and_then(|v| v.try_into().ok())
    }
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
    let (&field, rest) = data.split_first()?;
    if field != expect {
        return None;
    }
    *data = rest;
    Some(())
}

#[inline]
fn label_part<'a>(b: &mut &'a [u8], key: u8) -> Option<&'a [u8]> {
    tag(b, key)?;
    bytes(b)
}

// Borrow the canonical, common v1 layout directly from the Snappy buffer.
// Any other field order, metadata, histograms or unknown fields use prost.
fn float_v1(mut data: &[u8]) -> Option<Result<Batch>> {
    let mut batch = Batch::with_capacity((data.len() / 120).min(32768));
    let mut labels = smallvec::SmallVec::<[(&[u8], &[u8]); 12]>::new();
    while !data.is_empty() {
        tag(&mut data, 10)?;
        let mut ts = bytes(&mut data)?;
        labels.clear();
        while ts.first() == Some(&10) {
            ts = &ts[1..];
            let mut l = bytes(&mut ts)?;
            let k = label_part(&mut l, 10)?;
            let v = if l.is_empty() {
                &b""[..]
            } else {
                label_part(&mut l, 18)?
            };
            if !l.is_empty() || labels.len() == MAX_LABELS {
                return None;
            }
            labels.push((k, v));
        }
        let key = batch.wire_key(&labels)?;
        if ts.is_empty() {
            return None;
        }
        while !ts.is_empty() {
            #[cfg(zero_native)]
            if crate::kernel::remote::group(&mut batch, key, &mut ts) {
                continue;
            }
            tag(&mut ts, 18)?;
            let mut p = bytes(&mut ts)?;
            let bits = if p.first() == Some(&9) {
                let word = u64::from_le_bytes(p.get(1..9)?.try_into().ok()?);
                p = &p[9..];
                word
            } else {
                0
            };
            let t = if p.is_empty() {
                0
            } else {
                tag(&mut p, 16)?;
                varint(&mut p)? as i64
            };
            if !p.is_empty() {
                return None;
            }
            if let Err(e) = batch.push(
                key,
                SampleRef {
                    ts: t,
                    bits,
                    detail: &[],
                },
            ) {
                return Some(Err(e));
            }
        }
    }
    Some(Ok(batch))
}

// Borrow the canonical, common v2 layout directly from the Snappy buffer.
// Reuses `zm_rw_samples` for non-ST samples and `zm_rw_v2_samples` for ST-bearing samples.
// Any histograms, metadata, exemplars, out-of-order labels, or unknown fields fall back to prost.
fn float_v2(mut data: &[u8]) -> Option<Result<Batch>> {
    let mut symbols: Vec<&[u8]> = Vec::new();
    while data.first() == Some(&34) {
        data = &data[1..];
        let s = bytes(&mut data)?;
        if !crate::kernel::ascii(s) && std::str::from_utf8(s).is_err() {
            return None;
        }
        symbols.push(s);
    }
    if symbols.first().is_none_or(|s| !s.is_empty()) {
        return None;
    }
    let mut batch = Batch::with_capacity((data.len() / 64).min(32768));
    let mut labels = smallvec::SmallVec::<[(&[u8], &[u8]); 12]>::new();
    while !data.is_empty() {
        tag(&mut data, 42)?;
        let mut ts = bytes(&mut data)?;
        labels.clear();
        while let Some(&first) = ts.first() {
            if first == 10 {
                ts = &ts[1..];
                let mut refs = bytes(&mut ts)?;
                while !refs.is_empty() {
                    let k = *symbols.get(varint(&mut refs)?)?;
                    let v = *symbols.get(varint(&mut refs)?)?;
                    if labels.len() == MAX_LABELS {
                        return None;
                    }
                    labels.push((k, v));
                }
            } else if first == 8 {
                ts = &ts[1..];
                let k = *symbols.get(varint(&mut ts)?)?;
                tag(&mut ts, 8)?;
                let v = *symbols.get(varint(&mut ts)?)?;
                if labels.len() == MAX_LABELS {
                    return None;
                }
                labels.push((k, v));
            } else {
                break;
            }
        }
        let key = batch.wire_key(&labels)?;
        if ts.is_empty() {
            return None;
        }
        while !ts.is_empty() {
            #[cfg(zero_native)]
            if crate::kernel::remote::group(&mut batch, key, &mut ts)
                || crate::kernel::remote::group_v2_st(&mut batch, key, &mut ts)
            {
                continue;
            }
            tag(&mut ts, 18)?;
            let mut p = bytes(&mut ts)?;
            let bits = if p.first() == Some(&9) {
                let word = u64::from_le_bytes(p.get(1..9)?.try_into().ok()?);
                p = &p[9..];
                word
            } else {
                0
            };
            let t = if p.first() == Some(&16) {
                p = &p[1..];
                varint(&mut p)? as i64
            } else {
                0
            };
            let st_ms = if p.first() == Some(&24) {
                p = &p[1..];
                varint(&mut p)? as i64
            } else {
                0
            };
            if !p.is_empty() {
                return None;
            }
            let push_res = if st_ms == 0 {
                batch.push(
                    key,
                    SampleRef {
                        ts: t,
                        bits,
                        detail: &[],
                    },
                )
            } else {
                match start_nanos(st_ms) {
                    Ok(start_ns) => {
                        batch.push_timed(key, t, f64::from_bits(bits), start_ns, 0, 0, &[])
                    }
                    Err(e) => Err(e),
                }
            };
            if let Err(e) = push_res {
                return Some(Err(e));
            }
        }
    }
    Some(Ok(batch))
}

pub fn decode_protobuf(data: &[u8], version: Version) -> Result<Batch> {
    match version {
        Version::V1 => {
            if let Some(batch) = float_v1(data) {
                return batch;
            }
            let req = wire::WriteRequest::decode(data)?;
            ensure!(
                data.is_empty() || !req.timeseries.is_empty() || !req.metadata.is_empty(),
                "no Remote Write v1 fields"
            );
            let mut batch = Batch::with_capacity(req.timeseries.len());
            for meta in req.metadata {
                ensure!(!meta.metric_family_name.is_empty(), "missing metric family");
                batch.metadata.insert(
                    meta.metric_family_name,
                    Metadata {
                        kind: MetricKind::from_wire(meta.kind),
                        help: meta.help,
                        unit: meta.unit,
                    },
                );
            }
            for ts in req.timeseries {
                ensure!(ts.exemplars.is_empty(), "exemplar storage is not enabled");
                let mut labels: Labels = ts
                    .labels
                    .iter()
                    .map(|l| (l.name.as_str(), l.value.as_str()))
                    .collect();
                add_series(&mut batch, &mut labels, ts.samples, ts.histograms, version)?;
            }
            Ok(batch)
        }
        Version::V2 => {
            if let Some(batch) = float_v2(data) {
                return batch;
            }
            let req = wire::WriteRequestV2::decode(data)?;
            ensure!(
                req.symbols.first().is_some_and(|s| s.is_empty()),
                "v2 symbol zero must be the empty string"
            );
            let get = |i: u32| {
                req.symbols
                    .get(i as usize)
                    .map(String::as_str)
                    .context("unknown v2 symbol")
            };
            let mut batch = Batch::with_capacity(req.timeseries.len());
            for ts in req.timeseries {
                ensure!(ts.exemplars.is_empty(), "exemplar storage is not enabled");
                ensure!(
                    ts.labels_refs.len().is_multiple_of(2)
                        && ts.labels_refs.len() <= 2 * MAX_LABELS,
                    "invalid v2 label refs"
                );
                ensure!(
                    ts.samples.is_empty() != ts.histograms.is_empty(),
                    "v2 series requires either samples or histograms"
                );
                let mut labels = Labels::new();
                for &[name, value] in ts.labels_refs.as_chunks::<2>().0 {
                    labels.push((get(name)?, get(value)?));
                }
                if let Some(meta) = ts.metadata {
                    let name = labels
                        .iter()
                        .find_map(|(k, v)| (*k == NAME).then_some(*v))
                        .context("missing metric name")?;
                    if !batch.metadata.contains_key(name) {
                        batch.metadata.insert(
                            name.to_owned(),
                            Metadata {
                                kind: MetricKind::from_wire(meta.kind),
                                help: get(meta.help_ref)?.into(),
                                unit: get(meta.unit_ref)?.into(),
                            },
                        );
                    }
                }
                add_series(&mut batch, &mut labels, ts.samples, ts.histograms, version)?;
            }
            Ok(batch)
        }
    }
}

fn add_series(
    batch: &mut Batch,
    labels: &mut Labels<'_>,
    samples: Vec<Sample>,
    histograms: Vec<Histogram>,
    version: Version,
) -> Result<()> {
    let key = batch.key(labels)?;
    for sample in samples {
        let start = if version == Version::V2 {
            start_nanos(sample.start_timestamp)?
        } else {
            0
        };
        batch.push_timed(key, sample.timestamp, sample.value, start, 0, 0, &[])?;
    }
    for mut hist in histograms {
        ensure!(
            version == Version::V2 || hist.schema != -53,
            "custom-bucket histograms require Remote Write v2"
        );
        validate(&hist)?;
        let ts = std::mem::take(&mut hist.timestamp);
        let start = start_nanos(std::mem::take(&mut hist.start_timestamp))?;
        batch.push_timed(
            key,
            ts,
            hist.sum,
            start,
            0,
            HISTOGRAM,
            &hist.encode_to_vec(),
        )?;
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
                labels.reverse()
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
                // prost omits both signs of zero when encoding doubles.
                // Put an explicit -0 on the wire without changing the shape.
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
}
