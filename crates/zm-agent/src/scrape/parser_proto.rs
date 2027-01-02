//! Zero-panic Prometheus Protobuf Exposition (`proto=io.prometheus.client.MetricFamily`,
//! varint length-delimited) parser decoding gauges, counters, untyped, summaries,
//! classic histograms, and Native Histograms + Exemplars into [`AgentBatch`].

use crate::http_util::decompress_bounded;
use crate::model::{
    AgentBatch, Label, SeriesExemplar, SeriesHistogram, SeriesMetadata, SeriesSample,
    normalize_labels,
};
use crate::scrape::parser_text::{DEFAULT_MAX_SCRAPE_BYTES, ScrapeParseLimits};
use anyhow::{Context, Result, bail, ensure};
use prost::Message as _;

const MAX_METRIC_FAMILIES: usize = 100_000;
const MAX_EXEMPLAR_LABELS: usize = 32;

/// Minimal `google.protobuf.Timestamp` wire layout.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoTimestamp {
    #[prost(int64, tag = "1")]
    pub seconds: i64,
    #[prost(int32, tag = "2")]
    pub nanos: i32,
}

impl ProtoTimestamp {
    pub fn to_ms(&self) -> i64 {
        self.seconds
            .saturating_mul(1_000)
            .saturating_add(i64::from(self.nanos / 1_000_000))
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoLabelPair {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub value: Option<String>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoGauge {
    #[prost(double, optional, tag = "1")]
    pub value: Option<f64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoCounter {
    #[prost(double, optional, tag = "1")]
    pub value: Option<f64>,
    #[prost(message, optional, tag = "2")]
    pub exemplar: Option<ProtoExemplar>,
    #[prost(message, optional, tag = "3")]
    pub created_timestamp: Option<ProtoTimestamp>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoQuantile {
    #[prost(double, optional, tag = "1")]
    pub quantile: Option<f64>,
    #[prost(double, optional, tag = "2")]
    pub value: Option<f64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoSummary {
    #[prost(uint64, optional, tag = "1")]
    pub sample_count: Option<u64>,
    #[prost(double, optional, tag = "2")]
    pub sample_sum: Option<f64>,
    #[prost(message, repeated, tag = "3")]
    pub quantile: Vec<ProtoQuantile>,
    #[prost(message, optional, tag = "4")]
    pub created_timestamp: Option<ProtoTimestamp>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoUntyped {
    #[prost(double, optional, tag = "1")]
    pub value: Option<f64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoExemplar {
    #[prost(message, repeated, tag = "1")]
    pub label: Vec<ProtoLabelPair>,
    #[prost(double, optional, tag = "2")]
    pub value: Option<f64>,
    #[prost(message, optional, tag = "3")]
    pub timestamp: Option<ProtoTimestamp>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoBucket {
    #[prost(uint64, optional, tag = "1")]
    pub cumulative_count: Option<u64>,
    #[prost(double, optional, tag = "2")]
    pub upper_bound: Option<f64>,
    #[prost(message, optional, tag = "3")]
    pub exemplar: Option<ProtoExemplar>,
    #[prost(double, optional, tag = "4")]
    pub cumulative_count_float: Option<f64>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoBucketSpan {
    #[prost(sint32, optional, tag = "1")]
    pub offset: Option<i32>,
    #[prost(uint32, optional, tag = "2")]
    pub length: Option<u32>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoHistogram {
    #[prost(uint64, optional, tag = "1")]
    pub sample_count: Option<u64>,
    #[prost(double, optional, tag = "2")]
    pub sample_sum: Option<f64>,
    #[prost(message, repeated, tag = "3")]
    pub bucket: Vec<ProtoBucket>,
    #[prost(double, optional, tag = "4")]
    pub sample_count_float: Option<f64>,
    #[prost(sint32, optional, tag = "5")]
    pub schema: Option<i32>,
    #[prost(double, optional, tag = "6")]
    pub zero_threshold: Option<f64>,
    #[prost(uint64, optional, tag = "7")]
    pub zero_count: Option<u64>,
    #[prost(double, optional, tag = "8")]
    pub zero_count_float: Option<f64>,
    #[prost(message, repeated, tag = "9")]
    pub negative_span: Vec<ProtoBucketSpan>,
    #[prost(sint64, repeated, tag = "10")]
    pub negative_delta: Vec<i64>,
    #[prost(double, repeated, tag = "11")]
    pub negative_count: Vec<f64>,
    #[prost(message, repeated, tag = "12")]
    pub positive_span: Vec<ProtoBucketSpan>,
    #[prost(sint64, repeated, tag = "13")]
    pub positive_delta: Vec<i64>,
    #[prost(double, repeated, tag = "14")]
    pub positive_count: Vec<f64>,
    #[prost(message, optional, tag = "15")]
    pub created_timestamp: Option<ProtoTimestamp>,
    #[prost(message, repeated, tag = "16")]
    pub exemplars: Vec<ProtoExemplar>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoMetric {
    #[prost(message, repeated, tag = "1")]
    pub label: Vec<ProtoLabelPair>,
    #[prost(message, optional, tag = "2")]
    pub gauge: Option<ProtoGauge>,
    #[prost(message, optional, tag = "3")]
    pub counter: Option<ProtoCounter>,
    #[prost(message, optional, tag = "4")]
    pub summary: Option<ProtoSummary>,
    #[prost(message, optional, tag = "5")]
    pub untyped: Option<ProtoUntyped>,
    #[prost(int64, optional, tag = "6")]
    pub timestamp_ms: Option<i64>,
    #[prost(message, optional, tag = "7")]
    pub histogram: Option<ProtoHistogram>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct ProtoMetricFamily {
    #[prost(string, optional, tag = "1")]
    pub name: Option<String>,
    #[prost(string, optional, tag = "2")]
    pub help: Option<String>,
    /// `0=COUNTER, 1=GAUGE, 2=SUMMARY, 3=UNTYPED, 4=HISTOGRAM, 5=GAUGE_HISTOGRAM`
    #[prost(int32, optional, tag = "3")]
    pub kind: Option<i32>,
    #[prost(message, repeated, tag = "4")]
    pub metric: Vec<ProtoMetric>,
    #[prost(string, optional, tag = "5")]
    pub unit: Option<String>,
}

/// Encode a slice of [`ProtoMetricFamily`] into varint length-delimited Prometheus protobuf bytes.
pub fn encode_delimited_families(families: &[ProtoMetricFamily]) -> Vec<u8> {
    let mut out = Vec::new();
    for fam in families {
        let len = fam.encoded_len();
        prost::encoding::encode_varint(len as u64, &mut out);
        let _ = fam.encode(&mut out);
    }
    out
}

/// Parse varint length-delimited `io.prometheus.client.MetricFamily` frames (optionally compressed).
pub fn parse_proto_exposition(
    body: &[u8],
    content_encoding: Option<&str>,
    default_ts_ms: i64,
    honor_timestamps: bool,
    limits: &ScrapeParseLimits,
    max_decompressed_bytes: usize,
) -> Result<AgentBatch> {
    let cap = if max_decompressed_bytes == 0 {
        DEFAULT_MAX_SCRAPE_BYTES
    } else {
        max_decompressed_bytes
    };
    let raw = decompress_bounded(body, content_encoding, cap)?;
    let mut batch = AgentBatch::new();
    let max_exemplars = limits.effective_max_exemplars();

    let mut pos = 0usize;
    let mut family_count = 0usize;
    while pos < raw.len() {
        ensure!(
            family_count < MAX_METRIC_FAMILIES,
            "protobuf exposition exceeds maximum metric families"
        );
        let (frame_len, consumed) = decode_varint_bounded(&raw[pos..])?;
        pos += consumed;
        let frame_len = usize::try_from(frame_len).context("protobuf frame length overflow")?;
        ensure!(
            frame_len <= raw.len().saturating_sub(pos),
            "truncated protobuf MetricFamily frame (declared {frame_len} bytes, remaining {})",
            raw.len().saturating_sub(pos)
        );
        let frame = &raw[pos..pos + frame_len];
        pos += frame_len;
        family_count += 1;

        let fam = ProtoMetricFamily::decode(frame)
            .context("failed decoding io.prometheus.client.MetricFamily")?;
        convert_family(
            fam,
            default_ts_ms,
            honor_timestamps,
            limits,
            max_exemplars,
            &mut batch,
        )?;
    }

    Ok(batch)
}

fn decode_varint_bounded(buf: &[u8]) -> Result<(u64, usize)> {
    let mut val = 0u64;
    let mut shift = 0u32;
    for (idx, &b) in buf.iter().take(10).enumerate() {
        val |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok((val, idx + 1));
        }
        shift += 7;
        ensure!(shift < 64, "varint length prefix overflow");
    }
    bail!("unterminated varint length prefix in protobuf exposition")
}

fn map_client_model_type(kind: i32) -> i32 {
    // client_model: 0=COUNTER, 1=GAUGE, 2=SUMMARY, 3=UNTYPED, 4=HISTOGRAM, 5=GAUGE_HISTOGRAM
    // prompb MetricMetadata: 0=UNKNOWN, 1=COUNTER, 2=GAUGE, 3=HISTOGRAM, 4=GAUGEHISTOGRAM, 5=SUMMARY
    match kind {
        0 => 1,
        1 => 2,
        2 => 5,
        4 => 3,
        5 => 4,
        _ => 0,
    }
}

fn build_metric_labels(
    name: &str,
    pairs: &[ProtoLabelPair],
    extra: Option<(&str, String)>,
    limits: &ScrapeParseLimits,
) -> Result<Vec<Label>> {
    let mut labels = Vec::with_capacity(pairs.len() + 2);
    labels.push(Label::new("__name__", name));
    for p in pairs {
        if let (Some(k), Some(v)) = (&p.name, &p.value)
            && !k.is_empty()
            && !v.is_empty()
        {
            labels.push(Label::new(k.as_str(), v.as_str()));
        }
    }
    if let Some((ek, ev)) = extra {
        labels.push(Label::new(ek, ev));
    }
    normalize_labels(&mut labels);
    limits.validate_labels(&labels)?;
    Ok(labels)
}

fn convert_exemplar(
    ex: ProtoExemplar,
    series_labels: &[Label],
    fallback_ts_ms: i64,
    honor_timestamps: bool,
) -> Option<SeriesExemplar> {
    let value = ex.value?;
    let mut ex_labels = Vec::with_capacity(ex.label.len());
    for p in ex.label {
        if let (Some(k), Some(v)) = (p.name, p.value)
            && !k.is_empty()
            && !v.is_empty()
        {
            ex_labels.push(Label::new(k, v));
        }
    }
    normalize_labels(&mut ex_labels);
    if ex_labels.is_empty() || ex_labels.len() > MAX_EXEMPLAR_LABELS {
        return None;
    }
    let ts_ms = match ex.timestamp {
        Some(t) if honor_timestamps => t.to_ms(),
        _ => fallback_ts_ms,
    };
    Some(SeriesExemplar {
        series_labels: series_labels.to_vec(),
        exemplar_labels: ex_labels,
        value,
        ts_ms,
    })
}

fn check_sample_limit(batch: &AgentBatch, limits: &ScrapeParseLimits) -> Result<()> {
    if limits.sample_limit > 0
        && batch.samples.len() + batch.histograms.len() >= limits.sample_limit
    {
        bail!(
            "protobuf scrape observation count exceeds sample_limit {}",
            limits.sample_limit
        );
    }
    Ok(())
}

fn convert_family(
    fam: ProtoMetricFamily,
    default_ts_ms: i64,
    honor_timestamps: bool,
    limits: &ScrapeParseLimits,
    max_exemplars: usize,
    batch: &mut AgentBatch,
) -> Result<()> {
    let Some(name) = fam.name.filter(|n| !n.is_empty()) else {
        return Ok(());
    };
    batch.metadata.push(SeriesMetadata {
        metric_family: name.clone(),
        kind: fam.kind.map_or(0, map_client_model_type),
        help: fam.help.unwrap_or_default(),
        unit: fam.unit.unwrap_or_default(),
    });

    for m in fam.metric {
        let ts_ms = match m.timestamp_ms {
            Some(ts) if honor_timestamps && ts != 0 => ts,
            _ => default_ts_ms,
        };

        if let Some(g) = m.gauge {
            check_sample_limit(batch, limits)?;
            let labels = build_metric_labels(&name, &m.label, None, limits)?;
            batch.samples.push(SeriesSample {
                labels,
                value: g.value.unwrap_or(0.0),
                ts_ms,
                start_ts_ms: 0,
            });
        } else if let Some(c) = m.counter {
            check_sample_limit(batch, limits)?;
            let labels = build_metric_labels(&name, &m.label, None, limits)?;
            let start_ts_ms = c.created_timestamp.map_or(0, |t| t.to_ms());
            if let Some(ex) = c.exemplar
                && batch.exemplars.len() < max_exemplars
                && let Some(converted) = convert_exemplar(ex, &labels, ts_ms, honor_timestamps)
            {
                batch.exemplars.push(converted);
            }
            batch.samples.push(SeriesSample {
                labels,
                value: c.value.unwrap_or(0.0),
                ts_ms,
                start_ts_ms,
            });
        } else if let Some(u) = m.untyped {
            check_sample_limit(batch, limits)?;
            let labels = build_metric_labels(&name, &m.label, None, limits)?;
            batch.samples.push(SeriesSample {
                labels,
                value: u.value.unwrap_or(0.0),
                ts_ms,
                start_ts_ms: 0,
            });
        } else if let Some(s) = m.summary {
            let start_ts_ms = s.created_timestamp.map_or(0, |t| t.to_ms());
            for q in s.quantile {
                check_sample_limit(batch, limits)?;
                let q_str = format_float_label(q.quantile.unwrap_or(0.0));
                let labels =
                    build_metric_labels(&name, &m.label, Some(("quantile", q_str)), limits)?;
                batch.samples.push(SeriesSample {
                    labels,
                    value: q.value.unwrap_or(f64::NAN),
                    ts_ms,
                    start_ts_ms,
                });
            }
            if let Some(cnt) = s.sample_count {
                check_sample_limit(batch, limits)?;
                let labels = build_metric_labels(&format!("{name}_count"), &m.label, None, limits)?;
                batch.samples.push(SeriesSample {
                    labels,
                    value: cnt as f64,
                    ts_ms,
                    start_ts_ms,
                });
            }
            if let Some(sum) = s.sample_sum {
                check_sample_limit(batch, limits)?;
                let labels = build_metric_labels(&format!("{name}_sum"), &m.label, None, limits)?;
                batch.samples.push(SeriesSample {
                    labels,
                    value: sum,
                    ts_ms,
                    start_ts_ms,
                });
            }
        } else if let Some(h) = m.histogram {
            let start_ts_ms = h
                .created_timestamp
                .as_ref()
                .map_or(0, ProtoTimestamp::to_ms);
            let is_native = !h.positive_span.is_empty()
                || !h.negative_span.is_empty()
                || h.schema.is_some()
                || h.zero_count.is_some()
                || h.zero_count_float.is_some()
                || h.zero_threshold.is_some();

            if is_native {
                check_sample_limit(batch, limits)?;
                let labels = build_metric_labels(&name, &m.label, None, limits)?;
                let count = if let Some(cf) = h.sample_count_float {
                    Some(zm_core::wire::Count::Float(cf))
                } else {
                    Some(zm_core::wire::Count::Int(h.sample_count.unwrap_or(0)))
                };
                let zero_count = if let Some(zf) = h.zero_count_float {
                    Some(zm_core::wire::ZeroCount::Float(zf))
                } else {
                    h.zero_count.map(zm_core::wire::ZeroCount::Int)
                };
                let wire_hist = zm_core::wire::Histogram {
                    count,
                    sum: h.sample_sum.unwrap_or(0.0),
                    schema: h.schema.unwrap_or(0),
                    zero_threshold: h.zero_threshold.unwrap_or(0.0),
                    zero_count,
                    negative_spans: h
                        .negative_span
                        .into_iter()
                        .map(|sp| zm_core::wire::Span {
                            offset: sp.offset.unwrap_or(0),
                            length: sp.length.unwrap_or(0),
                        })
                        .collect(),
                    negative_deltas: h.negative_delta,
                    negative_counts: h.negative_count,
                    positive_spans: h
                        .positive_span
                        .into_iter()
                        .map(|sp| zm_core::wire::Span {
                            offset: sp.offset.unwrap_or(0),
                            length: sp.length.unwrap_or(0),
                        })
                        .collect(),
                    positive_deltas: h.positive_delta,
                    positive_counts: h.positive_count,
                    reset_hint: 0,
                    timestamp: ts_ms,
                    custom_values: Vec::new(),
                    start_timestamp: start_ts_ms,
                };
                for ex in h.exemplars {
                    if batch.exemplars.len() >= max_exemplars {
                        break;
                    }
                    if let Some(converted) = convert_exemplar(ex, &labels, ts_ms, honor_timestamps)
                    {
                        batch.exemplars.push(converted);
                    }
                }
                batch.histograms.push(SeriesHistogram {
                    labels,
                    histogram: wire_hist,
                });
            } else {
                // Classic histogram -> _bucket{le=...}, _count, _sum
                let mut saw_inf = false;
                for b in h.bucket {
                    check_sample_limit(batch, limits)?;
                    let ub = b.upper_bound.unwrap_or(f64::INFINITY);
                    if ub.is_infinite() && ub.is_sign_positive() {
                        saw_inf = true;
                    }
                    let le_str = format_float_label(ub);
                    let labels = build_metric_labels(
                        &format!("{name}_bucket"),
                        &m.label,
                        Some(("le", le_str)),
                        limits,
                    )?;
                    if let Some(ex) = b.exemplar
                        && batch.exemplars.len() < max_exemplars
                        && let Some(converted) =
                            convert_exemplar(ex, &labels, ts_ms, honor_timestamps)
                    {
                        batch.exemplars.push(converted);
                    }
                    let count_val = b
                        .cumulative_count_float
                        .unwrap_or_else(|| b.cumulative_count.unwrap_or(0) as f64);
                    batch.samples.push(SeriesSample {
                        labels,
                        value: count_val,
                        ts_ms,
                        start_ts_ms,
                    });
                }
                let total_count = h
                    .sample_count_float
                    .unwrap_or_else(|| h.sample_count.unwrap_or(0) as f64);
                if !saw_inf {
                    check_sample_limit(batch, limits)?;
                    let labels = build_metric_labels(
                        &format!("{name}_bucket"),
                        &m.label,
                        Some(("le", "+Inf".to_owned())),
                        limits,
                    )?;
                    batch.samples.push(SeriesSample {
                        labels,
                        value: total_count,
                        ts_ms,
                        start_ts_ms,
                    });
                }
                check_sample_limit(batch, limits)?;
                let count_labels =
                    build_metric_labels(&format!("{name}_count"), &m.label, None, limits)?;
                batch.samples.push(SeriesSample {
                    labels: count_labels,
                    value: total_count,
                    ts_ms,
                    start_ts_ms,
                });
                check_sample_limit(batch, limits)?;
                let sum_labels =
                    build_metric_labels(&format!("{name}_sum"), &m.label, None, limits)?;
                batch.samples.push(SeriesSample {
                    labels: sum_labels,
                    value: h.sample_sum.unwrap_or(0.0),
                    ts_ms,
                    start_ts_ms,
                });
            }
        }
    }

    Ok(())
}

fn format_float_label(v: f64) -> String {
    if v.is_infinite() {
        if v.is_sign_positive() {
            "+Inf".to_owned()
        } else {
            "-Inf".to_owned()
        }
    } else if v.is_nan() {
        "NaN".to_owned()
    } else {
        v.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{get_label, metric_name};
    use zm_core::prop::Rng;

    #[test]
    fn decodes_all_proto_metric_types_including_native_histograms_and_exemplars() {
        let families = vec![
            ProtoMetricFamily {
                name: Some("mem_bytes".into()),
                help: Some("Memory usage".into()),
                kind: Some(1), // GAUGE
                unit: Some("bytes".into()),
                metric: vec![ProtoMetric {
                    label: vec![ProtoLabelPair {
                        name: Some("env".into()),
                        value: Some("prod".into()),
                    }],
                    gauge: Some(ProtoGauge { value: Some(512.0) }),
                    timestamp_ms: Some(1_700_000_001_000),
                    ..Default::default()
                }],
            },
            ProtoMetricFamily {
                name: Some("reqs_total".into()),
                help: Some("Total requests".into()),
                kind: Some(0), // COUNTER
                unit: None,
                metric: vec![ProtoMetric {
                    counter: Some(ProtoCounter {
                        value: Some(99.0),
                        created_timestamp: Some(ProtoTimestamp {
                            seconds: 1_699_000_000,
                            nanos: 500_000_000,
                        }),
                        exemplar: Some(ProtoExemplar {
                            label: vec![ProtoLabelPair {
                                name: Some("trace_id".into()),
                                value: Some("deadbeef".into()),
                            }],
                            value: Some(1.0),
                            timestamp: Some(ProtoTimestamp {
                                seconds: 1_700_000_001,
                                nanos: 0,
                            }),
                        }),
                    }),
                    ..Default::default()
                }],
            },
            ProtoMetricFamily {
                name: Some("rpc_summary".into()),
                help: None,
                kind: Some(2), // SUMMARY
                unit: None,
                metric: vec![ProtoMetric {
                    summary: Some(ProtoSummary {
                        sample_count: Some(10),
                        sample_sum: Some(5.5),
                        quantile: vec![ProtoQuantile {
                            quantile: Some(0.95),
                            value: Some(0.8),
                        }],
                        created_timestamp: None,
                    }),
                    ..Default::default()
                }],
            },
            ProtoMetricFamily {
                name: Some("classic_latency".into()),
                help: None,
                kind: Some(4), // HISTOGRAM
                unit: None,
                metric: vec![ProtoMetric {
                    histogram: Some(ProtoHistogram {
                        sample_count: Some(3),
                        sample_sum: Some(1.5),
                        bucket: vec![ProtoBucket {
                            cumulative_count: Some(2),
                            upper_bound: Some(0.5),
                            exemplar: None,
                            cumulative_count_float: None,
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
            },
            ProtoMetricFamily {
                name: Some("native_latency".into()),
                help: Some("Native histogram".into()),
                kind: Some(4), // HISTOGRAM
                unit: Some("seconds".into()),
                metric: vec![ProtoMetric {
                    label: vec![ProtoLabelPair {
                        name: Some("route".into()),
                        value: Some("/pay".into()),
                    }],
                    histogram: Some(ProtoHistogram {
                        sample_count: Some(12),
                        sample_sum: Some(3.75),
                        schema: Some(3),
                        zero_threshold: Some(0.001),
                        zero_count: Some(2),
                        positive_span: vec![ProtoBucketSpan {
                            offset: Some(0),
                            length: Some(2),
                        }],
                        positive_delta: vec![4, 2],
                        exemplars: vec![ProtoExemplar {
                            label: vec![ProtoLabelPair {
                                name: Some("trace_id".into()),
                                value: Some("cafe01".into()),
                            }],
                            value: Some(0.33),
                            timestamp: None,
                        }],
                        ..Default::default()
                    }),
                    ..Default::default()
                }],
            },
        ];

        let wire = encode_delimited_families(&families);
        let compressed = zstd::bulk::compress(&wire, 3).unwrap();
        let batch = parse_proto_exposition(
            &compressed,
            Some("zstd"),
            1_700_000_000_000,
            true,
            &ScrapeParseLimits::default(),
            DEFAULT_MAX_SCRAPE_BYTES,
        )
        .unwrap();

        assert_eq!(batch.metadata.len(), 5);
        assert_eq!(batch.histograms.len(), 1);
        assert_eq!(batch.exemplars.len(), 2);

        let nh = &batch.histograms[0];
        assert_eq!(metric_name(&nh.labels), Some("native_latency"));
        assert_eq!(get_label(&nh.labels, "route"), Some("/pay"));
        assert_eq!(nh.histogram.schema, 3);
        assert_eq!(nh.histogram.count, Some(zm_core::wire::Count::Int(12)));
        assert_eq!(nh.histogram.positive_deltas, vec![4, 2]);

        let req = batch
            .samples
            .iter()
            .find(|s| metric_name(&s.labels) == Some("reqs_total"))
            .unwrap();
        assert_eq!(req.start_ts_ms, 1_699_000_000_500);

        // Classic histogram expanded to bucket(0.5), bucket(+Inf), _count, _sum.
        assert!(
            batch
                .samples
                .iter()
                .any(|s| metric_name(&s.labels) == Some("classic_latency_bucket")
                    && get_label(&s.labels, "le") == Some("+Inf"))
        );
        assert!(
            batch
                .samples
                .iter()
                .any(|s| metric_name(&s.labels) == Some("rpc_summary")
                    && get_label(&s.labels, "quantile") == Some("0.95"))
        );
    }

    #[test]
    fn fuzz_proto_parser_rejects_corrupt_frames_without_panic() {
        let mut rng = Rng::new(Rng::seed_for("fuzz_parser_proto"));
        // Huge declared varint length must fail cleanly without allocating.
        let huge = [0xff, 0xff, 0xff, 0xff, 0x0f, 0x00];
        assert!(
            parse_proto_exposition(&huge, None, 0, true, &ScrapeParseLimits::default(), 65536)
                .is_err()
        );
        for _ in 0..200 {
            let len = rng.next_usize(96);
            let mut buf = Vec::with_capacity(len);
            for _ in 0..len {
                buf.push(rng.next_usize(256) as u8);
            }
            let _ = parse_proto_exposition(
                &buf,
                None,
                1000,
                true,
                &ScrapeParseLimits::default(),
                65536,
            );
        }
    }
}
