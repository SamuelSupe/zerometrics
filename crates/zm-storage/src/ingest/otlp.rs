//! OTLP/HTTP and OTLP/gRPC share the same conversion and acknowledgement path.
use crate::{
    ingest::Destination,
    kernel::STALE_BITS,
    model::{self, Batch, DELTA, HISTOGRAM, Key, Labels, Metadata, MetricKind, NAME},
    storage::WriteError,
    wire::{self, Count, Span, ZeroCount},
};
use anyhow::{Context, Result, bail, ensure};
use base64::Engine;
pub use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceRequest as Request, ExportMetricsServiceResponse as Response,
};
use opentelemetry_proto::tonic::{
    collector::metrics::v1::ExportMetricsPartialSuccess,
    common::v1::{AnyValue, KeyValue, any_value::Value},
    metrics::v1::{
        ExponentialHistogramDataPoint, HistogramDataPoint, NumberDataPoint, SummaryDataPoint,
        exponential_histogram_data_point::Buckets, metric::Data, number_data_point,
    },
};
use prost::Message;
use std::{borrow::Cow, collections::BTreeMap};

#[derive(Default)]
pub struct Converted {
    pub batch: Batch,
    pub rejected: i64,
    pub error: Option<String>,
}

impl Converted {
    fn add(&mut self, result: Result<()>) {
        if let Err(e) = result {
            self.rejected += 1;
            self.error.get_or_insert_with(|| e.to_string());
        }
    }
}

const MAX_ATTR_DEPTH: usize = 32;

fn any(v: &AnyValue, depth: usize) -> Result<Cow<'_, str>> {
    ensure!(depth <= MAX_ATTR_DEPTH, "OTLP attribute nesting too deep");
    Ok(
        match v.value.as_ref().context("missing OTLP attribute value")? {
            Value::StringValue(s) => Cow::Borrowed(s),
            Value::IntValue(n) => n.to_string().into(),
            Value::BoolValue(v) => v.to_string().into(),
            Value::DoubleValue(v) => v.to_string().into(),
            Value::BytesValue(data) => base64::engine::general_purpose::STANDARD
                .encode(data)
                .into(),
            Value::ArrayValue(a) => serde_json::to_string(
                &a.values
                    .iter()
                    .map(|item| any(item, depth + 1))
                    .collect::<Result<Vec<_>>>()?,
            )?
            .into(),
            Value::KvlistValue(m) => {
                serde_json::to_string(&attributes(&m.values, depth + 1)?)?.into()
            }
            Value::StringValueStrindex(_) => bail!("unsupported dictionary reference"),
        },
    )
}

fn attributes(attrs: &[KeyValue], depth: usize) -> Result<BTreeMap<&str, Cow<'_, str>>> {
    ensure!(depth <= MAX_ATTR_DEPTH, "OTLP attribute nesting too deep");
    let mut result = BTreeMap::new();
    for kv in attrs {
        let v = any(kv.value.as_ref().context("attribute missing value")?, depth)?;
        ensure!(
            !kv.key.is_empty() && kv.key != NAME && result.insert(kv.key.as_str(), v).is_none(),
            "invalid or duplicate OTLP attribute"
        );
    }
    Ok(result)
}

struct Stream<'a> {
    name: &'a str,
    common: &'a [(String, String)],
    empty_key: Option<Key>,
}

impl Stream<'_> {
    fn key(
        &self,
        b: &mut Batch,
        attrs: &[KeyValue],
        name: &str,
        quantile: Option<&str>,
    ) -> Result<Key> {
        let mut owned = smallvec::SmallVec::<[(&str, Cow<'_, str>); 8]>::new();
        let mut labels = Labels::new();
        labels.push((NAME, name));
        for (key, value) in self.common {
            labels.push((key.as_str(), value.as_str()));
        }
        ensure!(
            attrs.len() + labels.len() <= model::MAX_LABELS,
            "too many attributes"
        );
        for kv in attrs {
            owned.push((
                kv.key.as_str(),
                any(kv.value.as_ref().context("missing OTLP attribute")?, 0)?,
            ));
        }
        for (k, v) in &owned {
            labels.push((*k, v.as_ref()));
        }
        if let Some(q) = quantile {
            labels.push(("quantile", q));
        }
        b.key(&mut labels)
    }
    #[inline]
    fn metric_key(&mut self, b: &mut Batch, attrs: &[KeyValue]) -> Result<Key> {
        if attrs.is_empty() {
            if let Some(key) = self.empty_key {
                return Ok(key);
            }
            let key = self.key(b, &[], self.name, None)?;
            self.empty_key = Some(key);
            return Ok(key);
        }
        self.key(b, attrs, self.name, None)
    }
    fn number(&mut self, b: &mut Batch, p: NumberDataPoint, temporality: i32) -> Result<()> {
        let (ts, sub, flags) = time(p.start_time_unix_nano, p.time_unix_nano, temporality)?;
        let v = if p.flags & 1 != 0 {
            f64::from_bits(STALE_BITS)
        } else {
            match p.value.context("missing OTLP numeric value")? {
                number_data_point::Value::AsDouble(v) => v,
                number_data_point::Value::AsInt(n) => n as f64,
            }
        };
        let key = self.metric_key(b, &p.attributes)?;
        b.push_timed(key, ts, v, p.start_time_unix_nano, sub, flags, &[])
    }
    fn histogram(&mut self, b: &mut Batch, p: HistogramDataPoint, temporality: i32) -> Result<()> {
        let (ts, sub, flags) = time(p.start_time_unix_nano, p.time_unix_nano, temporality)?;
        let stale = p.flags & 1 != 0;
        ensure!(
            stale
                || p.bucket_counts.len() == p.explicit_bounds.len() + 1
                || (p.bucket_counts.is_empty() && p.explicit_bounds.is_empty()),
            "explicit bucket counts mismatch"
        );
        let (spans, deltas) = dense(0, &p.bucket_counts)?;
        let h = wire::Histogram {
            schema: -53,
            count: Some(Count::Int(p.count)),
            sum: sum(p.sum, stale),
            positive_spans: spans,
            positive_deltas: deltas,
            custom_values: p.explicit_bounds,
            ..Default::default()
        };
        super::histogram::validate(&h)?;
        let key = self.metric_key(b, &p.attributes)?;
        b.push_timed(
            key,
            ts,
            h.sum,
            p.start_time_unix_nano,
            sub,
            flags | HISTOGRAM,
            &h.encode_to_vec(),
        )
    }
    fn exponential(
        &mut self,
        b: &mut Batch,
        p: ExponentialHistogramDataPoint,
        temporality: i32,
    ) -> Result<()> {
        let (ts, sub, flags) = time(p.start_time_unix_nano, p.time_unix_nano, temporality)?;
        ensure!(
            (-4..=30).contains(&p.scale),
            "unsupported exponential histogram scale"
        );
        let (pos, pd) = exp_side(p.positive, p.scale)?;
        let (neg, nd) = exp_side(p.negative, p.scale)?;
        let h = wire::Histogram {
            schema: p.scale.min(8),
            count: Some(Count::Int(p.count)),
            zero_count: Some(ZeroCount::Int(p.zero_count)),
            zero_threshold: p.zero_threshold,
            sum: sum(p.sum, p.flags & 1 != 0),
            positive_spans: pos,
            positive_deltas: pd,
            negative_spans: neg,
            negative_deltas: nd,
            ..Default::default()
        };
        super::histogram::validate(&h)?;
        let key = self.metric_key(b, &p.attributes)?;
        b.push_timed(
            key,
            ts,
            h.sum,
            p.start_time_unix_nano,
            sub,
            flags | HISTOGRAM,
            &h.encode_to_vec(),
        )
    }
    fn summary(&self, b: &mut Batch, p: SummaryDataPoint) -> Result<()> {
        let (ts, sub, _) = time(p.start_time_unix_nano, p.time_unix_nano, 2)?;
        ensure!(
            p.quantile_values
                .iter()
                .all(|v| (0.0..=1.).contains(&v.quantile))
                && p.quantile_values
                    .windows(2)
                    .all(|w| w[0].quantile < w[1].quantile),
            "invalid quantiles"
        );
        ensure!(
            b.len() + p.quantile_values.len() + 2 <= model::MAX_POINTS,
            "too many samples"
        );
        let mut items = vec![];
        for (suffix, value) in [("_count", p.count as f64), ("_sum", p.sum)] {
            items.push((
                self.key(b, &p.attributes, &format!("{}{suffix}", self.name), None)?,
                value,
            ));
        }
        for q in p.quantile_values {
            items.push((
                self.key(b, &p.attributes, self.name, Some(&q.quantile.to_string()))?,
                q.value,
            ));
        }
        let begin = b.len();
        for (key, v) in items {
            b.push_timed(
                key,
                ts,
                sum(Some(v), p.flags & 1 != 0),
                p.start_time_unix_nano,
                sub,
                0,
                &[],
            )?;
        }
        b.summaries.push(begin..b.len());
        Ok(())
    }
}

fn sum(v: Option<f64>, stale: bool) -> f64 {
    if stale {
        f64::from_bits(STALE_BITS)
    } else {
        v.unwrap_or(f64::NAN)
    }
}

fn time(start: u64, end: u64, temporality: i32) -> Result<(i64, u32, u8)> {
    ensure!(end > 0 && start <= end, "invalid OTLP timestamp");
    ensure!(
        temporality == 1 || temporality == 2,
        "unspecified aggregation temporality"
    );
    if temporality == 1 {
        ensure!(
            start > 0 && start < end,
            "a delta requires a non-empty time interval"
        );
    }
    Ok((
        (end / 1_000_000) as i64,
        (end % 1_000_000) as u32,
        if temporality == 1 { DELTA } else { 0 },
    ))
}

fn dense(offset: i32, counts: &[u64]) -> Result<(Vec<Span>, Vec<i64>)> {
    if counts.is_empty() {
        return Ok((vec![], vec![]));
    }
    let deltas = crate::kernel::bucket_deltas(counts).context("bucket count overflow")?;
    Ok((
        vec![Span {
            offset,
            length: counts.len().try_into()?,
        }],
        deltas,
    ))
}

fn exp_side(side: Option<Buckets>, scale: i32) -> Result<(Vec<Span>, Vec<i64>)> {
    let Some(side) = side else {
        return Ok((vec![], vec![]));
    };
    if scale <= 8 {
        return dense(
            side.offset
                .checked_add(1)
                .context("bucket offset overflow")?,
            &side.bucket_counts,
        );
    }
    let mut buckets = BTreeMap::<i32, i64>::new();
    for (i, &count) in side.bucket_counts.iter().enumerate() {
        if count == 0 {
            continue;
        }
        let idx = side
            .offset
            .checked_add(i.try_into()?)
            .context("bucket offset overflow")?;
        let v = buckets.entry((idx >> (scale - 8)) + 1).or_default();
        *v = v
            .checked_add(i64::try_from(count)?)
            .context("bucket count overflow")?;
        ensure!(buckets.len() <= 1_000_000, "too many histogram buckets");
    }
    crate::delta::pack(buckets)
}

pub fn convert(req: Request) -> Result<Converted> {
    let mut out = Converted::default();
    for resource in req.resource_metrics {
        let mut common = Vec::new();
        if !resource.schema_url.is_empty() {
            common.push(("otel_resource_schema_url".into(), resource.schema_url));
        }
        if let Some(r) = resource.resource {
            let mut attrs = attributes(&r.attributes, 0)?;
            if let Some(service) = attrs.remove("service.name") {
                let job = match attrs.remove("service.namespace") {
                    Some(ns) => format!("{ns}/{service}"),
                    None => service.into_owned(),
                };
                common.push(("job".into(), job));
            }
            if let Some(id) = attrs.remove("service.instance.id") {
                common.push(("instance".into(), id.into_owned()));
            }
            common.extend(
                attrs
                    .into_iter()
                    .map(|(k, v)| (format!("resource_{k}"), v.into_owned())),
            );
        }
        let base = common.len();
        for scope in resource.scope_metrics {
            common.truncate(base);
            if !scope.schema_url.is_empty() {
                common.push(("otel_scope_schema_url".into(), scope.schema_url));
            }
            if let Some(s) = scope.scope {
                if !s.name.is_empty() {
                    common.push(("otel_scope_name".into(), s.name));
                }
                if !s.version.is_empty() {
                    common.push(("otel_scope_version".into(), s.version));
                }
                common.extend(
                    attributes(&s.attributes, 0)?
                        .into_iter()
                        .map(|(k, v)| (format!("otel_scope_{k}"), v.into_owned())),
                );
            }
            for metric in scope.metrics {
                let Some(data) = metric.data else { continue };
                let kind = match &data {
                    Data::Gauge(_) => MetricKind::Gauge,
                    Data::Sum(s) if s.is_monotonic => MetricKind::Counter,
                    Data::Sum(_) => MetricKind::Gauge,
                    Data::Histogram(_) | Data::ExponentialHistogram(_) => MetricKind::Histogram,
                    Data::Summary(_) => MetricKind::Summary,
                };
                let mut stream = Stream {
                    name: &metric.name,
                    common: &common,
                    empty_key: None,
                };
                let n = out.batch.len();
                macro_rules! ingest {($method:ident,$values:expr $(,$t:expr)?)=>{
                    let vals = $values;
                    let reserve = vals
                        .len()
                        .min(model::MAX_POINTS.saturating_sub(out.batch.len()));
                    out.batch.points.reserve(reserve);
                    for p in vals {
                        let result=stream.$method(&mut out.batch,p $(,$t)?);
                        out.add(result);
                    }
                }}
                match data {
                    Data::Gauge(g) => {
                        ingest!(number, g.data_points, 2);
                    }
                    Data::Sum(s) => {
                        ingest!(number, s.data_points, s.aggregation_temporality);
                    }
                    Data::Histogram(h) => {
                        ingest!(histogram, h.data_points, h.aggregation_temporality);
                    }
                    Data::ExponentialHistogram(h) => {
                        ingest!(exponential, h.data_points, h.aggregation_temporality);
                    }
                    Data::Summary(s) => {
                        ingest!(summary, s.data_points);
                    }
                }
                if out.batch.len() > n {
                    out.batch.metadata.insert(
                        metric.name,
                        Metadata {
                            kind,
                            help: metric.description,
                            unit: metric.unit,
                        },
                    );
                }
            }
        }
    }
    Ok(out)
}

pub async fn submit(
    db: &impl Destination,
    req: Request,
    decoded_bytes: usize,
    received: i64,
) -> Result<Response, ExportError> {
    let Converted {
        batch,
        mut rejected,
        mut error,
    } = convert(req).map_err(|e| ExportError::Invalid(e.to_string()))?;
    if !batch.is_empty() {
        let result = db
            .write_decoded(batch, received, decoded_bytes)
            .await
            .map_err(|e| match e {
                WriteError::TooLarge | WriteError::MetadataTooLarge => {
                    ExportError::Invalid(e.to_string())
                }
                _ => ExportError::Write(e),
            })?;
        rejected += result.rejected as i64;
        if error.is_none() {
            error = result.first_error;
        }
    }
    Ok(Response {
        partial_success: (rejected != 0).then(|| ExportMetricsPartialSuccess {
            rejected_data_points: rejected,
            error_message: error.unwrap_or_else(|| "one or more samples were rejected".into()),
        }),
    })
}
pub enum ExportError {
    Invalid(String),
    Write(WriteError),
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};

    #[test]
    fn rejects_deeply_nested_otlp_attributes_without_stack_overflow() {
        let mut val = AnyValue {
            value: Some(Value::StringValue("leaf".into())),
        };
        for _ in 0..=MAX_ATTR_DEPTH {
            val = AnyValue {
                value: Some(Value::ArrayValue(ArrayValue { values: vec![val] })),
            };
        }
        assert!(any(&val, 0).is_err());

        let mut kv = AnyValue {
            value: Some(Value::IntValue(1)),
        };
        for _ in 0..=MAX_ATTR_DEPTH {
            kv = AnyValue {
                value: Some(Value::KvlistValue(KeyValueList {
                    values: vec![KeyValue {
                        key: "k".into(),
                        value: Some(kv),
                        ..Default::default()
                    }],
                })),
            };
        }
        assert!(any(&kv, 0).is_err());
    }

    #[test]
    fn high_scale_sparse_exponential_histogram_skips_zero_buckets() {
        let mut counts = vec![0u64; 20_000];
        counts[0] = 3;
        counts[19_999] = 5;
        let (spans, deltas) = exp_side(
            Some(Buckets {
                offset: 10,
                bucket_counts: counts,
            }),
            12,
        )
        .unwrap();
        assert_eq!(spans.len(), 2);
        assert_eq!(deltas, vec![3, 2]);
    }

    #[test]
    fn empty_attribute_number_batch_reuses_canonical_key() {
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, ResourceMetrics, ScopeMetrics,
        };
        let points: Vec<NumberDataPoint> = (0..32u64)
            .map(|i| NumberDataPoint {
                start_time_unix_nano: 1_700_000_000_000_000_000,
                time_unix_nano: 1_700_000_000_000_000_123 + i * 15_000_000_000,
                value: Some(number_data_point::Value::AsDouble(i as f64 * 1.5)),
                ..Default::default()
            })
            .collect();
        let req = Request {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "otlp_cached_key_gauge".into(),
                        data: Some(Data::Gauge(Gauge {
                            data_points: points,
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let conv = convert(req).unwrap();
        assert_eq!(conv.rejected, 0);
        assert_eq!(conv.batch.len(), 32);
        let first_key = conv.batch.points[0].key;
        for (i, p) in conv.batch.points.iter().enumerate() {
            assert_eq!(p.key, first_key);
            let sr = conv.batch.sample(p);
            assert_eq!(sr.ts, 1_700_000_000_000 + (i as i64) * 15_000);
            assert_eq!(sr.bits, (i as f64 * 1.5).to_bits());
        }
    }
}
