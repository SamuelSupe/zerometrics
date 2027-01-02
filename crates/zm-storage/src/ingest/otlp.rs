//! OTLP/HTTP and OTLP/gRPC conversion and acknowledgement path.
use crate::{
    config::ExemplarMode,
    ingest::Destination,
    kernel::STALE_BITS,
    model::{
        self, Batch, DELTA, HISTOGRAM, Key, Labels, MAX_SERIES_BYTES, Metadata, MetricKind, NAME,
    },
    storage::{
        ExemplarInput, WriteError,
        exemplars::{
            MAX_EXEMPLAR_LABEL_BYTES, MAX_EXEMPLAR_LABELS, MAX_EXEMPLARS_PER_REQUEST,
            MAX_EXEMPLARS_PER_SERIES, MAX_REQUEST_EXEMPLAR_BYTES,
        },
    },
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
        Exemplar as OtlpExemplar, ExponentialHistogramDataPoint, HistogramDataPoint,
        NumberDataPoint, SummaryDataPoint, exemplar as otlp_exemplar,
        exponential_histogram_data_point::Buckets, metric::Data, number_data_point,
    },
};
use prost::Message;
use std::{borrow::Cow, collections::BTreeMap, fmt::Write as _};

#[derive(Default)]
pub struct Converted {
    pub batch: Batch,
    pub exemplars: Vec<ExemplarInput>,
    pub exemplars_dropped: usize,
    pub exemplars_rejected: usize,
    pub rejected: i64,
    pub error: Option<String>,
}
impl Converted {
    fn add(&mut self, res: Result<()>) {
        if let Err(e) = res {
            self.rejected += 1;
            self.error.get_or_insert_with(|| e.to_string());
        }
    }
}

const MAX_ATTR_DEPTH: usize = 32;
const MAX_OTLP_ID_BYTES: usize = 64;

fn push_capped(out: &mut String, s: &str) -> Result<()> {
    ensure!(
        out.len().saturating_add(s.len()) <= MAX_SERIES_BYTES,
        "OTLP attribute exceeds size limit"
    );
    out.push_str(s);
    Ok(())
}

/// Stream nested `AnyValue` directly into one bounded JSON buffer (linear size, zero recursive
/// double-escaping, strict `MAX_SERIES_BYTES` cap).
fn write_json(v: &AnyValue, depth: usize, out: &mut String) -> Result<()> {
    ensure!(depth <= MAX_ATTR_DEPTH, "OTLP attribute nesting too deep");
    match v.value.as_ref().context("missing OTLP attribute value")? {
        Value::StringValue(s) => {
            ensure!(
                s.len() <= MAX_SERIES_BYTES,
                "OTLP attribute exceeds size limit"
            );
            push_capped(out, &serde_json::to_string(s)?)
        }
        Value::BoolValue(b) => push_capped(out, if *b { "true" } else { "false" }),
        Value::IntValue(n) => {
            let _ = write!(out, "{n}");
            ensure!(
                out.len() <= MAX_SERIES_BYTES,
                "OTLP attribute exceeds size limit"
            );
            Ok(())
        }
        Value::DoubleValue(d) if !d.is_finite() => push_capped(out, "null"),
        Value::DoubleValue(d) => {
            let _ = write!(out, "{d}");
            ensure!(
                out.len() <= MAX_SERIES_BYTES,
                "OTLP attribute exceeds size limit"
            );
            Ok(())
        }
        Value::BytesValue(data) => {
            ensure!(
                data.len().div_ceil(3).saturating_mul(4) + 2 <= MAX_SERIES_BYTES - out.len(),
                "OTLP attribute exceeds size limit"
            );
            out.push('"');
            base64::engine::general_purpose::STANDARD.encode_string(data, out);
            out.push('"');
            Ok(())
        }
        Value::ArrayValue(a) => {
            push_capped(out, "[")?;
            for (i, item) in a.values.iter().enumerate() {
                if i != 0 {
                    push_capped(out, ",")?;
                }
                write_json(item, depth + 1, out)?;
            }
            push_capped(out, "]")
        }
        Value::KvlistValue(m) => {
            ensure!(depth < MAX_ATTR_DEPTH, "OTLP attribute nesting too deep");
            let mut sorted = BTreeMap::new();
            for kv in &m.values {
                ensure!(
                    !kv.key.is_empty()
                        && kv.key != NAME
                        && sorted
                            .insert(
                                kv.key.as_str(),
                                kv.value.as_ref().context("attribute missing value")?
                            )
                            .is_none(),
                    "invalid or duplicate OTLP attribute"
                );
            }
            push_capped(out, "{")?;
            for (i, (k, val)) in sorted.into_iter().enumerate() {
                if i != 0 {
                    push_capped(out, ",")?;
                }
                ensure!(
                    k.len() <= MAX_SERIES_BYTES,
                    "OTLP attribute exceeds size limit"
                );
                push_capped(out, &serde_json::to_string(k)?)?;
                push_capped(out, ":")?;
                write_json(val, depth + 1, out)?;
            }
            push_capped(out, "}")
        }
        Value::StringValueStrindex(_) => bail!("unsupported dictionary reference"),
    }
}

fn any(v: &AnyValue, depth: usize) -> Result<Cow<'_, str>> {
    ensure!(depth <= MAX_ATTR_DEPTH, "OTLP attribute nesting too deep");
    Ok(
        match v.value.as_ref().context("missing OTLP attribute value")? {
            Value::StringValue(s) => Cow::Borrowed(s),
            Value::BoolValue(b) => Cow::Borrowed(if *b { "true" } else { "false" }),
            Value::IntValue(n) => n.to_string().into(),
            Value::DoubleValue(d) => d.to_string().into(),
            Value::BytesValue(data) => {
                ensure!(
                    data.len().div_ceil(3).saturating_mul(4) <= MAX_SERIES_BYTES,
                    "OTLP attribute exceeds size limit"
                );
                base64::engine::general_purpose::STANDARD
                    .encode(data)
                    .into()
            }
            Value::ArrayValue(_) | Value::KvlistValue(_) => {
                let mut out = String::new();
                write_json(v, depth, &mut out)?;
                Cow::Owned(out)
            }
            Value::StringValueStrindex(_) => bail!("unsupported dictionary reference"),
        },
    )
}

fn attributes(attrs: &[KeyValue]) -> Result<BTreeMap<&str, Cow<'_, str>>> {
    let mut out = BTreeMap::new();
    for kv in attrs {
        let v = any(kv.value.as_ref().context("attribute missing value")?, 0)?;
        ensure!(
            !kv.key.is_empty() && kv.key != NAME && out.insert(kv.key.as_str(), v).is_none(),
            "invalid or duplicate OTLP attribute"
        );
    }
    Ok(out)
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(HEX[(b >> 4) as usize] as char);
        out.push(HEX[(b & 0x0f) as usize] as char);
    }
    out
}

struct Stream<'a> {
    name: &'a str,
    common: &'a [(String, String)],
    empty_key: Option<Key>,
    hist_buf: Vec<u8>,
    exemplar_mode: ExemplarMode,
    exemplars: Vec<ExemplarInput>,
    exemplar_bytes: usize,
    exemplars_dropped: usize,
    exemplars_rejected: usize,
}

impl Stream<'_> {
    fn collect_exemplars(
        &mut self,
        b: &Batch,
        key: Key,
        fallback_ts_ms: i64,
        raw: Vec<OtlpExemplar>,
    ) {
        if raw.is_empty() {
            return;
        }
        match self.exemplar_mode {
            ExemplarMode::Drop => {
                self.exemplars_dropped += raw.len();
                return;
            }
            ExemplarMode::Reject => {
                self.exemplars_rejected += raw.len();
                return;
            }
            ExemplarMode::Store => {}
        }
        let total_in = raw.len();
        if self.exemplars.len() >= MAX_EXEMPLARS_PER_REQUEST
            || self.exemplar_bytes >= MAX_REQUEST_EXEMPLAR_BYTES
        {
            self.exemplars_dropped += total_in;
            return;
        }
        let series_labels: Vec<(String, String)> = model::labels(b.key_bytes(key))
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        let series_bytes: usize = series_labels.iter().fold(0usize, |acc, (k, v)| {
            acc.saturating_add(k.len())
                .saturating_add(v.len())
                .saturating_add(48)
        });
        let mut stored_for_series = 0usize;
        for (idx, ex) in raw.into_iter().enumerate() {
            if stored_for_series >= MAX_EXEMPLARS_PER_SERIES
                || self.exemplars.len() >= MAX_EXEMPLARS_PER_REQUEST
                || self.exemplar_bytes >= MAX_REQUEST_EXEMPLAR_BYTES
            {
                self.exemplars_dropped += total_in - idx;
                break;
            }
            let Some(val) = ex.value.map(|v| match v {
                otlp_exemplar::Value::AsDouble(d) => d,
                otlp_exemplar::Value::AsInt(n) => n as f64,
            }) else {
                self.exemplars_dropped += 1;
                continue;
            };
            if ex.filtered_attributes.len() > MAX_EXEMPLAR_LABELS
                || ex.trace_id.len() > MAX_OTLP_ID_BYTES
                || ex.span_id.len() > MAX_OTLP_ID_BYTES
            {
                self.exemplars_dropped += 1;
                continue;
            }
            let ts_ms = if ex.time_unix_nano > 0 {
                (ex.time_unix_nano / 1_000_000) as i64
            } else {
                fallback_ts_ms
            };
            let mut map = BTreeMap::<String, String>::new();
            let mut ex_bytes = 0usize;
            let mut oversized = false;
            let mut insert_bounded = |k: String, v: String| -> bool {
                if let Some(prev) = map.get(&k) {
                    let next = ex_bytes.saturating_sub(prev.len()).saturating_add(v.len());
                    if next > MAX_EXEMPLAR_LABEL_BYTES {
                        return false;
                    }
                    ex_bytes = next;
                    map.insert(k, v);
                    true
                } else {
                    if map.len() >= MAX_EXEMPLAR_LABELS {
                        return false;
                    }
                    let next = ex_bytes.saturating_add(k.len()).saturating_add(v.len());
                    if next > MAX_EXEMPLAR_LABEL_BYTES {
                        return false;
                    }
                    ex_bytes = next;
                    map.insert(k, v);
                    true
                }
            };
            for kv in &ex.filtered_attributes {
                if kv.key.is_empty() || kv.key == NAME {
                    continue;
                }
                if kv.key.len() > MAX_EXEMPLAR_LABEL_BYTES {
                    oversized = true;
                    break;
                }
                if let Some(av) = kv.value.as_ref()
                    && let Ok(v) = any(av, 0)
                    && !v.is_empty()
                    && (v.len() > MAX_EXEMPLAR_LABEL_BYTES
                        || !insert_bounded(kv.key.clone(), v.into_owned()))
                {
                    oversized = true;
                    break;
                }
            }
            if !oversized
                && !ex.trace_id.is_empty()
                && ex.trace_id.iter().any(|&b| b != 0)
                && !insert_bounded("trace_id".into(), hex_encode(&ex.trace_id))
            {
                oversized = true;
            }
            if !oversized
                && !ex.span_id.is_empty()
                && ex.span_id.iter().any(|&b| b != 0)
                && !insert_bounded("span_id".into(), hex_encode(&ex.span_id))
            {
                oversized = true;
            }
            if oversized {
                self.exemplars_dropped += 1;
                continue;
            }
            let entry_bytes = series_bytes.saturating_add(ex_bytes).saturating_add(64);
            if !self.exemplars.is_empty()
                && self.exemplar_bytes.saturating_add(entry_bytes) > MAX_REQUEST_EXEMPLAR_BYTES
            {
                self.exemplars_dropped += total_in - idx;
                break;
            }
            self.exemplar_bytes = self.exemplar_bytes.saturating_add(entry_bytes);
            stored_for_series += 1;
            self.exemplars.push(ExemplarInput {
                series_labels: series_labels.clone(),
                exemplar_labels: map.into_iter().collect(),
                value: val,
                ts_ms,
            });
        }
    }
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
        labels.extend(self.common.iter().map(|(k, v)| (k.as_str(), v.as_str())));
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
        labels.extend(owned.iter().map(|(k, v)| (*k, v.as_ref())));
        if let Some(q) = quantile {
            labels.push(("quantile", q));
        }
        b.key(&mut labels)
    }
    fn metric_key(&mut self, b: &mut Batch, attrs: &[KeyValue]) -> Result<Key> {
        if !attrs.is_empty() {
            return self.key(b, attrs, self.name, None);
        }
        if let Some(k) = self.empty_key {
            return Ok(k);
        }
        let k = self.key(b, &[], self.name, None)?;
        self.empty_key = Some(k);
        Ok(k)
    }
    fn number(&mut self, b: &mut Batch, p: NumberDataPoint, temp: i32) -> Result<()> {
        let (ts, sub, flags) = time(p.start_time_unix_nano, p.time_unix_nano, temp)?;
        let v = if p.flags & 1 != 0 {
            f64::from_bits(STALE_BITS)
        } else {
            match p.value.context("missing OTLP numeric value")? {
                number_data_point::Value::AsDouble(v) => v,
                number_data_point::Value::AsInt(n) => n as f64,
            }
        };
        let key = self.metric_key(b, &p.attributes)?;
        b.push_timed(key, ts, v, p.start_time_unix_nano, sub, flags, &[])?;
        self.collect_exemplars(b, key, ts, p.exemplars);
        Ok(())
    }
    #[allow(clippy::too_many_arguments)]
    fn push_hist(
        &mut self,
        b: &mut Batch,
        attrs: &[KeyValue],
        start: u64,
        end: u64,
        temp: i32,
        h: wire::Histogram,
        raw_exemplars: Vec<OtlpExemplar>,
    ) -> Result<()> {
        let (ts, sub, flags) = time(start, end, temp)?;
        super::histogram::validate(&h)?;
        let key = self.metric_key(b, attrs)?;
        self.hist_buf.clear();
        h.encode(&mut self.hist_buf)?;
        b.push_timed(
            key,
            ts,
            h.sum,
            start,
            sub,
            flags | HISTOGRAM,
            &self.hist_buf,
        )?;
        self.collect_exemplars(b, key, ts, raw_exemplars);
        Ok(())
    }
    fn histogram(&mut self, b: &mut Batch, p: HistogramDataPoint, temp: i32) -> Result<()> {
        let stale = p.flags & 1 != 0;
        ensure!(
            stale
                || p.bucket_counts.len() == p.explicit_bounds.len() + 1
                || (p.bucket_counts.is_empty() && p.explicit_bounds.is_empty()),
            "explicit bucket counts mismatch"
        );
        let (spans, deltas) = dense(0, &p.bucket_counts)?;
        self.push_hist(
            b,
            &p.attributes,
            p.start_time_unix_nano,
            p.time_unix_nano,
            temp,
            wire::Histogram {
                schema: -53,
                count: Some(Count::Int(p.count)),
                sum: sum(p.sum, stale),
                positive_spans: spans,
                positive_deltas: deltas,
                custom_values: p.explicit_bounds,
                ..Default::default()
            },
            p.exemplars,
        )
    }
    fn exponential(
        &mut self,
        b: &mut Batch,
        p: ExponentialHistogramDataPoint,
        temp: i32,
    ) -> Result<()> {
        ensure!(
            (-4..=30).contains(&p.scale),
            "unsupported exponential histogram scale"
        );
        let ((pos, pd), (neg, nd)) = (
            exp_side(p.positive, p.scale)?,
            exp_side(p.negative, p.scale)?,
        );
        self.push_hist(
            b,
            &p.attributes,
            p.start_time_unix_nano,
            p.time_unix_nano,
            temp,
            wire::Histogram {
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
            },
            p.exemplars,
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
        let mut items = Vec::with_capacity(p.quantile_values.len() + 2);
        for (sfx, val) in [("_count", p.count as f64), ("_sum", p.sum)] {
            items.push((
                self.key(b, &p.attributes, &format!("{}{sfx}", self.name), None)?,
                val,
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
fn time(start: u64, end: u64, temp: i32) -> Result<(i64, u32, u8)> {
    ensure!(end > 0 && start <= end, "invalid OTLP timestamp");
    ensure!(
        temp == 1 || temp == 2,
        "unspecified aggregation temporality"
    );
    ensure!(
        temp != 1 || (start > 0 && start < end),
        "a delta requires a non-empty time interval"
    );
    Ok((
        (end / 1_000_000) as i64,
        (end % 1_000_000) as u32,
        if temp == 1 { DELTA } else { 0 },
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
    convert_with_mode(req, ExemplarMode::Store)
}

pub fn convert_with_mode(req: Request, exemplar_mode: ExemplarMode) -> Result<Converted> {
    let (mut out, mut hist_buf, mut exemplar_bytes) = (Converted::default(), Vec::new(), 0usize);
    let push_nonempty = |dst: &mut Vec<(String, String)>, k: &str, v: String| {
        if !v.is_empty() {
            dst.push((k.into(), v));
        }
    };
    for resource in req.resource_metrics {
        let mut common = Vec::new();
        push_nonempty(&mut common, "otel_resource_schema_url", resource.schema_url);
        if let Some(r) = resource.resource {
            let mut attrs = attributes(&r.attributes)?;
            if let Some(svc) = attrs.remove("service.name") {
                let job = match attrs.remove("service.namespace") {
                    Some(ns) => format!("{ns}/{svc}"),
                    None => svc.into_owned(),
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
            push_nonempty(&mut common, "otel_scope_schema_url", scope.schema_url);
            if let Some(s) = scope.scope {
                push_nonempty(&mut common, "otel_scope_name", s.name);
                push_nonempty(&mut common, "otel_scope_version", s.version);
                common.extend(
                    attributes(&s.attributes)?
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
                    hist_buf: std::mem::take(&mut hist_buf),
                    exemplar_mode,
                    exemplars: std::mem::take(&mut out.exemplars),
                    exemplar_bytes,
                    exemplars_dropped: out.exemplars_dropped,
                    exemplars_rejected: out.exemplars_rejected,
                };
                let n = out.batch.len();
                macro_rules! ingest {($m:ident, $vals:expr $(,$t:expr)?) => {{
                    let vals = $vals;
                    out.batch.points.reserve(vals.len().min(model::MAX_POINTS.saturating_sub(out.batch.len())));
                    for p in vals { let r = stream.$m(&mut out.batch, p $(,$t)?); out.add(r); }
                }}}
                match data {
                    Data::Gauge(g) => ingest!(number, g.data_points, 2),
                    Data::Sum(s) => ingest!(number, s.data_points, s.aggregation_temporality),
                    Data::Histogram(h) => {
                        ingest!(histogram, h.data_points, h.aggregation_temporality)
                    }
                    Data::ExponentialHistogram(h) => {
                        ingest!(exponential, h.data_points, h.aggregation_temporality)
                    }
                    Data::Summary(s) => ingest!(summary, s.data_points),
                }
                hist_buf = stream.hist_buf;
                out.exemplars = stream.exemplars;
                exemplar_bytes = stream.exemplar_bytes;
                out.exemplars_dropped = stream.exemplars_dropped;
                out.exemplars_rejected = stream.exemplars_rejected;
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
    let local_db = db.exemplar_db();
    let mode = local_db.map_or_else(|| db.config().exemplars.mode, |d| d.exemplar_config().mode);
    let Converted {
        batch,
        exemplars,
        exemplars_dropped,
        exemplars_rejected,
        mut rejected,
        mut error,
    } = convert_with_mode(req, mode).map_err(|e| ExportError::Invalid(e.to_string()))?;
    if !batch.is_empty() {
        let res = db
            .write_decoded(batch, received, decoded_bytes)
            .await
            .map_err(|e| match e {
                WriteError::TooLarge | WriteError::MetadataTooLarge => {
                    ExportError::Invalid(e.to_string())
                }
                _ => ExportError::Write(e),
            })?;
        rejected += res.rejected as i64;
        error = error.or(res.first_error);
    }
    if let Some(local) = local_db {
        if !exemplars.is_empty() {
            let _ = local.record_exemplars_at(&exemplars, received);
        }
        if exemplars_dropped > 0 {
            local.record_dropped_exemplars(exemplars_dropped);
        }
        if exemplars_rejected > 0 {
            local.record_rejected_exemplars(exemplars_rejected);
        }
    }
    Ok(Response {
        partial_success: (rejected != 0).then(|| ExportMetricsPartialSuccess {
            rejected_data_points: rejected,
            error_message: error.unwrap_or_else(|| "one or more samples were rejected".into()),
        }),
    })
}
#[derive(Debug)]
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

    #[test]
    fn otlp_extracts_exemplars_from_gauge_sum_and_histogram_without_rejecting_metrics() {
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Histogram as OtlpHistogram, Metric, ResourceMetrics, ScopeMetrics, Sum,
        };
        let base_ns = 1_700_000_000_000_000_000u64;
        let make_ex = |v: f64, trace: Vec<u8>, span: Vec<u8>| OtlpExemplar {
            filtered_attributes: vec![KeyValue {
                key: "http.route".into(),
                value: Some(AnyValue {
                    value: Some(Value::StringValue("/checkout".into())),
                }),
                ..Default::default()
            }],
            time_unix_nano: base_ns + 500_000_000,
            span_id: span,
            trace_id: trace,
            value: Some(otlp_exemplar::Value::AsDouble(v)),
        };
        let req = Request {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![
                        Metric {
                            name: "otlp_ex_gauge".into(),
                            data: Some(Data::Gauge(Gauge {
                                data_points: vec![NumberDataPoint {
                                    time_unix_nano: base_ns,
                                    value: Some(number_data_point::Value::AsDouble(10.0)),
                                    exemplars: vec![make_ex(
                                        10.0,
                                        vec![0xab, 0xcd],
                                        vec![0x12, 0x34],
                                    )],
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                        Metric {
                            name: "otlp_ex_sum".into(),
                            data: Some(Data::Sum(Sum {
                                aggregation_temporality: 2,
                                is_monotonic: true,
                                data_points: vec![NumberDataPoint {
                                    time_unix_nano: base_ns,
                                    value: Some(number_data_point::Value::AsInt(5)),
                                    exemplars: vec![make_ex(5.0, vec![0x01, 0x02], vec![])],
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                        Metric {
                            name: "otlp_ex_hist".into(),
                            data: Some(Data::Histogram(OtlpHistogram {
                                aggregation_temporality: 2,
                                data_points: vec![HistogramDataPoint {
                                    time_unix_nano: base_ns,
                                    count: 2,
                                    sum: Some(1.5),
                                    bucket_counts: vec![1, 1],
                                    explicit_bounds: vec![1.0],
                                    exemplars: vec![make_ex(
                                        0.8,
                                        vec![0xde, 0xad, 0xbe, 0xef],
                                        vec![0xca, 0xfe],
                                    )],
                                    ..Default::default()
                                }],
                            })),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };

        // Store mode extracts all 3 exemplars with trace_id, span_id, filtered attributes.
        let stored = convert_with_mode(req.clone(), ExemplarMode::Store).unwrap();
        assert_eq!(stored.rejected, 0);
        assert_eq!(stored.batch.len(), 3);
        assert_eq!(stored.exemplars.len(), 3);
        assert!(
            stored.exemplars[0]
                .exemplar_labels
                .contains(&("trace_id".into(), "abcd".into()))
        );
        assert!(
            stored.exemplars[0]
                .exemplar_labels
                .contains(&("span_id".into(), "1234".into()))
        );
        assert!(
            stored.exemplars[0]
                .exemplar_labels
                .contains(&("http.route".into(), "/checkout".into()))
        );
        assert_eq!(stored.exemplars[0].ts_ms, 1_700_000_000_500);

        // Drop mode drops exemplars without rejecting any metric.
        let dropped = convert_with_mode(req.clone(), ExemplarMode::Drop).unwrap();
        assert_eq!(dropped.rejected, 0);
        assert_eq!(dropped.batch.len(), 3);
        assert!(dropped.exemplars.is_empty());
        assert_eq!(dropped.exemplars_dropped, 3);

        // Reject mode counts rejected exemplars without rejecting valid metrics.
        let rejected = convert_with_mode(req, ExemplarMode::Reject).unwrap();
        assert_eq!(rejected.rejected, 0);
        assert_eq!(rejected.batch.len(), 3);
        assert!(rejected.exemplars.is_empty());
        assert_eq!(rejected.exemplars_rejected, 3);
    }

    #[test]
    fn otlp_exemplar_dos_bounds_drop_malicious_exemplars_without_rejecting_metrics() {
        use opentelemetry_proto::tonic::metrics::v1::{
            Gauge, Metric, ResourceMetrics, ScopeMetrics,
        };
        let base_ns = 1_700_000_000_000_000_000u64;

        // 1. Oversized trace_id / span_id, >64 filtered_attributes, and >4096B attribute value.
        let huge_trace = OtlpExemplar {
            trace_id: vec![0xaa; 1024],
            time_unix_nano: base_ns,
            value: Some(otlp_exemplar::Value::AsDouble(1.0)),
            ..Default::default()
        };
        let huge_span = OtlpExemplar {
            span_id: vec![0xbb; 1024],
            time_unix_nano: base_ns,
            value: Some(otlp_exemplar::Value::AsDouble(2.0)),
            ..Default::default()
        };
        let too_many_attrs = OtlpExemplar {
            filtered_attributes: (0..MAX_EXEMPLAR_LABELS + 5)
                .map(|i| KeyValue {
                    key: format!("k{i}"),
                    value: Some(AnyValue {
                        value: Some(Value::StringValue("v".into())),
                    }),
                    ..Default::default()
                })
                .collect(),
            time_unix_nano: base_ns,
            value: Some(otlp_exemplar::Value::AsDouble(3.0)),
            ..Default::default()
        };
        let huge_attr_val = OtlpExemplar {
            filtered_attributes: vec![KeyValue {
                key: "payload".into(),
                value: Some(AnyValue {
                    value: Some(Value::StringValue("x".repeat(MAX_EXEMPLAR_LABEL_BYTES + 1))),
                }),
                ..Default::default()
            }],
            time_unix_nano: base_ns,
            value: Some(otlp_exemplar::Value::AsDouble(4.0)),
            ..Default::default()
        };
        let nan_ex = OtlpExemplar {
            trace_id: vec![1, 2, 3, 4],
            time_unix_nano: base_ns,
            value: Some(otlp_exemplar::Value::AsDouble(f64::NAN)),
            ..Default::default()
        };
        let inf_ex = OtlpExemplar {
            trace_id: vec![5, 6, 7, 8],
            time_unix_nano: base_ns + 1_000_000,
            value: Some(otlp_exemplar::Value::AsDouble(f64::INFINITY)),
            ..Default::default()
        };
        let req = Request {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "otlp_dos_gauge".into(),
                        data: Some(Data::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                time_unix_nano: base_ns,
                                value: Some(number_data_point::Value::AsDouble(1.0)),
                                exemplars: vec![
                                    huge_trace,
                                    huge_span,
                                    too_many_attrs,
                                    huge_attr_val,
                                    nan_ex,
                                    inf_ex,
                                ],
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let conv = convert_with_mode(req, ExemplarMode::Store).unwrap();
        assert_eq!(conv.rejected, 0);
        assert_eq!(conv.batch.len(), 1);
        assert_eq!(conv.exemplars.len(), 2);
        assert_eq!(conv.exemplars_dropped, 4);
        assert!(conv.exemplars[0].value.is_nan());
        assert!(conv.exemplars[1].value.is_infinite());

        // 2. Flood of exemplars on a single series is capped at MAX_EXEMPLARS_PER_SERIES.
        let flood_req = Request {
            resource_metrics: vec![ResourceMetrics {
                scope_metrics: vec![ScopeMetrics {
                    metrics: vec![Metric {
                        name: "otlp_flood_gauge".into(),
                        data: Some(Data::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                time_unix_nano: base_ns,
                                value: Some(number_data_point::Value::AsDouble(1.0)),
                                exemplars: (0..MAX_EXEMPLARS_PER_SERIES + 200)
                                    .map(|i| OtlpExemplar {
                                        trace_id: (i as u32 + 1).to_be_bytes().to_vec(),
                                        time_unix_nano: base_ns + i as u64 * 1_000_000,
                                        value: Some(otlp_exemplar::Value::AsDouble(i as f64)),
                                        ..Default::default()
                                    })
                                    .collect(),
                                ..Default::default()
                            }],
                        })),
                        ..Default::default()
                    }],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let flood = convert_with_mode(flood_req, ExemplarMode::Store).unwrap();
        assert_eq!(flood.rejected, 0);
        assert_eq!(flood.batch.len(), 1);
        assert_eq!(flood.exemplars.len(), MAX_EXEMPLARS_PER_SERIES);
        assert_eq!(flood.exemplars_dropped, 200);
    }
}
