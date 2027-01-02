//! OpenTSDB HTTP (`POST /api/put`, single JSON object or array) and Telnet TCP (`put ...`)
//! push ingestion with streaming zero-Value/zero-BTreeMap `serde` visitor, 64 KiB chunked TCP
//! reads, 4,096-sample flat SoA batching, strict DoS bounds, and zero panics.

use crate::http_util::{decompress_bounded, now_ms};
use crate::ingest::{
    MAX_PUSH_BODY_BYTES, MAX_PUSH_SAMPLES, MAX_TCP_CONNECTIONS, MAX_TCP_LINE_BYTES,
    PushIngestHandle, TCP_IDLE_TIMEOUT,
};
use crate::model::{AgentBatch, FlatBatch, FlatLabel, Label, SeriesSample, normalize_labels};
use crate::scan::{find_newline, is_ascii, parse_f64, parse_i64, validate_utf8_ascii, ws_tokens};
use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use axum::extract::RawQuery;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use tokio::io::AsyncReadExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;

const TCP_READ_CHUNK_BYTES: usize = 64 * 1024;
const TCP_BATCH_FLUSH_SIZE: usize = 4_096;

/// Direct zero-`Value` deserializer for OpenTSDB numeric or string timestamps.
struct TsdbTimestamp(i64);

impl<'de> de::Deserialize<'de> for TsdbTimestamp {
    fn deserialize<D: de::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct TsVisitor;
        impl<'de> Visitor<'de> for TsVisitor {
            type Value = TsdbTimestamp;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an integer, float, or numeric string OpenTSDB timestamp")
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                Ok(TsdbTimestamp(v))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(TsdbTimestamp(v.min(i64::MAX as u64) as i64))
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
                if !v.is_finite() {
                    return Err(E::custom("non-finite OpenTSDB timestamp"));
                }
                Ok(TsdbTimestamp(v as i64))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                parse_i64(v.trim())
                    .map(TsdbTimestamp)
                    .map_err(|_| E::custom("invalid OpenTSDB string timestamp"))
            }
        }
        deserializer.deserialize_any(TsVisitor)
    }
}

/// Direct zero-`Value` deserializer for OpenTSDB numeric or string values.
struct TsdbValue(f64);

impl<'de> de::Deserialize<'de> for TsdbValue {
    fn deserialize<D: de::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct ValVisitor;
        impl<'de> Visitor<'de> for ValVisitor {
            type Value = TsdbValue;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a number or numeric string OpenTSDB value")
            }

            fn visit_f64<E: de::Error>(self, v: f64) -> std::result::Result<Self::Value, E> {
                Ok(TsdbValue(v))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> std::result::Result<Self::Value, E> {
                Ok(TsdbValue(v as f64))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> std::result::Result<Self::Value, E> {
                Ok(TsdbValue(v as f64))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                parse_f64(v.trim())
                    .map(TsdbValue)
                    .map_err(|_| E::custom("invalid OpenTSDB string value"))
            }
        }
        deserializer.deserialize_any(ValVisitor)
    }
}

/// Zero-alloc borrowed/owned string helper for JSON keys/values that usually have no escapes.
struct FastStr<'a>(Cow<'a, str>);

impl<'de: 'a, 'a> de::Deserialize<'de> for FastStr<'a> {
    fn deserialize<D: de::Deserializer<'de>>(
        deserializer: D,
    ) -> std::result::Result<Self, D::Error> {
        struct FastStrVisitor;
        impl<'de> Visitor<'de> for FastStrVisitor {
            type Value = FastStr<'de>;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a JSON string")
            }

            fn visit_borrowed_str<E: de::Error>(
                self,
                v: &'de str,
            ) -> std::result::Result<Self::Value, E> {
                Ok(FastStr(Cow::Borrowed(v)))
            }

            fn visit_str<E: de::Error>(self, v: &str) -> std::result::Result<Self::Value, E> {
                Ok(FastStr(Cow::Owned(v.to_owned())))
            }

            fn visit_string<E: de::Error>(self, v: String) -> std::result::Result<Self::Value, E> {
                Ok(FastStr(Cow::Owned(v)))
            }
        }
        deserializer.deserialize_str(FastStrVisitor)
    }
}

/// Streaming `DeserializeSeed` for `"tags": {k: v, ...}` writing directly into `FlatBatch`
/// without allocating a `BTreeMap<String, String>`!
struct TagsIntoFlat<'a> {
    flat: &'a mut FlatBatch,
}

impl<'de> DeserializeSeed<'de> for TagsIntoFlat<'_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        struct TagsVisitor<'a> {
            flat: &'a mut FlatBatch,
        }
        impl<'de> Visitor<'de> for TagsVisitor<'_> {
            type Value = ();

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an OpenTSDB tags object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
                while let Some(k) = map.next_key::<FastStr<'de>>()? {
                    let v = map.next_value::<FastStr<'de>>()?;
                    let ks = k.0.as_ref();
                    let vs = v.0.as_ref();
                    if !ks.is_empty() && !vs.is_empty() && ks != "__name__" {
                        let (no, nl) = self
                            .flat
                            .push_bytes(ks.as_bytes())
                            .ok_or_else(|| de::Error::custom("flat batch arena overflow"))?;
                        let (vo, vl) = self
                            .flat
                            .push_bytes(vs.as_bytes())
                            .ok_or_else(|| de::Error::custom("flat batch arena overflow"))?;
                        self.flat.labels.push(FlatLabel {
                            name_off: no,
                            name_len: nl,
                            val_off: vo,
                            val_len: vl,
                        });
                    }
                }
                Ok(())
            }
        }
        deserializer.deserialize_map(TagsVisitor { flat: self.flat })
    }
}

/// Streaming `DeserializeSeed` parsing a single OpenTSDB JSON point directly into `FlatBatch`.
struct PointIntoFlat<'a> {
    flat: &'a mut FlatBatch,
    name_key_span: (u32, u32),
    default_ts_ms: i64,
}

impl<'de> DeserializeSeed<'de> for PointIntoFlat<'_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        struct PointVisitor<'a> {
            flat: &'a mut FlatBatch,
            name_key_span: (u32, u32),
            default_ts_ms: i64,
        }
        impl<'de> Visitor<'de> for PointVisitor<'_> {
            type Value = ();

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an OpenTSDB point JSON object")
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
                if self.flat.len() >= MAX_PUSH_SAMPLES {
                    return Err(de::Error::custom(format!(
                        "OpenTSDB payload exceeds maximum {MAX_PUSH_SAMPLES} samples"
                    )));
                }
                let label_start = self.flat.labels.len();
                let mut metric_span: Option<(u32, u32)> = None;
                let mut ts_raw: Option<i64> = None;
                let mut value: Option<f64> = None;

                while let Some(key) = map.next_key::<FastStr<'de>>()? {
                    match key.0.as_ref() {
                        "metric" => {
                            let m = map.next_value::<FastStr<'de>>()?;
                            let trimmed = m.0.trim();
                            if trimmed.is_empty() {
                                self.flat.labels.truncate(label_start);
                                return Err(de::Error::custom("OpenTSDB point has empty metric"));
                            }
                            let span = self
                                .flat
                                .push_bytes(trimmed.as_bytes())
                                .ok_or_else(|| de::Error::custom("flat batch arena overflow"))?;
                            metric_span = Some(span);
                        }
                        "timestamp" => {
                            let t = map.next_value::<TsdbTimestamp>()?;
                            ts_raw = Some(t.0);
                        }
                        "value" => {
                            let v = map.next_value::<TsdbValue>()?;
                            value = Some(v.0);
                        }
                        "tags" => {
                            map.next_value_seed(TagsIntoFlat { flat: self.flat })?;
                        }
                        _ => {
                            let _ = map.next_value::<de::IgnoredAny>()?;
                        }
                    }
                }

                let Some((mvo, mvl)) = metric_span else {
                    self.flat.labels.truncate(label_start);
                    return Err(de::Error::missing_field("metric"));
                };
                let Some(ts_n) = ts_raw else {
                    self.flat.labels.truncate(label_start);
                    return Err(de::Error::missing_field("timestamp"));
                };
                let Some(val) = value else {
                    self.flat.labels.truncate(label_start);
                    return Err(de::Error::missing_field("value"));
                };

                self.flat.labels.push(FlatLabel {
                    name_off: self.name_key_span.0,
                    name_len: self.name_key_span.1,
                    val_off: mvo,
                    val_len: mvl,
                });
                let ts_ms = normalize_tsdb_ts(ts_n, self.default_ts_ms);
                self.flat.finish_sample(label_start, val, ts_ms, 0);
                Ok(())
            }
        }
        deserializer.deserialize_map(PointVisitor {
            flat: self.flat,
            name_key_span: self.name_key_span,
            default_ts_ms: self.default_ts_ms,
        })
    }
}

/// Top-level streaming `DeserializeSeed` handling either a single `{...}` point OR `[{...}, ...]`
/// directly into `FlatBatch` without `#[serde(untagged)]` buffering!
struct PayloadIntoFlat<'a> {
    flat: &'a mut FlatBatch,
    name_key_span: (u32, u32),
    default_ts_ms: i64,
}

impl<'de> DeserializeSeed<'de> for PayloadIntoFlat<'_> {
    type Value = ();

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> std::result::Result<(), D::Error> {
        struct PayloadVisitor<'a> {
            flat: &'a mut FlatBatch,
            name_key_span: (u32, u32),
            default_ts_ms: i64,
        }
        impl<'de> Visitor<'de> for PayloadVisitor<'_> {
            type Value = ();

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("an OpenTSDB JSON object or array of objects")
            }

            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<(), A::Error> {
                while seq
                    .next_element_seed(PointIntoFlat {
                        flat: self.flat,
                        name_key_span: self.name_key_span,
                        default_ts_ms: self.default_ts_ms,
                    })?
                    .is_some()
                {}
                Ok(())
            }

            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> std::result::Result<(), A::Error> {
                if self.flat.len() >= MAX_PUSH_SAMPLES {
                    return Err(de::Error::custom(format!(
                        "OpenTSDB payload exceeds maximum {MAX_PUSH_SAMPLES} samples"
                    )));
                }
                let label_start = self.flat.labels.len();
                let mut metric_span: Option<(u32, u32)> = None;
                let mut ts_raw: Option<i64> = None;
                let mut value: Option<f64> = None;

                while let Some(key) = map.next_key::<FastStr<'de>>()? {
                    match key.0.as_ref() {
                        "metric" => {
                            let m = map.next_value::<FastStr<'de>>()?;
                            let trimmed = m.0.trim();
                            if trimmed.is_empty() {
                                self.flat.labels.truncate(label_start);
                                return Err(de::Error::custom("OpenTSDB point has empty metric"));
                            }
                            let span = self
                                .flat
                                .push_bytes(trimmed.as_bytes())
                                .ok_or_else(|| de::Error::custom("flat batch arena overflow"))?;
                            metric_span = Some(span);
                        }
                        "timestamp" => {
                            let t = map.next_value::<TsdbTimestamp>()?;
                            ts_raw = Some(t.0);
                        }
                        "value" => {
                            let v = map.next_value::<TsdbValue>()?;
                            value = Some(v.0);
                        }
                        "tags" => {
                            map.next_value_seed(TagsIntoFlat { flat: self.flat })?;
                        }
                        _ => {
                            let _ = map.next_value::<de::IgnoredAny>()?;
                        }
                    }
                }

                let Some((mvo, mvl)) = metric_span else {
                    self.flat.labels.truncate(label_start);
                    return Err(de::Error::missing_field("metric"));
                };
                let Some(ts_n) = ts_raw else {
                    self.flat.labels.truncate(label_start);
                    return Err(de::Error::missing_field("timestamp"));
                };
                let Some(val) = value else {
                    self.flat.labels.truncate(label_start);
                    return Err(de::Error::missing_field("value"));
                };

                self.flat.labels.push(FlatLabel {
                    name_off: self.name_key_span.0,
                    name_len: self.name_key_span.1,
                    val_off: mvo,
                    val_len: mvl,
                });
                let ts_ms = normalize_tsdb_ts(ts_n, self.default_ts_ms);
                self.flat.finish_sample(label_start, val, ts_ms, 0);
                Ok(())
            }
        }
        deserializer.deserialize_any(PayloadVisitor {
            flat: self.flat,
            name_key_span: self.name_key_span,
            default_ts_ms: self.default_ts_ms,
        })
    }
}

/// Axum HTTP handler for `POST /api/put`.
pub async fn handle_opentsdb_http(
    sink: PushIngestHandle,
    RawQuery(raw_query): RawQuery,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let ce = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok());
    let raw = match decompress_bounded(&body, ce, MAX_PUSH_BODY_BYTES) {
        Ok(b) => b,
        Err(err) => {
            sink.record_error();
            return (StatusCode::BAD_REQUEST, err.to_string()).into_response();
        }
    };

    match parse_opentsdb_json(&raw, now_ms()) {
        Ok(batch) => {
            let count = batch.sample_count();
            sink.submit(batch);
            let want_summary = raw_query
                .as_deref()
                .is_some_and(|q| q.contains("summary") || q.contains("details"));
            if want_summary {
                let json = format!(r#"{{"success":{count},"failed":0}}"#);
                let mut resp = (StatusCode::OK, json).into_response();
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
                resp
            } else {
                StatusCode::NO_CONTENT.into_response()
            }
        }
        Err(err) => {
            sink.record_error();
            (
                StatusCode::BAD_REQUEST,
                format!("invalid OpenTSDB JSON: {err}"),
            )
                .into_response()
        }
    }
}

/// Streaming zero-`Value` OpenTSDB HTTP JSON parser writing directly into [`AgentBatch::flat`].
pub fn parse_opentsdb_json(raw: &[u8], default_ts_ms: i64) -> Result<AgentBatch> {
    let est = (raw.len() / 96).clamp(16, MAX_PUSH_SAMPLES);
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(raw.len().min(16 * 1024 * 1024), est * 4, est),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };
    let name_key_span = batch
        .flat
        .push_bytes(b"__name__")
        .context("flat batch arena overflow")?;

    let mut de = serde_json::Deserializer::from_slice(raw);
    PayloadIntoFlat {
        flat: &mut batch.flat,
        name_key_span,
        default_ts_ms,
    }
    .deserialize(&mut de)
    .context("failed parsing OpenTSDB JSON")?;
    de.end().context("trailing data in OpenTSDB JSON")?;
    Ok(batch)
}

#[inline]
fn normalize_tsdb_ts(ts: i64, default_ts_ms: i64) -> i64 {
    if ts <= 0 {
        default_ts_ms
    } else if ts < 100_000_000_000 {
        ts.saturating_mul(1_000)
    } else {
        ts
    }
}

#[inline]
fn parse_opentsdb_telnet_line_into_flat(
    line: &str,
    ascii: bool,
    lazy_default_ts_ms: &mut Option<i64>,
    name_key_span: (u32, u32),
    flat: &mut FlatBatch,
) -> Result<bool> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("version") {
        return Ok(false);
    }
    let mut parts = ws_tokens(trimmed, ascii);
    let cmd = parts.next().unwrap_or("");
    ensure!(
        cmd.eq_ignore_ascii_case("put"),
        "expected OpenTSDB 'put' command, got {cmd:?}"
    );
    let metric = parts.next().context("missing OpenTSDB metric name")?;
    let ts_str = parts.next().context("missing OpenTSDB timestamp")?;
    let val_str = parts.next().context("missing OpenTSDB value")?;

    ensure!(!metric.is_empty(), "empty OpenTSDB metric");
    let ts_raw: i64 =
        parse_i64(ts_str).with_context(|| format!("invalid OpenTSDB timestamp {ts_str:?}"))?;
    let ts_ms = if ts_raw <= 0 {
        *lazy_default_ts_ms.get_or_insert_with(now_ms)
    } else {
        normalize_tsdb_ts(ts_raw, 0)
    };
    let value: f64 =
        parse_f64(val_str).with_context(|| format!("invalid OpenTSDB float {val_str:?}"))?;

    let (mvo, mvl) = flat
        .push_bytes(metric.as_bytes())
        .context("flat batch arena overflow")?;
    let label_start = flat.labels.len();
    flat.labels.push(FlatLabel {
        name_off: name_key_span.0,
        name_len: name_key_span.1,
        val_off: mvo,
        val_len: mvl,
    });

    for tag in parts {
        let Some((k, v)) = tag.split_once('=') else {
            flat.labels.truncate(label_start);
            anyhow::bail!("invalid OpenTSDB tag {tag:?}");
        };
        if !k.is_empty() && !v.is_empty() && k != "__name__" {
            let (no, nl) = flat
                .push_bytes(k.as_bytes())
                .context("flat batch arena overflow")?;
            let (vo, vl) = flat
                .push_bytes(v.as_bytes())
                .context("flat batch arena overflow")?;
            flat.labels.push(FlatLabel {
                name_off: no,
                name_len: nl,
                val_off: vo,
                val_len: vl,
            });
        }
    }

    flat.finish_sample(label_start, value, ts_ms, 0);
    Ok(true)
}

/// Parse a single OpenTSDB Telnet `put <metric> <timestamp> <value> <tagk>=<tagv>...` line.
/// Returns `Ok(None)` for harmless non-data commands (e.g. `version`, empty line).
pub fn parse_opentsdb_telnet_line(line: &str, default_ts_ms: i64) -> Result<Option<SeriesSample>> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("version") {
        return Ok(None);
    }
    let mut parts = ws_tokens(trimmed, is_ascii(trimmed));
    let cmd = parts.next().unwrap_or("");
    ensure!(
        cmd.eq_ignore_ascii_case("put"),
        "expected OpenTSDB 'put' command, got {cmd:?}"
    );
    let metric = parts.next().context("missing OpenTSDB metric name")?;
    let ts_str = parts.next().context("missing OpenTSDB timestamp")?;
    let val_str = parts.next().context("missing OpenTSDB value")?;

    ensure!(!metric.is_empty(), "empty OpenTSDB metric");
    let ts_raw: i64 =
        parse_i64(ts_str).with_context(|| format!("invalid OpenTSDB timestamp {ts_str:?}"))?;
    let ts_ms = normalize_tsdb_ts(ts_raw, default_ts_ms);
    let value: f64 =
        parse_f64(val_str).with_context(|| format!("invalid OpenTSDB float {val_str:?}"))?;

    let mut labels = vec![Label::new("__name__", metric)];
    for tag in parts {
        let (k, v) = tag
            .split_once('=')
            .with_context(|| format!("invalid OpenTSDB tag {tag:?}"))?;
        if !k.is_empty() && !v.is_empty() && k != "__name__" {
            labels.push(Label::new(k, v));
        }
    }
    normalize_labels(&mut labels);

    Ok(Some(SeriesSample {
        labels,
        value,
        ts_ms,
        start_ts_ms: 0,
    }))
}

/// Spawn a bounded OpenTSDB Telnet TCP accept loop shutting down cleanly on `shutdown_rx`.
pub fn spawn_opentsdb_tcp(
    listener: TcpListener,
    sink: PushIngestHandle,
    mut shutdown_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let sem = Arc::new(Semaphore::new(MAX_TCP_CONNECTIONS));
    tokio::spawn(async move {
        loop {
            if *shutdown_rx.borrow() {
                break;
            }
            let accepted = tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => break,
                res = listener.accept() => res,
            };
            let Ok((stream, _peer)) = accepted else {
                continue;
            };
            let Ok(permit) = Arc::clone(&sem).try_acquire_owned() else {
                drop(stream);
                continue;
            };
            let conn_sink = sink.clone();
            let conn_shutdown = shutdown_rx.clone();
            tokio::spawn(async move {
                let _permit = permit;
                handle_opentsdb_connection(stream, conn_sink, conn_shutdown).await;
            });
        }
    })
}

fn new_tcp_flat_batch() -> (AgentBatch, (u32, u32)) {
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(
            TCP_BATCH_FLUSH_SIZE * 64,
            TCP_BATCH_FLUSH_SIZE * 4,
            TCP_BATCH_FLUSH_SIZE,
        ),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };
    let span = batch.flat.push_bytes(b"__name__").unwrap_or((0, 0));
    (batch, span)
}

async fn handle_opentsdb_connection(
    mut stream: TcpStream,
    sink: PushIngestHandle,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut read_buf = vec![0u8; TCP_READ_CHUNK_BYTES];
    let mut carry: Vec<u8> = Vec::with_capacity(512);
    let (mut batch, mut name_key_span) = new_tcp_flat_batch();

    loop {
        let n = if !batch.is_empty() {
            match stream.try_read(&mut read_buf) {
                Ok(0) => break,
                Ok(n) => n,
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    let (next_batch, next_span) = new_tcp_flat_batch();
                    let to_send = std::mem::replace(&mut batch, next_batch);
                    name_key_span = next_span;
                    sink.submit(to_send);
                    continue;
                }
                Err(_) => break,
            }
        } else {
            let read_res = tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => break,
                r = tokio::time::timeout(TCP_IDLE_TIMEOUT, stream.read(&mut read_buf)) => r,
            };
            match read_res {
                Ok(Ok(0)) => break,
                Ok(Ok(n)) => n,
                Ok(Err(_)) | Err(_) => break,
            }
        };

        let mut chunk_default_ts: Option<i64> = None;
        let mut slice = &read_buf[..n];

        while !slice.is_empty() {
            if let Some(nl_pos) = find_newline(slice) {
                let line_bytes: &[u8] = if carry.is_empty() {
                    &slice[..nl_pos]
                } else {
                    if carry.len().saturating_add(nl_pos + 1) > MAX_TCP_LINE_BYTES {
                        sink.record_error();
                        if !batch.is_empty() {
                            sink.submit(batch);
                        }
                        return;
                    }
                    carry.extend_from_slice(&slice[..nl_pos]);
                    &carry
                };
                if line_bytes.len() > MAX_TCP_LINE_BYTES {
                    sink.record_error();
                    if !batch.is_empty() {
                        sink.submit(batch);
                    }
                    return;
                }
                match validate_utf8_ascii(line_bytes) {
                    Ok((line_str, ascii)) => {
                        match parse_opentsdb_telnet_line_into_flat(
                            line_str,
                            ascii,
                            &mut chunk_default_ts,
                            name_key_span,
                            &mut batch.flat,
                        ) {
                            Ok(true) if batch.flat.len() >= TCP_BATCH_FLUSH_SIZE => {
                                let (next_batch, next_span) = new_tcp_flat_batch();
                                let to_send = std::mem::replace(&mut batch, next_batch);
                                name_key_span = next_span;
                                sink.submit(to_send);
                            }
                            Ok(_) => {}
                            Err(_) => sink.record_error(),
                        }
                    }
                    Err(_) => sink.record_error(),
                }
                carry.clear();
                slice = &slice[nl_pos + 1..];
            } else {
                if carry.len().saturating_add(slice.len()) > MAX_TCP_LINE_BYTES {
                    sink.record_error();
                    if !batch.is_empty() {
                        sink.submit(batch);
                    }
                    return;
                }
                carry.extend_from_slice(slice);
                break;
            }
        }
    }

    if !carry.is_empty() && carry.len() <= MAX_TCP_LINE_BYTES {
        if let Ok((line_str, ascii)) = validate_utf8_ascii(&carry) {
            let mut ts = None;
            if parse_opentsdb_telnet_line_into_flat(
                line_str,
                ascii,
                &mut ts,
                name_key_span,
                &mut batch.flat,
            )
            .is_err()
            {
                sink.record_error();
            }
        } else {
            sink.record_error();
        }
    }

    if !batch.is_empty() {
        sink.submit(batch);
    }
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    while rx.changed().await.is_ok() {
        if *rx.borrow() {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{get_label, metric_name};
    use tokio::io::AsyncWriteExt as _;

    #[test]
    fn parses_opentsdb_single_and_array_json_and_telnet() {
        let single = br#"{"metric":"sys.cpu.user","timestamp":1700000000,"value":18.5,"tags":{"host":"web01"}}"#;
        let b1 = parse_opentsdb_json(single, 0).unwrap();
        let s1 = b1.all_samples_cloned();
        assert_eq!(s1.len(), 1);
        assert_eq!(metric_name(&s1[0].labels), Some("sys.cpu.user"));
        assert_eq!(get_label(&s1[0].labels, "host"), Some("web01"));
        assert_eq!(s1[0].ts_ms, 1_700_000_000_000);

        let arr = br#"[{"metric":"m1","timestamp":1700000001000,"value":"42.25","tags":{"a":"b"}},{"metric":"m2","timestamp":1700000002,"value":7,"tags":{}}]"#;
        let b2 = parse_opentsdb_json(arr, 0).unwrap();
        let s2 = b2.all_samples_cloned();
        assert_eq!(s2.len(), 2);
        assert_eq!(s2[0].value, 42.25);
        assert_eq!(s2[0].ts_ms, 1_700_000_001_000);
        assert_eq!(s2[1].ts_ms, 1_700_000_002_000);

        let s = parse_opentsdb_telnet_line("put net.rx 1700000005 1024 host=n1 iface=eth0", 0)
            .unwrap()
            .unwrap();
        assert_eq!(metric_name(&s.labels), Some("net.rx"));
        assert_eq!(get_label(&s.labels, "iface"), Some("eth0"));
        assert_eq!(s.value, 1024.0);
    }

    #[test]
    fn opentsdb_telnet_and_json_edge_cases_bit_exact() {
        // Long metric/tags spanning >= 16 bytes (SIMD token & digit paths), >15-digit integer
        // rounding (2^53 + 1), -0.0, NaN, ±Inf, negative/ms/s timestamps, and UTF-8 tags.
        let s = parse_opentsdb_telnet_line(
            "put system.network.interface.rx_bytes 1700000005123 9007199254740993 host=prod-node-01 city=北京 emoji=😀",
            0,
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            metric_name(&s.labels),
            Some("system.network.interface.rx_bytes")
        );
        assert_eq!(s.ts_ms, 1_700_000_005_123);
        assert_eq!(
            s.value.to_bits(),
            "9007199254740993".parse::<f64>().unwrap().to_bits()
        );
        assert_eq!(get_label(&s.labels, "city"), Some("北京"));
        assert_eq!(get_label(&s.labels, "emoji"), Some("😀"));

        let s_neg_zero = parse_opentsdb_telnet_line("put metric.zero -5 -0.0 k=v", 4242)
            .unwrap()
            .unwrap();
        assert_eq!(s_neg_zero.ts_ms, 4242);
        assert_eq!(s_neg_zero.value.to_bits(), (-0.0f64).to_bits());

        let s_exact_int =
            parse_opentsdb_telnet_line("put metric.exact 1700000000 999999999999999 k=v", 0)
                .unwrap()
                .unwrap();
        assert_eq!(s_exact_int.ts_ms, 1_700_000_000_000);
        assert_eq!(
            s_exact_int.value.to_bits(),
            999_999_999_999_999f64.to_bits()
        );

        let s_inf = parse_opentsdb_telnet_line("put metric.inf 1700000000 -inf k=v", 0)
            .unwrap()
            .unwrap();
        assert_eq!(s_inf.value.to_bits(), f64::NEG_INFINITY.to_bits());

        let s_nan = parse_opentsdb_telnet_line("put metric.nan 1700000000 NaN k=v", 0)
            .unwrap()
            .unwrap();
        assert!(s_nan.value.is_nan());

        // Also test flat path directly and JSON string timestamp/value visitors.
        let mut flat = FlatBatch::default();
        let name_span = flat.push_bytes(b"__name__").unwrap();
        let mut lazy = Some(999);
        assert!(
            parse_opentsdb_telnet_line_into_flat(
                "put long.metric.flat.path 1700000000 -0 host=web-01 region=eu-west-1",
                true,
                &mut lazy,
                name_span,
                &mut flat,
            )
            .unwrap()
        );
        assert_eq!(flat.samples[0].value.to_bits(), (-0.0f64).to_bits());
        assert_eq!(flat.samples[0].ts_ms, 1_700_000_000_000);

        let json = r#"{"metric":"m.str","timestamp":"1700000001234","value":"9007199254740993","tags":{"city":"北京"}}"#.as_bytes();
        let b = parse_opentsdb_json(json, 0).unwrap();
        let ss = b.all_samples_cloned();
        assert_eq!(ss[0].ts_ms, 1_700_000_001_234);
        assert_eq!(
            ss[0].value.to_bits(),
            "9007199254740993".parse::<f64>().unwrap().to_bits()
        );
        assert_eq!(get_label(&ss[0].labels, "city"), Some("北京"));
    }

    #[tokio::test]
    async fn opentsdb_tcp_listener_ingests_put_lines() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = crate::config::AgentConfig {
            spool_dir: dir.path().join("spool"),
            ..Default::default()
        };
        let stats = Arc::new(crate::stats::AgentStats::new());
        let pipe = Arc::new(crate::AgentPipeline::from_config(&cfg, Arc::clone(&stats)).unwrap());
        let sink = PushIngestHandle::new(
            Arc::new(parking_lot::RwLock::new(Arc::clone(&pipe))),
            Arc::clone(&stats),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (tx, rx) = watch::channel(false);
        let handle = spawn_opentsdb_tcp(listener, sink, rx);

        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(b"put disk.busy 1700000010 0.9 host=db1\n")
            .await
            .unwrap();
        conn.shutdown().await.unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while stats
                .push_samples_total
                .load(std::sync::atomic::Ordering::Relaxed)
                < 1
            {
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("opentsdb tcp sample not ingested");

        let _ = tx.send(true);
        let _ = handle.await;
        pipe.shutdown().await;
    }
}
