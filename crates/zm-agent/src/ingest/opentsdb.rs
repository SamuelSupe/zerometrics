//! OpenTSDB HTTP (`POST /api/put`, single JSON object or array) and Telnet TCP (`put ...`)
//! push ingestion with strict DoS bounds and zero panics.

use crate::http_util::{decompress_bounded, now_ms};
use crate::ingest::{
    MAX_PUSH_BODY_BYTES, MAX_PUSH_SAMPLES, MAX_TCP_CONNECTIONS, MAX_TCP_LINE_BYTES,
    PushIngestHandle, TCP_IDLE_TIMEOUT,
};
use crate::model::{AgentBatch, Label, SeriesSample, normalize_labels};
use anyhow::{Context, Result, bail, ensure};
use axum::body::Bytes;
use axum::extract::RawQuery;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;

const TCP_BATCH_FLUSH_SIZE: usize = 512;

#[derive(Debug, Deserialize)]
struct OpenTsdbPoint {
    metric: String,
    timestamp: serde_json::Value,
    value: serde_json::Value,
    #[serde(default)]
    tags: BTreeMap<String, String>,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum OpenTsdbPayload {
    Many(Vec<OpenTsdbPoint>),
    One(OpenTsdbPoint),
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
            let count = batch.samples.len();
            sink.submit(batch);
            let want_summary = raw_query
                .as_deref()
                .is_some_and(|q| q.contains("summary") || q.contains("details"));
            if want_summary {
                let json = serde_json::json!({"success": count, "failed": 0});
                let mut resp = (StatusCode::OK, json.to_string()).into_response();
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

/// Parse OpenTSDB HTTP JSON (single object or array of objects) into an [`AgentBatch`].
pub fn parse_opentsdb_json(raw: &[u8], default_ts_ms: i64) -> Result<AgentBatch> {
    let payload: OpenTsdbPayload =
        serde_json::from_slice(raw).context("failed parsing OpenTSDB JSON")?;
    let points = match payload {
        OpenTsdbPayload::One(p) => vec![p],
        OpenTsdbPayload::Many(v) => v,
    };
    ensure!(
        points.len() <= MAX_PUSH_SAMPLES,
        "OpenTSDB payload exceeds maximum {MAX_PUSH_SAMPLES} samples"
    );

    let mut batch = AgentBatch::new();
    batch.samples.reserve(points.len());

    for p in points {
        let metric = p.metric.trim();
        ensure!(!metric.is_empty(), "OpenTSDB point has empty metric");
        let ts_ms = parse_tsdb_timestamp_json(&p.timestamp, default_ts_ms)?;
        let value = parse_tsdb_value_json(&p.value)?;

        let mut labels = Vec::with_capacity(p.tags.len() + 1);
        labels.push(Label::new("__name__", metric));
        for (k, v) in p.tags {
            if !k.is_empty() && !v.is_empty() && k != "__name__" {
                labels.push(Label::new(k, v));
            }
        }
        normalize_labels(&mut labels);

        batch.samples.push(SeriesSample {
            labels,
            value,
            ts_ms,
            start_ts_ms: 0,
        });
    }
    Ok(batch)
}

fn parse_tsdb_timestamp_json(v: &serde_json::Value, default_ts_ms: i64) -> Result<i64> {
    let n = match v {
        serde_json::Value::Number(num) => num
            .as_i64()
            .or_else(|| num.as_f64().map(|f| f as i64))
            .context("invalid OpenTSDB numeric timestamp")?,
        serde_json::Value::String(s) => s
            .trim()
            .parse::<i64>()
            .context("invalid OpenTSDB string timestamp")?,
        _ => bail!("OpenTSDB timestamp must be integer or numeric string"),
    };
    Ok(normalize_tsdb_ts(n, default_ts_ms))
}

fn parse_tsdb_value_json(v: &serde_json::Value) -> Result<f64> {
    match v {
        serde_json::Value::Number(num) => num.as_f64().context("invalid OpenTSDB numeric value"),
        serde_json::Value::String(s) => s
            .trim()
            .parse::<f64>()
            .with_context(|| format!("invalid OpenTSDB string value {s:?}")),
        _ => bail!("OpenTSDB value must be number or numeric string"),
    }
}

fn normalize_tsdb_ts(ts: i64, default_ts_ms: i64) -> i64 {
    if ts <= 0 {
        default_ts_ms
    } else if ts < 100_000_000_000 {
        ts.saturating_mul(1_000)
    } else {
        ts
    }
}

/// Parse a single OpenTSDB Telnet `put <metric> <timestamp> <value> <tagk>=<tagv>...` line.
/// Returns `Ok(None)` for harmless non-data commands (e.g. `version`, empty line).
pub fn parse_opentsdb_telnet_line(line: &str, default_ts_ms: i64) -> Result<Option<SeriesSample>> {
    let trimmed = line.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("version") {
        return Ok(None);
    }
    let mut parts = trimmed.split_whitespace();
    let cmd = parts.next().unwrap_or("");
    ensure!(
        cmd.eq_ignore_ascii_case("put"),
        "expected OpenTSDB 'put' command, got {cmd:?}"
    );
    let metric = parts.next().context("missing OpenTSDB metric name")?;
    let ts_str = parts.next().context("missing OpenTSDB timestamp")?;
    let val_str = parts.next().context("missing OpenTSDB value")?;

    ensure!(!metric.is_empty(), "empty OpenTSDB metric");
    let ts_raw: i64 = ts_str
        .parse()
        .with_context(|| format!("invalid OpenTSDB timestamp {ts_str:?}"))?;
    let ts_ms = normalize_tsdb_ts(ts_raw, default_ts_ms);
    let value: f64 = val_str
        .parse()
        .with_context(|| format!("invalid OpenTSDB float {val_str:?}"))?;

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

async fn handle_opentsdb_connection(
    stream: TcpStream,
    sink: PushIngestHandle,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut reader = BufReader::new(stream);
    let mut buf = Vec::with_capacity(256);
    let mut batch = AgentBatch::new();

    loop {
        buf.clear();
        let read_res = {
            let mut limited = (&mut reader).take((MAX_TCP_LINE_BYTES + 1) as u64);
            tokio::select! {
                biased;
                _ = wait_shutdown(&mut shutdown_rx) => break,
                r = tokio::time::timeout(TCP_IDLE_TIMEOUT, limited.read_until(b'\n', &mut buf)) => r,
            }
        };

        let n = match read_res {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => n,
            Ok(Err(_)) | Err(_) => break,
        };
        if n > MAX_TCP_LINE_BYTES {
            sink.record_error();
            break;
        }
        let Ok(line) = std::str::from_utf8(&buf) else {
            sink.record_error();
            continue;
        };
        match parse_opentsdb_telnet_line(line, now_ms()) {
            Ok(Some(sample)) => {
                batch.samples.push(sample);
                if batch.samples.len() >= TCP_BATCH_FLUSH_SIZE {
                    sink.submit(std::mem::take(&mut batch));
                }
            }
            Ok(None) => {}
            Err(_) => {
                sink.record_error();
            }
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
        assert_eq!(b1.samples.len(), 1);
        assert_eq!(metric_name(&b1.samples[0].labels), Some("sys.cpu.user"));
        assert_eq!(get_label(&b1.samples[0].labels, "host"), Some("web01"));
        assert_eq!(b1.samples[0].ts_ms, 1_700_000_000_000);

        let arr = br#"[{"metric":"m1","timestamp":1700000001000,"value":"42.25","tags":{"a":"b"}},{"metric":"m2","timestamp":1700000002,"value":7,"tags":{}}]"#;
        let b2 = parse_opentsdb_json(arr, 0).unwrap();
        assert_eq!(b2.samples.len(), 2);
        assert_eq!(b2.samples[0].value, 42.25);
        assert_eq!(b2.samples[0].ts_ms, 1_700_000_001_000);
        assert_eq!(b2.samples[1].ts_ms, 1_700_000_002_000);

        let s = parse_opentsdb_telnet_line("put net.rx 1700000005 1024 host=n1 iface=eth0", 0)
            .unwrap()
            .unwrap();
        assert_eq!(metric_name(&s.labels), Some("net.rx"));
        assert_eq!(get_label(&s.labels, "iface"), Some("eth0"));
        assert_eq!(s.value, 1024.0);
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
