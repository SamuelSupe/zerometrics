//! Graphite Plaintext TCP listener (`graphite_addr`) and HTTP `POST /api/v1/import/graphite`.
//!
//! Supports `<metric_path>[;tag1=val1;tag2=val2] <value> [<timestamp>]` lines with strict
//! bounded concurrency, line lengths, idle timeouts, and zero panics.

use crate::http_util::{decompress_bounded, now_ms};
use crate::ingest::{
    MAX_PUSH_BODY_BYTES, MAX_PUSH_SAMPLES, MAX_TCP_CONNECTIONS, MAX_TCP_LINE_BYTES,
    PushIngestHandle, TCP_IDLE_TIMEOUT,
};
use crate::model::{AgentBatch, Label, SeriesSample, normalize_labels};
use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;

const TCP_BATCH_FLUSH_SIZE: usize = 512;

/// Axum HTTP handler for `POST /api/v1/import/graphite`.
pub async fn handle_graphite_http(
    sink: PushIngestHandle,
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
    let Ok(text) = std::str::from_utf8(&raw) else {
        sink.record_error();
        return (StatusCode::BAD_REQUEST, "Graphite body is not valid UTF-8").into_response();
    };
    match parse_graphite_lines(text, now_ms()) {
        Ok(batch) => {
            sink.submit(batch);
            StatusCode::NO_CONTENT.into_response()
        }
        Err(err) => {
            sink.record_error();
            (
                StatusCode::BAD_REQUEST,
                format!("invalid Graphite payload: {err}"),
            )
                .into_response()
        }
    }
}

/// Parse one or more Graphite plaintext lines into an [`AgentBatch`].
pub fn parse_graphite_lines(text: &str, default_ts_ms: i64) -> Result<AgentBatch> {
    let mut batch = AgentBatch::new();
    for (idx, raw_line) in text.split('\n').enumerate() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        ensure!(
            batch.samples.len() < MAX_PUSH_SAMPLES,
            "Graphite payload exceeds maximum {MAX_PUSH_SAMPLES} samples"
        );
        let sample = parse_graphite_line(line, default_ts_ms)
            .with_context(|| format!("invalid Graphite line {}", idx + 1))?;
        batch.samples.push(sample);
    }
    Ok(batch)
}

/// Parse a single Graphite plaintext line: `<path>[;k=v...] <value> [<ts>]`.
pub fn parse_graphite_line(line: &str, default_ts_ms: i64) -> Result<SeriesSample> {
    let mut parts = line.split_whitespace();
    let raw_path = parts.next().context("missing Graphite metric path")?;
    let val_str = parts.next().context("missing Graphite metric value")?;
    let ts_opt = parts.next();
    ensure!(
        parts.next().is_none(),
        "unexpected extra tokens in Graphite line"
    );

    let mut tag_iter = raw_path.split(';');
    let metric = tag_iter.next().unwrap_or("").trim();
    ensure!(!metric.is_empty(), "empty Graphite metric name");

    let mut labels = vec![Label::new("__name__", metric)];
    for tag in tag_iter {
        if let Some((k, v)) = tag.split_once('=')
            && !k.is_empty()
            && !v.is_empty()
            && k != "__name__"
        {
            labels.push(Label::new(k.trim(), v.trim()));
        }
    }
    normalize_labels(&mut labels);

    let value: f64 = val_str
        .parse()
        .with_context(|| format!("invalid Graphite float {val_str:?}"))?;

    let ts_ms = match ts_opt {
        Some(ts_str) => {
            let parsed_f: f64 = ts_str
                .parse()
                .with_context(|| format!("invalid Graphite timestamp {ts_str:?}"))?;
            ensure!(parsed_f.is_finite(), "non-finite Graphite timestamp");
            if parsed_f <= 0.0 {
                default_ts_ms
            } else if parsed_f < 100_000_000_000.0 {
                (parsed_f * 1000.0).round() as i64
            } else {
                parsed_f.round() as i64
            }
        }
        None => default_ts_ms,
    };

    Ok(SeriesSample {
        labels,
        value,
        ts_ms,
        start_ts_ms: 0,
    })
}

/// Spawn a bounded Graphite plaintext TCP accept loop that shuts down cleanly on `shutdown_rx`.
pub fn spawn_graphite_tcp(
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
                handle_graphite_connection(stream, conn_sink, conn_shutdown).await;
            });
        }
    })
}

async fn handle_graphite_connection(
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
            Ok(Ok(0)) => break, // EOF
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
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        match parse_graphite_line(trimmed, now_ms()) {
            Ok(sample) => {
                batch.samples.push(sample);
                if batch.samples.len() >= TCP_BATCH_FLUSH_SIZE {
                    sink.submit(std::mem::take(&mut batch));
                }
            }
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
    fn parses_graphite_plaintext_and_tagged_lines() {
        let input = "servers.web01.cpu.usage 42.5 1700000000\nhttp.lat;env=prod;region=eu 0.123 1700000005\n";
        let batch = parse_graphite_lines(input, 9999).unwrap();
        assert_eq!(batch.samples.len(), 2);
        assert_eq!(
            metric_name(&batch.samples[0].labels),
            Some("servers.web01.cpu.usage")
        );
        assert_eq!(batch.samples[0].value, 42.5);
        assert_eq!(batch.samples[0].ts_ms, 1_700_000_000_000);

        assert_eq!(metric_name(&batch.samples[1].labels), Some("http.lat"));
        assert_eq!(get_label(&batch.samples[1].labels, "env"), Some("prod"));
        assert_eq!(get_label(&batch.samples[1].labels, "region"), Some("eu"));
    }

    #[tokio::test]
    async fn graphite_tcp_listener_ingests_lines_and_shuts_down() {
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
        let handle = spawn_graphite_tcp(listener, sink, rx);

        let mut conn = TcpStream::connect(addr).await.unwrap();
        conn.write_all(b"app.req.count 15 1700000000\napp.err.count 2 1700000001\n")
            .await
            .unwrap();
        conn.shutdown().await.unwrap();

        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while stats
                .push_samples_total
                .load(std::sync::atomic::Ordering::Relaxed)
                < 2
            {
                tokio::time::sleep(std::time::Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("graphite tcp samples not ingested");

        let _ = tx.send(true);
        let _ = handle.await;
        pipe.shutdown().await;
    }
}
