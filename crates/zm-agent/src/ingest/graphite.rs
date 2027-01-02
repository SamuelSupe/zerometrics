//! Graphite Plaintext TCP listener (`graphite_addr`) and HTTP `POST /api/v1/import/graphite`.
//!
//! Supports `<metric_path>[;tag1=val1;tag2=val2] <value> [<timestamp>]` lines with 64 KiB
//! chunked TCP reads (1 timeout per chunk, lazy `now_ms()`), 4,096-sample flat SoA batching,
//! bounded concurrency, line lengths, idle timeouts, and zero panics.

use crate::http_util::{decompress_bounded, now_ms};
use crate::ingest::{
    MAX_PUSH_BODY_BYTES, MAX_PUSH_SAMPLES, MAX_TCP_CONNECTIONS, MAX_TCP_LINE_BYTES,
    PushIngestHandle, TCP_IDLE_TIMEOUT,
};
use crate::model::{AgentBatch, FlatBatch, FlatLabel, Label, SeriesSample, normalize_labels};
use anyhow::{Context, Result, ensure};
use axum::body::Bytes;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use std::sync::Arc;
use tokio::io::AsyncReadExt as _;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinHandle;

const TCP_READ_CHUNK_BYTES: usize = 64 * 1024;
const TCP_BATCH_FLUSH_SIZE: usize = 4_096;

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

/// Parse one or more Graphite plaintext lines directly into [`AgentBatch::flat`].
pub fn parse_graphite_lines(text: &str, default_ts_ms: i64) -> Result<AgentBatch> {
    let est = (text.len() / 48).clamp(16, MAX_PUSH_SAMPLES);
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(text.len().min(16 * 1024 * 1024), est * 3, est),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };
    let name_key_span = batch
        .flat
        .push_bytes(b"__name__")
        .context("flat batch arena overflow")?;
    let mut lazy_ts = Some(default_ts_ms);

    for (idx, raw_line) in text.split('\n').enumerate() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line).trim();
        if line.is_empty() {
            continue;
        }
        ensure!(
            batch.flat.len() < MAX_PUSH_SAMPLES,
            "Graphite payload exceeds maximum {MAX_PUSH_SAMPLES} samples"
        );
        parse_graphite_line_into_flat(line, &mut lazy_ts, name_key_span, &mut batch.flat)
            .with_context(|| format!("invalid Graphite line {}", idx + 1))?;
    }
    Ok(batch)
}

#[inline]
fn parse_graphite_line_into_flat(
    line: &str,
    lazy_default_ts_ms: &mut Option<i64>,
    name_key_span: (u32, u32),
    flat: &mut FlatBatch,
) -> Result<()> {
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

    let value: f64 = val_str
        .parse()
        .with_context(|| format!("invalid Graphite float {val_str:?}"))?;

    let ts_ms = match ts_opt {
        Some(ts_str) => {
            // Fast integer path (99.9% of Graphite timestamps are Unix seconds integers).
            if let Ok(n) = ts_str.parse::<i64>() {
                if n <= 0 {
                    *lazy_default_ts_ms.get_or_insert_with(now_ms)
                } else if n < 100_000_000_000 {
                    n.saturating_mul(1_000)
                } else {
                    n
                }
            } else {
                let parsed_f: f64 = ts_str
                    .parse()
                    .with_context(|| format!("invalid Graphite timestamp {ts_str:?}"))?;
                ensure!(parsed_f.is_finite(), "non-finite Graphite timestamp");
                if parsed_f <= 0.0 {
                    *lazy_default_ts_ms.get_or_insert_with(now_ms)
                } else if parsed_f < 100_000_000_000.0 {
                    (parsed_f * 1000.0).round() as i64
                } else {
                    parsed_f.round() as i64
                }
            }
        }
        None => *lazy_default_ts_ms.get_or_insert_with(now_ms),
    };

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

    for tag in tag_iter {
        if let Some((k, v)) = tag.split_once('=') {
            let kt = k.trim();
            let vt = v.trim();
            if !kt.is_empty() && !vt.is_empty() && kt != "__name__" {
                let (no, nl) = flat
                    .push_bytes(kt.as_bytes())
                    .context("flat batch arena overflow")?;
                let (vo, vl) = flat
                    .push_bytes(vt.as_bytes())
                    .context("flat batch arena overflow")?;
                flat.labels.push(FlatLabel {
                    name_off: no,
                    name_len: nl,
                    val_off: vo,
                    val_len: vl,
                });
            }
        }
    }

    flat.finish_sample(label_start, value, ts_ms, 0);
    Ok(())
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

fn new_tcp_flat_batch() -> (AgentBatch, (u32, u32)) {
    let mut batch = AgentBatch {
        samples: Vec::new(),
        flat: FlatBatch::with_capacity(
            TCP_BATCH_FLUSH_SIZE * 64,
            TCP_BATCH_FLUSH_SIZE * 3,
            TCP_BATCH_FLUSH_SIZE,
        ),
        histograms: Vec::new(),
        exemplars: Vec::new(),
        metadata: Vec::new(),
    };
    let span = batch.flat.push_bytes(b"__name__").unwrap_or((0, 0));
    (batch, span)
}

async fn handle_graphite_connection(
    mut stream: TcpStream,
    sink: PushIngestHandle,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut read_buf = vec![0u8; TCP_READ_CHUNK_BYTES];
    let mut carry: Vec<u8> = Vec::with_capacity(512);
    let (mut batch, mut name_key_span) = new_tcp_flat_batch();

    loop {
        // Fast non-blocking drain if we already have queued batch samples: avoids latency on
        // trickle clients while still batching up to 4,096 samples on sustained streams!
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
                Ok(Ok(0)) => break, // EOF
                Ok(Ok(n)) => n,
                Ok(Err(_)) | Err(_) => break,
            }
        };

        // Compute `now_ms()` LAZILY at most ONCE per 64 KiB chunk!
        let mut chunk_default_ts: Option<i64> = None;
        let mut slice = &read_buf[..n];

        while !slice.is_empty() {
            if let Some(nl_pos) = slice.iter().position(|&b| b == b'\n') {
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
                match std::str::from_utf8(line_bytes) {
                    Ok(line_str) => {
                        let trimmed = line_str.strip_suffix('\r').unwrap_or(line_str).trim();
                        if !trimmed.is_empty() {
                            if parse_graphite_line_into_flat(
                                trimmed,
                                &mut chunk_default_ts,
                                name_key_span,
                                &mut batch.flat,
                            )
                            .is_ok()
                            {
                                if batch.flat.len() >= TCP_BATCH_FLUSH_SIZE {
                                    let (next_batch, next_span) = new_tcp_flat_batch();
                                    let to_send = std::mem::replace(&mut batch, next_batch);
                                    name_key_span = next_span;
                                    sink.submit(to_send);
                                }
                            } else {
                                sink.record_error();
                            }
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

    // Handle final line without trailing newline before EOF.
    if !carry.is_empty() && carry.len() <= MAX_TCP_LINE_BYTES {
        if let Ok(line_str) = std::str::from_utf8(&carry) {
            let trimmed = line_str.strip_suffix('\r').unwrap_or(line_str).trim();
            if !trimmed.is_empty() {
                let mut ts = None;
                if parse_graphite_line_into_flat(trimmed, &mut ts, name_key_span, &mut batch.flat)
                    .is_err()
                {
                    sink.record_error();
                }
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
    fn parses_graphite_plaintext_and_tagged_lines() {
        let input = "servers.web01.cpu.usage 42.5 1700000000\nhttp.lat;env=prod;region=eu 0.123 1700000005\n";
        let batch = parse_graphite_lines(input, 9999).unwrap();
        let samples = batch.all_samples_cloned();
        assert_eq!(samples.len(), 2);
        assert_eq!(
            metric_name(&samples[0].labels),
            Some("servers.web01.cpu.usage")
        );
        assert_eq!(samples[0].value, 42.5);
        assert_eq!(samples[0].ts_ms, 1_700_000_000_000);

        assert_eq!(metric_name(&samples[1].labels), Some("http.lat"));
        assert_eq!(get_label(&samples[1].labels, "env"), Some("prod"));
        assert_eq!(get_label(&samples[1].labels, "region"), Some("eu"));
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
