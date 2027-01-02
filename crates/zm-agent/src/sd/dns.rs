//! DNS service discovery (`dns_sd_configs`) supporting `SRV`, `A`, `AAAA`, `MX`, and `NS`
//! records via a pure-Rust zero-panic RFC 1035 UDP/TCP resolver (strict 5s timeout, bounded
//! records, compression-pointer loop protection).

use crate::config::DnsSdConfig;
use crate::sd::TargetGroup;
use anyhow::{Context, Result, bail, ensure};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicU16, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpStream, UdpSocket};

/// Hard per-query DNS timeout.
pub const DNS_SD_TIMEOUT: Duration = Duration::from_secs(5);
/// Hard cap on records emitted per DNS SD query.
pub const MAX_DNS_RECORDS: usize = 1024;
const MAX_UDP_PACKET: usize = 4096;
const MAX_TCP_PACKET: usize = 65_535;
const MAX_NAME_JUMPS: usize = 16;

static TX_ID_COUNTER: AtomicU16 = AtomicU16::new(0x1337);

const QTYPE_A: u16 = 1;
const QTYPE_NS: u16 = 2;
const QTYPE_MX: u16 = 15;
const QTYPE_AAAA: u16 = 28;
const QTYPE_SRV: u16 = 33;

#[derive(Debug, Clone, PartialEq, Eq)]
enum DnsRecord {
    A(Ipv4Addr),
    Aaaa(Ipv6Addr),
    Srv {
        priority: u16,
        weight: u16,
        port: u16,
        target: String,
    },
    Mx {
        preference: u16,
        exchange: String,
    },
    Ns(String),
}

/// Discover targets for a [`DnsSdConfig`] using system nameservers from `/etc/resolv.conf`.
pub async fn discover_dns_once(cfg: &DnsSdConfig) -> Result<Vec<TargetGroup>> {
    discover_dns_with_server(cfg, None).await
}

/// Discover targets for a [`DnsSdConfig`], optionally targeting an explicit DNS server address
/// (used by deterministic local tests).
pub async fn discover_dns_with_server(
    cfg: &DnsSdConfig,
    override_server: Option<SocketAddr>,
) -> Result<Vec<TargetGroup>> {
    let record_type = cfg.record_type.trim().to_ascii_uppercase();
    let qtype = match record_type.as_str() {
        "A" => QTYPE_A,
        "AAAA" => QTYPE_AAAA,
        "SRV" => QTYPE_SRV,
        "MX" => QTYPE_MX,
        "NS" => QTYPE_NS,
        other => bail!("unsupported dns_sd record type {other:?}"),
    };

    let servers = match override_server {
        Some(s) => vec![s],
        None => parse_resolv_conf_servers(),
    };

    let mut groups = Vec::new();
    for name in &cfg.names {
        let records = match query_with_fallback(name, qtype, &servers, override_server.is_some())
            .await
        {
            Ok(recs) => recs,
            Err(err) => {
                tracing::warn!(dns_name = %name, record_type = %record_type, error = %err, "dns_sd lookup failed");
                continue;
            }
        };

        let mut targets = Vec::new();
        for rec in records.into_iter().take(MAX_DNS_RECORDS) {
            let mut labels = BTreeMap::new();
            labels.insert("__meta_dns_name".to_owned(), name.clone());
            match rec {
                DnsRecord::A(ip) => {
                    let port = cfg.port.unwrap_or(80);
                    let addr = format!("{ip}:{port}");
                    targets.push((addr, labels));
                }
                DnsRecord::Aaaa(ip) => {
                    let port = cfg.port.unwrap_or(80);
                    let addr = format!("[{ip}]:{port}");
                    targets.push((addr, labels));
                }
                DnsRecord::Srv { port, target, .. } => {
                    let host = target.trim_end_matches('.');
                    if host.is_empty() {
                        continue;
                    }
                    let effective_port = if port > 0 {
                        port
                    } else {
                        cfg.port.unwrap_or(80)
                    };
                    labels.insert("__meta_dns_srv_record_target".to_owned(), host.to_owned());
                    labels.insert(
                        "__meta_dns_srv_record_port".to_owned(),
                        effective_port.to_string(),
                    );
                    let addr = format_host_port(host, effective_port);
                    targets.push((addr, labels));
                }
                DnsRecord::Mx { exchange, .. } => {
                    let host = exchange.trim_end_matches('.');
                    if host.is_empty() {
                        continue;
                    }
                    labels.insert("__meta_dns_mx_record_target".to_owned(), host.to_owned());
                    let addr = match cfg.port {
                        Some(p) => format_host_port(host, p),
                        None => host.to_owned(),
                    };
                    targets.push((addr, labels));
                }
                DnsRecord::Ns(ns) => {
                    let host = ns.trim_end_matches('.');
                    if host.is_empty() {
                        continue;
                    }
                    labels.insert("__meta_dns_ns_record_target".to_owned(), host.to_owned());
                    let addr = match cfg.port {
                        Some(p) => format_host_port(host, p),
                        None => host.to_owned(),
                    };
                    targets.push((addr, labels));
                }
            }
        }

        for (idx, (addr, labels)) in targets.into_iter().enumerate() {
            groups.push(TargetGroup {
                source: format!("dns:{name}:{record_type}:{idx}"),
                targets: vec![addr],
                labels,
            });
        }
    }

    Ok(groups)
}

fn format_host_port(host: &str, port: u16) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

async fn query_with_fallback(
    name: &str,
    qtype: u16,
    servers: &[SocketAddr],
    strict_server: bool,
) -> Result<Vec<DnsRecord>> {
    let mut last_err = None;
    for &server in servers {
        match tokio::time::timeout(DNS_SD_TIMEOUT, query_dns_server(server, name, qtype)).await {
            Ok(Ok(recs)) => return Ok(recs),
            Ok(Err(e)) => last_err = Some(e),
            Err(_) => last_err = Some(anyhow::anyhow!("DNS query timed out after 5s")),
        }
    }

    // Fallback to OS resolver for A/AAAA when system resolv.conf did not answer (e.g. /etc/hosts).
    if !strict_server && matches!(qtype, QTYPE_A | QTYPE_AAAA) {
        let lookup_target = format!("{name}:0");
        if let Ok(Ok(addrs)) =
            tokio::time::timeout(DNS_SD_TIMEOUT, tokio::net::lookup_host(lookup_target)).await
        {
            let mut out = Vec::new();
            for sa in addrs {
                match (qtype, sa.ip()) {
                    (QTYPE_A, IpAddr::V4(v4)) => out.push(DnsRecord::A(v4)),
                    (QTYPE_AAAA, IpAddr::V6(v6)) => out.push(DnsRecord::Aaaa(v6)),
                    _ => {}
                }
                if out.len() >= MAX_DNS_RECORDS {
                    break;
                }
            }
            if !out.is_empty() {
                return Ok(out);
            }
        }
    }

    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("no DNS servers configured")))
}

fn parse_resolv_conf_servers() -> Vec<SocketAddr> {
    let mut out = Vec::new();
    if let Ok(raw) = std::fs::read_to_string("/etc/resolv.conf") {
        for line in raw.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
                continue;
            }
            let mut parts = line.split_whitespace();
            if parts.next() == Some("nameserver")
                && let Some(addr_str) = parts.next()
                && let Ok(ip) = addr_str.parse::<IpAddr>()
            {
                out.push(SocketAddr::new(ip, 53));
            }
        }
    }
    if out.is_empty() {
        out.push(SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 53));
    }
    out
}

async fn query_dns_server(server: SocketAddr, name: &str, qtype: u16) -> Result<Vec<DnsRecord>> {
    let tx_id = TX_ID_COUNTER.fetch_add(1, Ordering::Relaxed);
    let query = encode_dns_query(tx_id, name, qtype)?;

    let bind_addr: SocketAddr = if server.is_ipv6() {
        SocketAddr::new(IpAddr::V6(Ipv6Addr::UNSPECIFIED), 0)
    } else {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0)
    };
    let sock = UdpSocket::bind(bind_addr).await?;
    sock.connect(server).await?;
    sock.send(&query).await?;

    let mut buf = vec![0u8; MAX_UDP_PACKET];
    let n = sock.recv(&mut buf).await?;
    buf.truncate(n);

    // Check Truncated (TC) bit in DNS header flags (byte 2 bit 1 = 0x02) -> retry via TCP!
    if buf.len() >= 12 && (buf[2] & 0x02) != 0 {
        let tcp_resp = query_dns_tcp(server, &query).await?;
        return decode_dns_response(&tcp_resp, tx_id, qtype);
    }

    decode_dns_response(&buf, tx_id, qtype)
}

async fn query_dns_tcp(server: SocketAddr, query: &[u8]) -> Result<Vec<u8>> {
    let mut stream = TcpStream::connect(server).await?;
    let len_u16 = u16::try_from(query.len()).context("DNS query exceeds u16 length")?;
    stream.write_all(&len_u16.to_be_bytes()).await?;
    stream.write_all(query).await?;
    let mut len_buf = [0u8; 2];
    stream.read_exact(&mut len_buf).await?;
    let resp_len = u16::from_be_bytes(len_buf) as usize;
    ensure!(resp_len <= MAX_TCP_PACKET, "DNS TCP response too large");
    let mut out = vec![0u8; resp_len];
    stream.read_exact(&mut out).await?;
    Ok(out)
}

fn encode_dns_query(tx_id: u16, name: &str, qtype: u16) -> Result<Vec<u8>> {
    let trimmed = name.trim().trim_end_matches('.');
    ensure!(!trimmed.is_empty(), "empty DNS name");
    let mut buf = Vec::with_capacity(64);
    buf.extend_from_slice(&tx_id.to_be_bytes());
    buf.extend_from_slice(&0x0100u16.to_be_bytes()); // RD=1 standard query
    buf.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT=1
    buf.extend_from_slice(&0u16.to_be_bytes()); // ANCOUNT=0
    buf.extend_from_slice(&0u16.to_be_bytes()); // NSCOUNT=0
    buf.extend_from_slice(&0u16.to_be_bytes()); // ARCOUNT=0

    for label in trimmed.split('.') {
        let bytes = label.as_bytes();
        ensure!(
            !bytes.is_empty() && bytes.len() <= 63,
            "invalid DNS label length in {name:?}"
        );
        buf.push(bytes.len() as u8);
        buf.extend_from_slice(bytes);
    }
    buf.push(0); // Root terminator
    buf.extend_from_slice(&qtype.to_be_bytes());
    buf.extend_from_slice(&1u16.to_be_bytes()); // QCLASS=IN
    Ok(buf)
}

fn decode_dns_response(pkt: &[u8], expected_tx_id: u16, qtype: u16) -> Result<Vec<DnsRecord>> {
    ensure!(pkt.len() >= 12, "truncated DNS response header");
    let tx_id = u16::from_be_bytes([pkt[0], pkt[1]]);
    ensure!(tx_id == expected_tx_id, "DNS transaction ID mismatch");
    let flags = u16::from_be_bytes([pkt[2], pkt[3]]);
    let rcode = flags & 0x000f;
    if rcode == 3 {
        // NXDOMAIN -> empty result
        return Ok(Vec::new());
    }
    ensure!(rcode == 0, "DNS error rcode {rcode}");

    let qdcount = u16::from_be_bytes([pkt[4], pkt[5]]) as usize;
    let ancount = u16::from_be_bytes([pkt[6], pkt[7]]) as usize;

    let mut pos = 12usize;
    for _ in 0..qdcount {
        let (_, next_pos) = decode_dns_name(pkt, pos)?;
        pos = next_pos
            .checked_add(4)
            .context("DNS question section overflow")?;
        ensure!(pos <= pkt.len(), "truncated DNS question section");
    }

    let mut records = Vec::with_capacity(ancount.min(MAX_DNS_RECORDS));
    for _ in 0..ancount {
        if records.len() >= MAX_DNS_RECORDS {
            break;
        }
        let (_, next_pos) = decode_dns_name(pkt, pos)?;
        pos = next_pos;
        ensure!(pos + 10 <= pkt.len(), "truncated DNS answer RR header");
        let rtype = u16::from_be_bytes([pkt[pos], pkt[pos + 1]]);
        let rclass = u16::from_be_bytes([pkt[pos + 2], pkt[pos + 3]]);
        let rdlength = u16::from_be_bytes([pkt[pos + 8], pkt[pos + 9]]) as usize;
        pos += 10;
        ensure!(pos + rdlength <= pkt.len(), "truncated DNS answer RDATA");
        let rdata_start = pos;
        let rdata = &pkt[rdata_start..rdata_start + rdlength];
        pos += rdlength;

        if rclass != 1 || rtype != qtype {
            continue;
        }
        match rtype {
            QTYPE_A if rdata.len() == 4 => {
                records.push(DnsRecord::A(Ipv4Addr::new(
                    rdata[0], rdata[1], rdata[2], rdata[3],
                )));
            }
            QTYPE_AAAA if rdata.len() == 16 => {
                let mut octets = [0u8; 16];
                octets.copy_from_slice(rdata);
                records.push(DnsRecord::Aaaa(Ipv6Addr::from(octets)));
            }
            QTYPE_SRV if rdata.len() >= 7 => {
                let priority = u16::from_be_bytes([rdata[0], rdata[1]]);
                let weight = u16::from_be_bytes([rdata[2], rdata[3]]);
                let port = u16::from_be_bytes([rdata[4], rdata[5]]);
                let (target, _) = decode_dns_name(pkt, rdata_start + 6)?;
                records.push(DnsRecord::Srv {
                    priority,
                    weight,
                    port,
                    target,
                });
            }
            QTYPE_MX if rdata.len() >= 3 => {
                let preference = u16::from_be_bytes([rdata[0], rdata[1]]);
                let (exchange, _) = decode_dns_name(pkt, rdata_start + 2)?;
                records.push(DnsRecord::Mx {
                    preference,
                    exchange,
                });
            }
            QTYPE_NS if !rdata.is_empty() => {
                let (ns, _) = decode_dns_name(pkt, rdata_start)?;
                records.push(DnsRecord::Ns(ns));
            }
            _ => {}
        }
    }

    Ok(records)
}

/// Loop-safe RFC 1035 DNS name decoder supporting compression pointers (max 16 jumps, 255 bytes).
fn decode_dns_name(pkt: &[u8], start: usize) -> Result<(String, usize)> {
    let mut labels: Vec<String> = Vec::new();
    let mut cur = start;
    let mut after_first_jump: Option<usize> = None;
    let mut jumps = 0usize;
    let mut total_bytes = 0usize;

    loop {
        ensure!(cur < pkt.len(), "truncated DNS name");
        let len_byte = pkt[cur];
        if len_byte == 0 {
            let next_pos = after_first_jump.unwrap_or(cur + 1);
            return Ok((labels.join("."), next_pos));
        }
        if (len_byte & 0xc0) == 0xc0 {
            ensure!(cur + 1 < pkt.len(), "truncated DNS compression pointer");
            jumps += 1;
            ensure!(jumps <= MAX_NAME_JUMPS, "DNS compression pointer loop");
            let ptr = (usize::from(len_byte & 0x3f) << 8) | usize::from(pkt[cur + 1]);
            ensure!(ptr < pkt.len(), "DNS compression pointer out of bounds");
            if after_first_jump.is_none() {
                after_first_jump = Some(cur + 2);
            }
            cur = ptr;
            continue;
        }
        ensure!((len_byte & 0xc0) == 0, "invalid DNS label length flags");
        let label_len = usize::from(len_byte);
        cur += 1;
        ensure!(cur + label_len <= pkt.len(), "truncated DNS label bytes");
        total_bytes += label_len + 1;
        ensure!(total_bytes <= 255, "DNS name exceeds 255 octets");
        let label_str = std::str::from_utf8(&pkt[cur..cur + label_len])
            .context("non-UTF-8 DNS label")?
            .to_owned();
        labels.push(label_str);
        cur += label_len;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn encode_dns_name_raw(name: &str, out: &mut Vec<u8>) {
        for part in name.trim_end_matches('.').split('.') {
            if part.is_empty() {
                continue;
            }
            out.push(part.len() as u8);
            out.extend_from_slice(part.as_bytes());
        }
        out.push(0);
    }

    async fn spawn_mock_dns_server() -> (SocketAddr, tokio::task::JoinHandle<()>) {
        let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = sock.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            let mut buf = [0u8; 512];
            while let Ok((n, peer)) = sock.recv_from(&mut buf).await {
                if n < 12 {
                    continue;
                }
                let tx_id = [buf[0], buf[1]];
                // Parse question end to extract qtype.
                let mut pos = 12;
                while pos < n && buf[pos] != 0 {
                    pos += 1 + usize::from(buf[pos]);
                }
                if pos + 5 > n {
                    continue;
                }
                let qend = pos + 5;
                let qtype = u16::from_be_bytes([buf[pos + 1], buf[pos + 2]]);

                let mut resp = Vec::new();
                resp.extend_from_slice(&tx_id);
                resp.extend_from_slice(&0x8180u16.to_be_bytes()); // QR=1, RD=1, RA=1
                resp.extend_from_slice(&1u16.to_be_bytes()); // QDCOUNT=1
                resp.extend_from_slice(&1u16.to_be_bytes()); // ANCOUNT=1
                resp.extend_from_slice(&0u16.to_be_bytes());
                resp.extend_from_slice(&0u16.to_be_bytes());
                resp.extend_from_slice(&buf[12..qend]);

                // Answer RR: pointer to offset 12 (0xc00c)
                resp.extend_from_slice(&[0xc0, 0x0c]);
                resp.extend_from_slice(&qtype.to_be_bytes());
                resp.extend_from_slice(&1u16.to_be_bytes()); // IN
                resp.extend_from_slice(&60u32.to_be_bytes()); // TTL

                match qtype {
                    QTYPE_SRV => {
                        let mut rdata = Vec::new();
                        rdata.extend_from_slice(&10u16.to_be_bytes()); // priority
                        rdata.extend_from_slice(&5u16.to_be_bytes()); // weight
                        rdata.extend_from_slice(&9100u16.to_be_bytes()); // port
                        encode_dns_name_raw("node-1.svc.local", &mut rdata);
                        resp.extend_from_slice(&(rdata.len() as u16).to_be_bytes());
                        resp.extend_from_slice(&rdata);
                    }
                    QTYPE_A => {
                        resp.extend_from_slice(&4u16.to_be_bytes());
                        resp.extend_from_slice(&[10, 20, 30, 40]);
                    }
                    QTYPE_AAAA => {
                        resp.extend_from_slice(&16u16.to_be_bytes());
                        resp.extend_from_slice(
                            &Ipv6Addr::new(0x2001, 0xdb8, 0, 0, 0, 0, 0, 1).octets(),
                        );
                    }
                    _ => continue,
                }
                let _ = sock.send_to(&resp, peer).await;
            }
        });
        (addr, handle)
    }

    #[tokio::test]
    async fn dns_sd_discovers_srv_a_and_aaaa_from_mock_server() {
        let (dns_addr, handle) = spawn_mock_dns_server().await;

        // SRV
        let srv_cfg = DnsSdConfig {
            names: vec!["_metrics._tcp.svc.local".into()],
            record_type: "SRV".into(),
            port: None,
            refresh_interval: Duration::from_secs(30),
        };
        let srv = discover_dns_with_server(&srv_cfg, Some(dns_addr))
            .await
            .unwrap();
        assert_eq!(srv.len(), 1);
        assert_eq!(srv[0].targets, vec!["node-1.svc.local:9100"]);
        assert_eq!(
            srv[0]
                .labels
                .get("__meta_dns_srv_record_port")
                .map(String::as_str),
            Some("9100")
        );

        // A
        let a_cfg = DnsSdConfig {
            names: vec!["api.svc.local".into()],
            record_type: "A".into(),
            port: Some(8080),
            refresh_interval: Duration::from_secs(30),
        };
        let a = discover_dns_with_server(&a_cfg, Some(dns_addr))
            .await
            .unwrap();
        assert_eq!(a.len(), 1);
        assert_eq!(a[0].targets, vec!["10.20.30.40:8080"]);

        // AAAA
        let aaaa_cfg = DnsSdConfig {
            names: vec!["api6.svc.local".into()],
            record_type: "AAAA".into(),
            port: Some(8080),
            refresh_interval: Duration::from_secs(30),
        };
        let aaaa = discover_dns_with_server(&aaaa_cfg, Some(dns_addr))
            .await
            .unwrap();
        assert_eq!(aaaa.len(), 1);
        assert_eq!(aaaa[0].targets, vec!["[2001:db8::1]:8080"]);

        handle.abort();
    }

    #[test]
    fn dns_decoder_rejects_compression_loop() {
        // Packet with self-referential compression pointer at offset 12.
        let pkt = [
            0x12, 0x34, 0x81, 0x80, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xc0, 0x0c,
        ];
        assert!(decode_dns_response(&pkt, 0x1234, QTYPE_A).is_err());
    }
}
