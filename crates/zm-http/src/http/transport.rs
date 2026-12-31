use super::{
    access::{Access, Backend},
    cluster, local_routes,
};
use crate::{
    config::Config,
    tenant::{Auth, AuthMode, local::Local},
};
use anyhow::{Context, Result};
use axum::{Router, serve::Listener};
use std::{fs, future::Future, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Semaphore, mpsc},
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier},
    server::TlsStream,
};
use tonic::transport::{Certificate, Identity, ServerTlsConfig};

struct Pinned {
    addr: SocketAddr,
    rx: mpsc::Receiver<(TlsStream<TcpStream>, SocketAddr)>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Pinned {
    fn drop(&mut self) {
        self.task.abort();
    }
}
pub fn pin(auth: &Auth) -> Result<Vec<u8>> {
    let bytes = fs::read(
        auth.identity_dir
            .join(format!("{}.crt", auth.gateway_identity)),
    )?;
    let cert = rustls_pemfile::certs(&mut bytes.as_slice())
        .next()
        .context("empty gateway certificate")??;
    Ok(cert.to_vec())
}
fn files(auth: &Auth) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    let path = &auth.identity_dir;
    Ok((
        fs::read(path.join("ca.crt"))?,
        fs::read(path.join("server.crt"))?,
        fs::read(path.join("server.key"))?,
    ))
}
impl Pinned {
    fn new(tcp: TcpListener, auth: &Auth) -> Result<Self> {
        let (ca, cert, key) = files(auth)?;
        let mut roots = RootCertStore::empty();
        for root in rustls_pemfile::certs(&mut ca.as_slice()) {
            roots.add(root?)?;
        }
        let provider = tokio_rustls::rustls::crypto::CryptoProvider::get_default()
            .context("TLS provider unavailable")?
            .clone();
        let verifier =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider.clone())
                .build()?;
        let keys =
            rustls_pemfile::private_key(&mut key.as_slice())?.context("missing TLS private key")?;
        let chain = rustls_pemfile::certs(&mut cert.as_slice()).collect::<Result<_, _>>()?;
        let mut cfg = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, keys)?;
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        let addr = tcp.local_addr()?;
        let tls = TlsAcceptor::from(Arc::new(cfg));
        let cert = Arc::<[u8]>::from(pin(auth)?);
        let (tx, rx) = mpsc::channel(128);
        let permits = Arc::new(Semaphore::new(64));
        let task = tokio::spawn(async move {
            loop {
                let (stream, peer) = match tcp.accept().await {
                    Ok(v) => v,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                        continue;
                    }
                };
                if tx.is_closed() {
                    break;
                }
                let Ok(permit) = permits.clone().acquire_owned().await else {
                    break;
                };
                let tls = tls.clone();
                let cert = cert.clone();
                let tx = tx.clone();
                tokio::spawn(async move {
                    let _permit = permit;
                    if let Ok(Ok(stream)) =
                        tokio::time::timeout(Duration::from_secs(5), tls.accept(stream)).await
                        && stream
                            .get_ref()
                            .1
                            .peer_certificates()
                            .and_then(|v| v.first())
                            .is_some_and(|c| c.as_ref() == cert.as_ref())
                    {
                        let _ =
                            tokio::time::timeout(Duration::from_secs(5), tx.send((stream, peer)))
                                .await;
                    }
                });
            }
        });
        Ok(Self { addr, rx, task })
    }
}
impl Listener for Pinned {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;
    fn local_addr(&self) -> std::io::Result<SocketAddr> {
        Ok(self.addr)
    }
    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.rx.recv().await {
            Some(pair) => pair,
            None => std::future::pending().await,
        }
    }
}
pub async fn serve_http(
    web: TcpListener,
    app: Router,
    auth: &Auth,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    match auth.mode {
        AuthMode::Jwt => {
            axum::serve(web, app)
                .with_graceful_shutdown(shutdown)
                .await?
        }
        AuthMode::TrustedGatewayMtls => {
            axum::serve(Pinned::new(web, auth)?, app)
                .with_graceful_shutdown(shutdown)
                .await?
        }
    }
    Ok(())
}

async fn serve(
    a: Arc<Access>,
    app: Router,
    web: TcpListener,
    grpc: Option<TcpListener>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let (tx, rx) = tokio::sync::watch::channel(false);
    let wait = |mut r: tokio::sync::watch::Receiver<bool>| async move {
        let _ = r.wait_for(|&stop| stop).await;
    };
    let auth = &a.platform().auth;
    let http = serve_http(web, app, auth, wait(rx.clone()));
    let collector = async {
        if let Some(listener) = grpc {
            let mut server = tonic::transport::Server::builder();
            let pin = if auth.mode == AuthMode::TrustedGatewayMtls {
                let (ca, cert, key) = files(auth)?;
                server = server.tls_config(
                    ServerTlsConfig::new()
                        .identity(Identity::from_pem(cert, key))
                        .client_ca_root(Certificate::from_pem(ca)),
                )?;
                Some(pin(auth)?)
            } else {
                None
            };
            server
                .add_service(super::otlp::service(a.clone(), pin))
                .serve_with_incoming_shutdown(
                    tokio_stream::wrappers::TcpListenerStream::new(listener),
                    wait(rx),
                )
                .await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let both = async {
        tokio::try_join!(http, collector)?;
        Ok(())
    };
    tokio::pin!(both);
    tokio::select! {
        _=shutdown=>{let _=tx.send(true);both.await}
        r=&mut both=>r,
    }
}

pub async fn standalone(cfg: Config, shutdown: impl Future<Output = ()>) -> Result<()> {
    cfg.platform.validate(&cfg.cluster_id, &cfg)?;
    let web = TcpListener::bind(cfg.http_addr).await?;
    let collector = TcpListener::bind(cfg.grpc_addr).await?;
    let http_addr = web.local_addr()?;
    let grpc_addr = collector.local_addr()?;
    let wal = cfg.wal;
    let a = Access::new(Backend::Local(Local::open(cfg)?))?;
    let app = a.routes(local_routes(), true);
    tracing::info!(%http_addr,%grpc_addr,?wal,zerolang=crate::kernel::enabled(),"ZeroMetrics listening");
    serve(a, app, web, Some(collector), shutdown).await
}
pub async fn gateway(
    hub: Arc<crate::cluster::Hub>,
    web: TcpListener,
    grpc: Option<SocketAddr>,
    shutdown: impl Future<Output = ()>,
) -> Result<()> {
    let a = Access::new(Backend::Cluster(hub.clone()))?;
    let local_queries = Arc::downgrade(&a) as std::sync::Weak<dyn crate::cluster::LocalQueries>;
    let listener = hub.clone().serve_management(local_queries);
    let app = a.routes(cluster::routes(grpc.is_some()), grpc.is_none());
    let collector = if let Some(addr) = grpc {
        let l = TcpListener::bind(addr).await?;
        tracing::info!(addr=%l.local_addr()?,"OTLP gRPC listening");
        Some(l)
    } else {
        None
    };
    let result = tokio::select! {
        r=listener=>r,
        r=serve(a, app, web, collector, shutdown)=>r,
    };
    hub.drain_writes().await;
    result
}
