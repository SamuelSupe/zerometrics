use super::{
    access::{Access, Backend},
    api, local_routes, *,
};
use crate::tenant::{AuthMode, local::Local};
use axum::serve::Listener;
use std::{
    fs, io,
    pin::Pin,
    task::{Context as Cx, Poll},
};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::{net::TcpStream, sync::mpsc};
use tokio_rustls::rustls::{RootCertStore, ServerConfig, server::WebPkiClientVerifier};
use tokio_rustls::{TlsAcceptor, server::TlsStream};
use tonic::transport::{Certificate, Identity, ServerTlsConfig};

const MAX_TLS_HANDSHAKES: usize = 256;
const TLS_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(2);
const MAX_HTTP_CONNS: usize = 2048;
const HEADER_READ_TIMEOUT: Duration = Duration::from_secs(5);
type IoRes<T = ()> = io::Result<T>;
type PinnedPair = (GuardedIo<TlsStream<TcpStream>>, SocketAddr);

async fn accept_tcp(tcp: &Tcp) -> (TcpStream, SocketAddr) {
    loop {
        match tcp.accept().await {
            Ok(v) => return v,
            Err(_) => sleep(Duration::from_millis(5)).await,
        }
    }
}

pub(super) struct GuardedIo<S>(
    S,
    #[allow(dead_code)] OwnedSemaphorePermit,
    Option<Pin<Box<tokio::time::Sleep>>>,
    u32,
);
impl<S> GuardedIo<S> {
    fn new(s: S, p: OwnedSemaphorePermit, t: Duration) -> Self {
        Self(s, p, Some(Box::pin(sleep(t))), 0)
    }
}
impl<S: AsyncRead + Unpin> AsyncRead for GuardedIo<S> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Cx<'_>, b: &mut ReadBuf<'_>) -> Poll<IoRes> {
        let n = b.filled().len();
        match Pin::new(&mut self.0).poll_read(cx, b) {
            Poll::Ready(Ok(())) => {
                if self.2.is_some() {
                    for &c in &b.filled()[n..] {
                        self.3 = (self.3 << 8) | u32::from(c);
                        if self.3 == 0x0d0a_0d0a || (self.3 & 0xffff) == 0x0a0a {
                            self.2 = None;
                            break;
                        }
                    }
                }
                Poll::Ready(Ok(()))
            }
            Poll::Ready(e) => Poll::Ready(e),
            Poll::Pending => {
                if let Some(d) = &mut self.2
                    && d.as_mut().poll(cx).is_ready()
                {
                    let e = io::Error::new(io::ErrorKind::TimedOut, "HTTP header read timeout");
                    return Poll::Ready(Err(e));
                }
                Poll::Pending
            }
        }
    }
}
impl<S: AsyncWrite + Unpin> AsyncWrite for GuardedIo<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Cx<'_>, b: &[u8]) -> Poll<IoRes<usize>> {
        Pin::new(&mut self.0).poll_write(cx, b)
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Cx<'_>) -> Poll<IoRes> {
        Pin::new(&mut self.0).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Cx<'_>) -> Poll<IoRes> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

pub(super) struct BoundedListener(Tcp, Arc<Semaphore>, Duration);
impl BoundedListener {
    pub(super) fn new(tcp: Tcp, max: usize, t: Duration) -> Self {
        Self(tcp, Arc::new(Semaphore::new(max)), t)
    }
}
impl Listener for BoundedListener {
    type Io = GuardedIo<TcpStream>;
    type Addr = SocketAddr;
    fn local_addr(&self) -> IoRes<SocketAddr> {
        self.0.local_addr()
    }
    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (s, peer) = accept_tcp(&self.0).await;
            if let Ok(p) = self.1.clone().try_acquire_owned() {
                return (GuardedIo::new(s, p, self.2), peer);
            }
        }
    }
}

pub(super) struct Pinned(
    SocketAddr,
    mpsc::Receiver<PinnedPair>,
    tokio::task::JoinHandle<()>,
);
impl Drop for Pinned {
    fn drop(&mut self) {
        self.2.abort();
    }
}
fn read_id(a: &Auth, name: &str) -> Result<Vec<u8>> {
    Ok(fs::read(a.identity_dir.join(name))?)
}
pub fn pin(a: &Auth) -> Result<Vec<u8>> {
    let b = read_id(a, &format!("{}.crt", a.gateway_identity))?;
    let c = rustls_pemfile::certs(&mut &*b).next();
    Ok(c.context("empty gateway certificate")??.to_vec())
}
fn files(a: &Auth) -> Result<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    let (ca, c, k) = ("ca.crt", "server.crt", "server.key");
    Ok((read_id(a, ca)?, read_id(a, c)?, read_id(a, k)?))
}
impl Pinned {
    pub(super) fn new(tcp: Tcp, auth: &Auth) -> Result<Self> {
        let (ca, cert, key) = files(auth)?;
        let mut roots = RootCertStore::empty();
        for r in rustls_pemfile::certs(&mut &*ca) {
            roots.add(r?)?;
        }
        let prov = tokio_rustls::rustls::crypto::CryptoProvider::get_default();
        let prov = prov.context("TLS provider unavailable")?.clone();
        let ver =
            WebPkiClientVerifier::builder_with_provider(Arc::new(roots), prov.clone()).build()?;
        let k = rustls_pemfile::private_key(&mut &*key)?.context("missing TLS private key")?;
        let ch = rustls_pemfile::certs(&mut &*cert).collect::<Result<_, _>>()?;
        let b = ServerConfig::builder_with_provider(prov).with_safe_default_protocol_versions()?;
        let mut cfg = b.with_client_cert_verifier(ver).with_single_cert(ch, k)?;
        cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
        let (tls, p) = (TlsAcceptor::from(Arc::new(cfg)), pin(auth)?.into());
        Self::from_acceptor(tcp, tls, p, MAX_TLS_HANDSHAKES, TLS_HANDSHAKE_TIMEOUT)
    }
    pub(super) fn from_acceptor(
        tcp: Tcp,
        tls: TlsAcceptor,
        cert: Arc<[u8]>,
        max: usize,
        t: Duration,
    ) -> Result<Self> {
        let (addr, (tx, rx)) = (tcp.local_addr()?, mpsc::channel(128));
        let hs = Arc::new(Semaphore::new(max));
        let conns = Arc::new(Semaphore::new(MAX_HTTP_CONNS));
        let task = tokio::spawn(async move {
            loop {
                let (s, peer) = accept_tcp(&tcp).await;
                if tx.is_closed() {
                    break;
                }
                let Ok(hp) = hs.clone().try_acquire_owned() else {
                    continue;
                };
                let (tls, cert, tx, conns) = (tls.clone(), cert.clone(), tx.clone(), conns.clone());
                tokio::spawn(async move {
                    let _hp = hp;
                    if let Ok(Ok(s)) = timeout(t, tls.accept(s)).await {
                        let pc = s.get_ref().1.peer_certificates().and_then(|v| v.first());
                        if pc.is_some_and(|c| c.as_ref() == cert.as_ref())
                            && let Ok(cp) = conns.try_acquire_owned()
                        {
                            let io = GuardedIo::new(s, cp, HEADER_READ_TIMEOUT);
                            let _ = timeout(t, tx.send((io, peer))).await;
                        }
                    }
                });
            }
        });
        Ok(Self(addr, rx, task))
    }
}
impl Listener for Pinned {
    type Io = GuardedIo<TlsStream<TcpStream>>;
    type Addr = SocketAddr;
    fn local_addr(&self) -> IoRes<SocketAddr> {
        Ok(self.0)
    }
    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        match self.1.recv().await {
            Some(p) => p,
            None => std::future::pending().await,
        }
    }
}

pub async fn serve_http(
    w: Tcp,
    app: Router,
    auth: &Auth,
    stop: impl Future<Output = ()> + Send + 'static,
) -> Result<()> {
    match auth.mode {
        AuthMode::Jwt | AuthMode::Oidc => {
            let l = BoundedListener::new(w, MAX_HTTP_CONNS, HEADER_READ_TIMEOUT);
            axum::serve(l, app).with_graceful_shutdown(stop).await?;
        }
        AuthMode::TrustedGatewayMtls => {
            let l = Pinned::new(w, auth)?;
            axum::serve(l, app).with_graceful_shutdown(stop).await?;
        }
    }
    Ok(())
}
async fn serve(
    a: Arc<Access>,
    app: Router,
    (w, g): (Tcp, Option<Tcp>),
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let ((tx, rx), auth) = (tokio::sync::watch::channel(false), &a.platform().auth);
    let wait = |mut r: tokio::sync::watch::Receiver<bool>| async move {
        let _ = r.wait_for(|&s| s).await;
    };
    let http = serve_http(w, app, auth, wait(rx.clone()));
    let collector = async {
        if let Some(l) = g {
            let (mut srv, mut p) = (tonic::transport::Server::builder(), None);
            if auth.mode == AuthMode::TrustedGatewayMtls {
                let (ca, c, k) = files(auth)?;
                let tls = ServerTlsConfig::new().identity(Identity::from_pem(c, k));
                srv = srv.tls_config(tls.client_ca_root(Certificate::from_pem(ca)))?;
                p = Some(pin(auth)?);
            }
            let inc = tokio_stream::wrappers::TcpListenerStream::new(l);
            let svc = srv.add_service(otlp::service(a.clone(), p));
            svc.serve_with_incoming_shutdown(inc, wait(rx)).await?;
        }
        Ok::<_, anyhow::Error>(())
    };
    let sighup = reload::spawn_sighup(a.clone());
    let both = async { tokio::try_join!(http, collector).map(|_| ()) };
    tokio::pin!(both);
    let res =
        tokio::select! { _ = stop => { let _ = tx.send(true); both.await } r = &mut both => r };
    if let Some(h) = sighup {
        h.abort();
    }
    res
}
pub async fn standalone(cfg: Config, stop: impl Future<Output = ()>) -> Result<()> {
    standalone_with_config_path(cfg, None, stop).await
}
pub async fn standalone_with_config_path(
    cfg: Config,
    config_path: Option<std::path::PathBuf>,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    cfg.platform.validate(&cfg.cluster_id, &cfg)?;
    let w = Tcp::bind(cfg.http_addr).await?;
    let g = Tcp::bind(cfg.grpc_addr).await?;
    let (ha, ga, wal) = (w.local_addr()?, g.local_addr()?, cfg.wal);
    let a = Access::new_with_config_path(Backend::Local(Local::open(cfg)?), config_path)?;
    let app = a.routes(local_routes(), true);
    tracing::info!(http_addr = %ha, grpc_addr = %ga, ?wal, zerolang = crate::kernel::enabled(), "ZeroMetrics listening");
    serve(a, app, (w, Some(g)), stop).await
}
pub async fn gateway(
    hub: Arc<Hub>,
    w: Tcp,
    g: OptAddr,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    gateway_with_config_path(hub, w, g, None, stop).await
}
pub async fn gateway_with_config_path(
    hub: Arc<Hub>,
    w: Tcp,
    g: OptAddr,
    config_path: Option<std::path::PathBuf>,
    stop: impl Future<Output = ()>,
) -> Result<()> {
    let a = Access::new_with_config_path(Backend::Cluster(hub.clone()), config_path)?;
    let weak = Arc::downgrade(&a) as std::sync::Weak<dyn crate::cluster::LocalQueries>;
    let mgmt = hub.clone().serve_management(weak);
    let app = a.routes(api::cluster_routes(g.is_some()), g.is_none());
    let grpc = match g {
        Some(addr) => {
            let l = Tcp::bind(addr).await?;
            tracing::info!(addr = %l.local_addr()?, "OTLP gRPC listening");
            Some(l)
        }
        None => None,
    };
    let res = tokio::select! { r = mgmt => r, r = serve(a, app, (w, grpc), stop) => r };
    hub.drain_writes().await;
    res
}
