use super::*;
use crate::ingest::otlp::{self, ExportError, Request};
use opentelemetry_proto::tonic::collector::metrics::v1 as pb;
use pb::metrics_service_server::{MetricsService, MetricsServiceServer};
use prost::Message;
use std::{
    io::Read,
    pin::Pin,
    task::{Context as Cx, Poll},
};
use tonic::transport::server::{TcpConnectInfo, TlsConnectInfo};
use tonic::{Status, codec::CompressionEncoding, server::NamedService};

type GrpcReq = axum::http::Request<tonic::body::Body>;
type GrpcResp = axum::http::Response<tonic::body::Body>;
type Mss = MetricsServiceServer<Collector>;
type ExportResp = tonic::Response<pb::ExportMetricsServiceResponse>;

#[derive(Clone, Default)]
pub struct Collector;
#[tonic::async_trait]
impl MetricsService for Collector {
    async fn export(&self, req: tonic::Request<Request>) -> Result<ExportResp, Status> {
        let Some(db) = req.extensions().get::<Inlet>().cloned() else {
            return Err(Status::unauthenticated("authentication required"));
        };
        let inner = req.into_inner();
        let n = inner.encoded_len();
        let res = otlp::submit(&db, inner, n, now_ms()).await;
        res.map(tonic::Response::new).map_err(|e| match e {
            ExportError::Invalid(e) => Status::invalid_argument(e),
            ExportError::Write(WriteError::Quota) => Denied::Quota.grpc(),
            ExportError::Write(_) => Status::unavailable("storage unavailable"),
        })
    }
}

#[derive(Clone)]
pub struct AuthService(Mss, Arc<Access>, Option<Arc<[u8]>>);
impl NamedService for AuthService {
    const NAME: &'static str = <Mss as NamedService>::NAME;
}
impl tower::Service<GrpcReq> for AuthService {
    type Response = GrpcResp;
    type Error = std::convert::Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<GrpcResp, Self::Error>> + Send>>;
    fn poll_ready(&mut self, cx: &mut Cx<'_>) -> Poll<Result<(), Self::Error>> {
        <Mss as tower::Service<GrpcReq>>::poll_ready(&mut self.0, cx)
    }
    fn call(&mut self, mut req: GrpcReq) -> Self::Future {
        let (mut inner, a, pin) = (self.0.clone(), self.1.clone(), self.2.clone());
        std::mem::swap(&mut self.0, &mut inner);
        Box::pin(async move {
            if let Some(exp) = &pin {
                let info = req.extensions().get::<TlsConnectInfo<TcpConnectInfo>>();
                let cs = info.and_then(|i| i.peer_certs());
                if !cs.is_some_and(|v| v.first().is_some_and(|x| x.as_ref() == exp.as_ref())) {
                    let s = Status::unauthenticated("gateway authentication required");
                    return Ok(s.into_http());
                }
            }
            match a.writer(req.headers()).await {
                Ok(inlet) => {
                    req.extensions_mut().insert(inlet);
                    inner.call(req).await
                }
                Err(d) => Ok(d.grpc().into_http()),
            }
        })
    }
}
pub fn service(a: Arc<Access>, pin: Option<Vec<u8>>) -> AuthService {
    let (gz, lim) = (CompressionEncoding::Gzip, a.config().max_request_mib << 20);
    let s = Mss::new(Collector)
        .accept_compressed(gz)
        .send_compressed(gz);
    AuthService(s.max_decoding_message_size(lim), a, pin.map(Into::into))
}

#[derive(Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}
fn reply(st: SC, m: impl Message) -> Response {
    let ct = [(header::CONTENT_TYPE, "application/x-protobuf")];
    (st, ct, m.encode_to_vec()).into_response()
}
fn rpc_err(st: SC, msg: impl Display) -> Response {
    let (code, retry) = match st {
        SC::TOO_MANY_REQUESTS => (8, true),
        SC::SERVICE_UNAVAILABLE => (14, true),
        _ => (3, false),
    };
    let s = RpcStatus {
        code,
        message: msg.to_string(),
    };
    let r = reply(st, s);
    if retry { with_retry(r) } else { r }
}
fn unav_err(e: impl Display, what: &str) -> Response {
    tracing::warn!(error = %e, "{what}");
    rpc_err(SC::SERVICE_UNAVAILABLE, "storage unavailable")
}
fn decode_http(body: &Bytes, gzip: bool, max: usize) -> Result<(Request, usize), String> {
    let mut raw = Vec::new();
    let data: &[u8] = if gzip {
        let mut gz = flate2::read::MultiGzDecoder::new(&body[..]).take((max + 1) as u64);
        gz.read_to_end(&mut raw).map_err(|e| e.to_string())?;
        if raw.len() > max {
            return Err("uncompressed request exceeds size limit".into());
        }
        &raw
    } else {
        &body[..]
    };
    let r = Request::decode(data).map_err(|e| e.to_string())?;
    Ok((r, data.len()))
}
pub(super) async fn write(S(app): S<Inlet>, h: HeaderMap, b: Bytes) -> Result<Response, Response> {
    let (ts, mt) = (now_ms(), SC::UNSUPPORTED_MEDIA_TYPE);
    let ct = hdr(&h, header::CONTENT_TYPE).and_then(|v| v.split(';').next());
    if !ct.is_some_and(|v| v.trim().eq_ignore_ascii_case("application/x-protobuf")) {
        return Err(rpc_err(mt, "expected application/x-protobuf"));
    }
    let gz = match hdr(&h, header::CONTENT_ENCODING).map(str::trim) {
        Some(e) if e.eq_ignore_ascii_case("gzip") => true,
        None => false,
        Some(e) if e.is_empty() || e.eq_ignore_ascii_case("identity") => false,
        _ => return Err(rpc_err(mt, "expected gzip or uncompressed metrics")),
    };
    let max = app.max_body();
    let job = decode_body(b, move |b| decode_http(&b, gz, max)).await;
    let dec = job.map_err(|e| unav_err(e, "OTLP decode task failed"))?;
    let (req, len) = dec.map_err(|e| rpc_err(SC::BAD_REQUEST, e))?;
    let res = otlp::submit(&app, req, len, ts).await;
    res.map(|r| reply(SC::OK, r)).map_err(|e| match e {
        ExportError::Invalid(e) => rpc_err(SC::BAD_REQUEST, e),
        ExportError::Write(WriteError::Quota) => {
            rpc_err(SC::TOO_MANY_REQUESTS, "tenant quota exhausted")
        }
        ExportError::Write(e) => unav_err(e, "OTLP write failed"),
    })
}
