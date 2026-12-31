use super::*;
use crate::ingest::otlp::{self, ExportError, Request};
use opentelemetry_proto::tonic::collector::metrics::v1::{
    ExportMetricsServiceResponse as OtlpResponse,
    metrics_service_server::{MetricsService, MetricsServiceServer},
};
use prost::Message;
use std::io::Read;
use tonic::{Status, codec::CompressionEncoding};

#[derive(Clone)]
pub struct Collector {
    access: std::sync::Arc<super::Access>,
    pin: Option<Vec<u8>>,
}

#[tonic::async_trait]
impl MetricsService for Collector {
    async fn export(
        &self,
        req: tonic::Request<Request>,
    ) -> Result<tonic::Response<OtlpResponse>, Status> {
        if let Some(expected) = &self.pin
            && !req
                .peer_certs()
                .is_some_and(|v| v.first().is_some_and(|p| p.as_ref() == expected))
        {
            return Err(Status::unauthenticated("gateway authentication required"));
        }
        let headers = req.metadata().clone().into_headers();
        let db = self.access.writer(&headers).await.map_err(|e| e.grpc())?;
        let req = req.into_inner();
        let bytes = req.encoded_len();
        otlp::submit(&db, req, bytes, now_ms())
            .await
            .map(tonic::Response::new)
            .map_err(|e| match e {
                ExportError::Invalid(e) => Status::invalid_argument(e),
                ExportError::Write(crate::storage::WriteError::Quota) => {
                    crate::tenant::auth::Denied::Quota.grpc()
                }
                ExportError::Write(_) => Status::unavailable("storage unavailable"),
            })
    }
}

pub fn service(
    access: std::sync::Arc<super::Access>,
    pin: Option<Vec<u8>>,
) -> MetricsServiceServer<Collector> {
    let max = access.config().max_request_mib << 20;
    MetricsServiceServer::new(Collector { access, pin })
        .accept_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Gzip)
        .max_decoding_message_size(max)
}

#[derive(Message)]
struct RpcStatus {
    #[prost(int32, tag = "1")]
    code: i32,
    #[prost(string, tag = "2")]
    message: String,
}

fn reply(status: StatusCode, message: impl Message) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/x-protobuf")],
        message.encode_to_vec(),
    )
        .into_response()
}

fn invalid(message: impl ToString) -> Response {
    reply(
        StatusCode::BAD_REQUEST,
        RpcStatus {
            code: 3,
            message: message.to_string(),
        },
    )
}

pub(super) async fn write(State(app): State<Inlet>, headers: HeaderMap, body: Bytes) -> Response {
    let start = now_ms();
    let content = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next());
    if !content.is_some_and(|v| v.trim().eq_ignore_ascii_case("application/x-protobuf")) {
        return reply(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            RpcStatus {
                code: 3,
                message: "expected application/x-protobuf".into(),
            },
        );
    }
    let mut raw = vec![];
    let encoding = headers
        .get(header::CONTENT_ENCODING)
        .and_then(|v| v.to_str().ok())
        .map(str::trim);
    let data = match encoding {
        Some(enc) if enc.eq_ignore_ascii_case("gzip") => {
            let mut gzip =
                flate2::read::MultiGzDecoder::new(&body[..]).take((app.max_body() + 1) as u64);
            if let Err(e) = gzip.read_to_end(&mut raw) {
                return invalid(e);
            }
            if raw.len() > app.max_body() {
                return invalid("uncompressed request exceeds size limit");
            }
            &raw[..]
        }
        None => &body[..],
        Some(enc) if enc.eq_ignore_ascii_case("identity") || enc.is_empty() => &body[..],
        _ => {
            return reply(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                RpcStatus {
                    code: 3,
                    message: "expected gzip or uncompressed metrics".into(),
                },
            );
        }
    };
    let request = match Request::decode(data) {
        Ok(req) => req,
        Err(e) => return invalid(e),
    };
    match otlp::submit(&app, request, data.len(), start).await {
        Ok(response) => reply(StatusCode::OK, response),
        Err(ExportError::Invalid(e)) => invalid(e),
        Err(ExportError::Write(WriteError::Quota)) => {
            let mut r = reply(
                StatusCode::TOO_MANY_REQUESTS,
                RpcStatus {
                    code: 8,
                    message: "tenant quota exhausted".into(),
                },
            );
            r.headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
            r
        }
        Err(ExportError::Write(e)) => {
            tracing::warn!(error=%e,"OTLP write failed");
            let mut r = reply(
                StatusCode::SERVICE_UNAVAILABLE,
                RpcStatus {
                    code: 14,
                    message: "storage unavailable".into(),
                },
            );
            r.headers_mut()
                .insert(header::RETRY_AFTER, header::HeaderValue::from_static("1"));
            r
        }
    }
}
