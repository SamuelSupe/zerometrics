use super::*;
use crate::{cluster::Gateway, query::remote, storage::object::ColdFailure, tenant::auth::Denied};
use axum::body::Body;

pub(super) async fn local(
    State(app): State<App>,
    State(work): State<queries::Execution>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    read(remote::Input::Local(app.db.snapshot()), work, headers, body).await
}
pub(super) async fn cluster(
    State(app): State<App<Arc<Gateway>>>,
    State(work): State<queries::Execution>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    read(remote::Input::Cluster(app.db), work, headers, body).await
}
async fn read(
    input: remote::Input,
    work: queries::Execution,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if headers
        .get(header::CONTENT_ENCODING)
        .is_some_and(|v| !v.as_bytes().eq_ignore_ascii_case(b"snappy"))
        || !headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.split(';').next())
            .is_some_and(|v| v.trim().eq_ignore_ascii_case("application/x-protobuf"))
    {
        return error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "bad_data",
            "expected Snappy protobuf Remote Read",
        );
    }
    let result = tokio::task::spawn_blocking(move || {
        let _permit = work.permit;
        remote::read(input, &body, work.until, work.signal, work.profile)
    })
    .await;
    match result {
        Ok(Ok(mut data)) if !data.chunks => (
            [
                (header::CONTENT_TYPE, "application/x-protobuf"),
                (header::CONTENT_ENCODING, "snappy"),
            ],
            data.frames.pop().unwrap_or_default(),
        )
            .into_response(),
        Ok(Ok(data)) => {
            let stream = tokio_stream::iter(
                data.frames
                    .into_iter()
                    .map(Ok::<_, std::convert::Infallible>),
            );
            let mut response = Body::from_stream(stream).into_response();
            let h = response.headers_mut();
            h.insert(
                header::CONTENT_TYPE,
                header::HeaderValue::from_static(
                    "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse",
                ),
            );
            h.insert(header::CONTENT_LENGTH, data.bytes.into());
            response
        }
        Ok(Err(e)) if e.is::<remote::Invalid>() => error(StatusCode::BAD_REQUEST, "bad_data", e),
        Ok(Err(e)) if matches!(e.downcast_ref::<ColdFailure>(), Some(ColdFailure::Quota)) => {
            Denied::Quota.into_response()
        }
        _ => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            "Remote Read coverage unavailable",
        ),
    }
}
