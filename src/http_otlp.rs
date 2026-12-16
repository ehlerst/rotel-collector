//! HTTP OTLP receiver — POST /v1/metrics on port 4318.

use crate::ingest::ingest_metrics;
use crate::proto::opentelemetry::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use crate::store::MetricStore;
use axum::{
    body::Bytes,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use prost::Message;
use std::sync::Arc;

/// Handle POST /v1/metrics — decode protobuf body, ingest, return protobuf response.
pub async fn otlp_metrics_handler(
    store: Arc<MetricStore>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    // Validate Content-Type
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if content_type != "application/x-protobuf" {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported Content-Type; expected application/x-protobuf",
        )
            .into_response();
    }

    // Decompress if gzip
    let payload = match headers
        .get("content-encoding")
        .and_then(|v| v.to_str().ok())
    {
        Some("gzip") | Some("x-gzip") => match decompress_gzip(&body) {
            Ok(data) => data,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    format!("failed to decompress gzip body: {e}"),
                )
                    .into_response();
            }
        },
        _ => body.to_vec(),
    };

    // Decode protobuf
    let req = match ExportMetricsServiceRequest::decode(payload.as_slice()) {
        Ok(r) => r,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                format!("failed to decode ExportMetricsServiceRequest: {e}"),
            )
                .into_response();
        }
    };

    // Ingest
    ingest_metrics(&store, &req);

    // Encode response
    let resp = ExportMetricsServiceResponse {
        partial_success: None,
    };
    let mut resp_bytes = Vec::with_capacity(resp.encoded_len());
    resp.encode(&mut resp_bytes)
        .expect("encode ExportMetricsServiceResponse");

    // Optionally gzip the response if client accepts it
    let accepts_gzip = headers
        .get("accept-encoding")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.contains("gzip"))
        .unwrap_or(false);

    if accepts_gzip {
        match compress_gzip(&resp_bytes) {
            Ok(compressed) => {
                let resp = Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/x-protobuf")
                    .header("content-encoding", "gzip")
                    .body(axum::body::Body::from(compressed))
                    .unwrap();
                // Manually set content-length if axum doesn't
                return resp;
            }
            Err(_) => {
                // Fall through to uncompressed
            }
        }
    }

    (
        StatusCode::OK,
        [("content-type", "application/x-protobuf")],
        resp_bytes,
    )
        .into_response()
}

fn decompress_gzip(data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    use flate2::read::GzDecoder;
    use std::io::Read;

    let mut decoder = GzDecoder::new(data);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

fn compress_gzip(data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data)?;
    encoder.finish()
}
