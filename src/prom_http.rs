//! Prometheus exposition-format HTTP endpoint.
//!
//! - `GET /metrics` — Prometheus text format (`text/plain; version=0.0.4;
//!   charset=utf-8`).
//! - `GET /healthz` — liveness check, returns 200 OK.

use crate::store::MetricStore;
use axum::{
    Router,
    http::{HeaderMap, StatusCode},
    response::Response,
};
use std::sync::Arc;

/// Build the axum Router for the Prometheus exporter endpoints.
pub fn prom_router(store: Arc<MetricStore>) -> Router {
    let metrics_store = Arc::clone(&store);
    Router::new()
        .route(
            "/metrics",
            axum::routing::get(move || {
                let store = Arc::clone(&metrics_store);
                async move { metrics_handler(store).await }
            }),
        )
        .route("/healthz", axum::routing::get(healthz_handler))
}

async fn metrics_handler(store: Arc<MetricStore>) -> Response<String> {
    let body = store.render_metrics();
    let mut headers = HeaderMap::new();
    headers.insert(
        "content-type",
        "text/plain; version=0.0.4; charset=utf-8".parse().unwrap(),
    );
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/plain; version=0.0.4; charset=utf-8")
        .body(body)
        .unwrap()
}

async fn healthz_handler() -> &'static str {
    "ok"
}
