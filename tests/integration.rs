//! Integration tests for OTLP gRPC and HTTP receivers.

use prost::Message;
use rotel_collector::store::{MetricStore, StoreConfig};
use std::net::SocketAddr;
use std::sync::Arc;

use rotel_collector::proto::opentelemetry::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, metrics_service_client::MetricsServiceClient,
};
use rotel_collector::proto::opentelemetry::proto::common::v1::{
    AnyValue, InstrumentationScope, KeyValue, any_value,
};
use rotel_collector::proto::opentelemetry::proto::metrics::v1::{
    Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, Sum, number_data_point,
};
use rotel_collector::proto::opentelemetry::proto::resource::v1::Resource;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn make_gauge_metric(name: &str, value: f64, attrs: &[(&str, &str)]) -> Metric {
    Metric {
        name: name.to_string(),
        description: String::new(),
        unit: String::new(),
        metadata: vec![],
        data: Some(
            rotel_collector::proto::opentelemetry::proto::metrics::v1::metric::Data::Gauge(Gauge {
                data_points: vec![NumberDataPoint {
                    attributes: attrs
                        .iter()
                        .map(|(k, v)| KeyValue {
                            key: k.to_string(),
                            value: Some(AnyValue {
                                value: Some(any_value::Value::StringValue(v.to_string())),
                            }),
                            key_strindex: 0,
                        })
                        .collect(),
                    start_time_unix_nano: 0,
                    time_unix_nano: 1_000_000_000,
                    value: Some(number_data_point::Value::AsDouble(value)),
                    exemplars: vec![],
                    flags: 0,
                }],
            }),
        ),
    }
}

fn make_sum_metric(name: &str, value: f64, is_monotonic: bool, unit: &str) -> Metric {
    Metric {
        name: name.to_string(),
        description: String::new(),
        unit: unit.to_string(),
        metadata: vec![],
        data: Some(
            rotel_collector::proto::opentelemetry::proto::metrics::v1::metric::Data::Sum(Sum {
                data_points: vec![NumberDataPoint {
                    attributes: vec![],
                    start_time_unix_nano: 0,
                    time_unix_nano: 1_000_000_000,
                    value: Some(number_data_point::Value::AsDouble(value)),
                    exemplars: vec![],
                    flags: 0,
                }],
                aggregation_temporality: 1,
                is_monotonic,
            }),
        ),
    }
}

fn make_resource_metrics(metrics: Vec<Metric>) -> ResourceMetrics {
    ResourceMetrics {
        resource: Some(Resource {
            attributes: vec![KeyValue {
                key: "service.name".to_string(),
                value: Some(AnyValue {
                    value: Some(any_value::Value::StringValue("test-svc".to_string())),
                }),
                key_strindex: 0,
            }],
            dropped_attributes_count: 0,
            entity_refs: vec![],
        }),
        scope_metrics: vec![ScopeMetrics {
            scope: Some(InstrumentationScope {
                name: "test-scope".to_string(),
                version: "1.0".to_string(),
                attributes: vec![],
                dropped_attributes_count: 0,
            }),
            metrics,
            schema_url: String::new(),
        }],
        schema_url: String::new(),
    }
}

fn make_request(metrics: Vec<Metric>) -> ExportMetricsServiceRequest {
    ExportMetricsServiceRequest {
        resource_metrics: vec![make_resource_metrics(metrics)],
    }
}

fn find_available_addr() -> SocketAddr {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
}

// ---------------------------------------------------------------------------
// gRPC integration test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn grpc_ingest_and_scrape() {
    let store = Arc::new(MetricStore::new(StoreConfig {
        max_series: 1000,
        stale_after_secs: 3600,
    }));

    let grpc_addr = find_available_addr();
    let metrics_addr = find_available_addr();

    // Start gRPC server
    let grpc_svc = rotel_collector::grpc::GrpcMetricsService::new(Arc::new(
        rotel_collector::batcher::IngestBatcher::new(Arc::clone(&store), Arc::new(Vec::new()), 0),
    ));
    let grpc_server = tonic::transport::Server::builder()
        .add_service(
            rotel_collector::proto::opentelemetry::proto::collector::metrics::v1::metrics_service_server::MetricsServiceServer::new(grpc_svc),
        )
        .serve(grpc_addr);

    // Start /metrics server
    let metrics_store = Arc::clone(&store);
    let metrics_router = axum::Router::new().route(
        "/metrics",
        axum::routing::get(move || {
            let store = Arc::clone(&metrics_store);
            async move { store.render_metrics() }
        }),
    );
    let metrics_listener = tokio::net::TcpListener::bind(metrics_addr).await.unwrap();
    let metrics_server = axum::serve(metrics_listener, metrics_router.into_make_service());

    tokio::spawn(async move { grpc_server.await.unwrap() });
    tokio::spawn(async move { metrics_server.await.unwrap() });

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Send gRPC request
    let mut client = MetricsServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();

    let req = make_request(vec![make_gauge_metric(
        "system.cpu.utilization",
        0.75,
        &[("cpu", "0")],
    )]);

    client.export(req).await.unwrap();

    // Scrape /metrics
    let metrics_url = format!("http://{metrics_addr}/metrics");
    let resp = reqwest::get(&metrics_url).await.unwrap();
    let body = resp.text().await.unwrap();

    assert!(
        body.contains("system_cpu_utilization"),
        "metrics body:\n{body}"
    );
    assert!(
        body.contains("service_name=\"test-svc\""),
        "metrics body:\n{body}"
    );
    assert!(
        body.contains("otel_scope_name=\"test-scope\""),
        "metrics body:\n{body}"
    );
    assert!(body.contains("0.75"), "metrics body:\n{body}");
}

// ---------------------------------------------------------------------------
// HTTP OTLP integration test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn http_otlp_ingest_and_scrape() {
    let store = Arc::new(MetricStore::new(StoreConfig {
        max_series: 1000,
        stale_after_secs: 3600,
    }));

    let http_addr = find_available_addr();
    let metrics_addr = find_available_addr();

    // Start HTTP OTLP server
    let otlp_batcher = Arc::new(rotel_collector::batcher::IngestBatcher::new(
        Arc::clone(&store),
        Arc::new(Vec::new()),
        0,
    ));
    let otlp_router = axum::Router::new().route(
        "/v1/metrics",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                rotel_collector::http_otlp::otlp_metrics_handler(
                    Arc::clone(&otlp_batcher),
                    headers,
                    body,
                )
            },
        ),
    );
    let http_listener = tokio::net::TcpListener::bind(http_addr).await.unwrap();
    let http_server = axum::serve(http_listener, otlp_router.into_make_service());

    // Start /metrics server
    let metrics_store = Arc::clone(&store);
    let metrics_router = axum::Router::new().route(
        "/metrics",
        axum::routing::get(move || {
            let store = Arc::clone(&metrics_store);
            async move { store.render_metrics() }
        }),
    );
    let metrics_listener = tokio::net::TcpListener::bind(metrics_addr).await.unwrap();
    let metrics_server = axum::serve(metrics_listener, metrics_router.into_make_service());

    tokio::spawn(async move { http_server.await.unwrap() });
    tokio::spawn(async move { metrics_server.await.unwrap() });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // Build protobuf request
    let req = make_request(vec![make_sum_metric("http.requests", 42.0, true, "")]);
    let mut body_bytes = Vec::with_capacity(req.encoded_len());
    req.encode(&mut body_bytes).unwrap();

    // Send HTTP POST
    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{http_addr}/v1/metrics"))
        .header("content-type", "application/x-protobuf")
        .body(body_bytes)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);

    // Scrape /metrics
    let metrics_url = format!("http://{metrics_addr}/metrics");
    let metrics_resp = reqwest::get(&metrics_url).await.unwrap();
    let body = metrics_resp.text().await.unwrap();

    assert!(
        body.contains("http_requests_total"),
        "metrics body:\n{body}"
    );
    assert!(body.contains("42"), "metrics body:\n{body}");
}

// ---------------------------------------------------------------------------
// HTTP error cases
// ---------------------------------------------------------------------------

async fn start_http_server(store: Arc<MetricStore>) -> SocketAddr {
    let addr = find_available_addr();
    let otlp_batcher = Arc::new(rotel_collector::batcher::IngestBatcher::new(
        Arc::clone(&store),
        Arc::new(Vec::new()),
        0,
    ));
    let otlp_router = axum::Router::new().route(
        "/v1/metrics",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                rotel_collector::http_otlp::otlp_metrics_handler(
                    Arc::clone(&otlp_batcher),
                    headers,
                    body,
                )
            },
        ),
    );
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    let server = axum::serve(listener, otlp_router.into_make_service());
    tokio::spawn(async move { server.await.unwrap() });
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    addr
}

#[tokio::test]
async fn http_otlp_wrong_content_type() {
    let store = Arc::new(MetricStore::new(StoreConfig::default()));
    let addr = start_http_server(store).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{addr}/v1/metrics"))
        .header("content-type", "text/plain")
        .body("hello")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 415);
}

#[tokio::test]
async fn http_otlp_invalid_protobuf() {
    let store = Arc::new(MetricStore::new(StoreConfig::default()));
    let addr = start_http_server(store).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{addr}/v1/metrics"))
        .header("content-type", "application/x-protobuf")
        .body(b"not valid protobuf".to_vec())
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 400);
}

// ---------------------------------------------------------------------------
// HTTP gzip test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn http_otlp_gzip_body() {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let store = Arc::new(MetricStore::new(StoreConfig {
        max_series: 1000,
        stale_after_secs: 3600,
    }));

    let addr = start_http_server(Arc::clone(&store)).await;

    // Build and gzip the protobuf request
    let req = make_request(vec![make_gauge_metric("gzip.test", 99.0, &[])]);
    let mut proto_bytes = Vec::with_capacity(req.encoded_len());
    req.encode(&mut proto_bytes).unwrap();

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&proto_bytes).unwrap();
    let gzip_bytes = encoder.finish().unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{addr}/v1/metrics"))
        .header("content-type", "application/x-protobuf")
        .header("content-encoding", "gzip")
        .body(gzip_bytes)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);

    // Verify the metric was ingested
    let body = store.render_metrics();
    assert!(
        body.contains("gzip_test"),
        "gzip metric not found in:\n{body}"
    );
}

// ---------------------------------------------------------------------------
// HTTP OTLP JSON integration tests
// ---------------------------------------------------------------------------

/// Build a helper that starts HTTP OTLP + /metrics servers together.
async fn start_http_and_metrics(store: Arc<MetricStore>) -> (SocketAddr, SocketAddr) {
    let http_addr = find_available_addr();
    let metrics_addr = find_available_addr();

    let otlp_batcher = Arc::new(rotel_collector::batcher::IngestBatcher::new(
        Arc::clone(&store),
        Arc::new(Vec::new()),
        0,
    ));
    let otlp_router = axum::Router::new().route(
        "/v1/metrics",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                rotel_collector::http_otlp::otlp_metrics_handler(
                    Arc::clone(&otlp_batcher),
                    headers,
                    body,
                )
            },
        ),
    );
    let http_listener = tokio::net::TcpListener::bind(http_addr).await.unwrap();
    let http_server = axum::serve(http_listener, otlp_router.into_make_service());

    let metrics_store = Arc::clone(&store);
    let metrics_router = axum::Router::new().route(
        "/metrics",
        axum::routing::get(move || {
            let store = Arc::clone(&metrics_store);
            async move { store.render_metrics() }
        }),
    );
    let metrics_listener = tokio::net::TcpListener::bind(metrics_addr).await.unwrap();
    let metrics_server = axum::serve(metrics_listener, metrics_router.into_make_service());

    tokio::spawn(async move { http_server.await.unwrap() });
    tokio::spawn(async move { metrics_server.await.unwrap() });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    (http_addr, metrics_addr)
}

/// Proxmox-style JSON payload with resource attributes, gauge + sum metrics.
fn proxmox_style_json() -> serde_json::Value {
    serde_json::json!({
        "resourceMetrics": [{
            "resource": {
                "attributes": [
                    {"key": "service.name", "value": {"stringValue": "proxmox-ve"}},
                    {"key": "host.name", "value": {"stringValue": "pve01"}},
                    {"key": "service.instance.id", "value": {"stringValue": "pve01:8006"}}
                ]
            },
            "scopeMetrics": [{
                "scope": {
                    "name": "pvestatd",
                    "version": "8.4.0"
                },
                "metrics": [
                    {
                        "name": "system.cpu.utilization",
                        "description": "CPU utilization",
                        "unit": "1",
                        "gauge": {
                            "dataPoints": [{
                                "attributes": [
                                    {"key": "cpu", "value": {"stringValue": "total"}}
                                ],
                                "timeUnixNano": "1734307200000000000",
                                "asDouble": 0.42
                            }]
                        }
                    },
                    {
                        "name": "system.memory.usage",
                        "description": "Memory usage",
                        "unit": "By",
                        "sum": {
                            "dataPoints": [{
                                "attributes": [
                                    {"key": "state", "value": {"stringValue": "used"}}
                                ],
                                "timeUnixNano": "1734307200000000000",
                                "asInt": "8589934592"
                            }],
                            "aggregationTemporality": 1,
                            "isMonotonic": false
                        }
                    },
                    {
                        "name": "network.io",
                        "description": "Network I/O",
                        "unit": "By",
                        "sum": {
                            "dataPoints": [{
                                "attributes": [
                                    {"key": "device", "value": {"stringValue": "vmbr0"}},
                                    {"key": "direction", "value": {"stringValue": "transmit"}}
                                ],
                                "timeUnixNano": "1734307200000000000",
                                "asInt": "1048576"
                            }],
                            "aggregationTemporality": 1,
                            "isMonotonic": true
                        }
                    }
                ]
            }]
        }]
    })
}

#[tokio::test]
async fn http_otlp_json_uncompressed() {
    let store = Arc::new(MetricStore::new(StoreConfig {
        max_series: 1000,
        stale_after_secs: 3600,
    }));

    let (http_addr, metrics_addr) = start_http_and_metrics(Arc::clone(&store)).await;

    let payload = proxmox_style_json();
    let body_bytes = serde_json::to_vec(&payload).unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{http_addr}/v1/metrics"))
        .header("content-type", "application/json")
        .body(body_bytes)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    assert!(
        resp.headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );

    // Scrape /metrics
    let metrics_resp = reqwest::get(format!("http://{metrics_addr}/metrics"))
        .await
        .unwrap();
    let body = metrics_resp.text().await.unwrap();

    // Gauge metric
    assert!(
        body.contains("system_cpu_utilization_ratio"),
        "missing gauge:\n{body}"
    );
    assert!(body.contains("0.42"), "missing gauge value:\n{body}");
    assert!(body.contains("cpu=\"total\""), "missing cpu label:\n{body}");

    // Non-monotonic sum (memory usage in bytes)
    assert!(
        body.contains("system_memory_usage_bytes"),
        "missing memory metric:\n{body}"
    );
    assert!(body.contains("8589934592"), "missing memory value:\n{body}");
    assert!(
        body.contains("state=\"used\""),
        "missing state label:\n{body}"
    );

    // Monotonic sum (network I/O)
    assert!(
        body.contains("network_io_bytes_total"),
        "missing network metric:\n{body}"
    );
    assert!(body.contains("1048576"), "missing network value:\n{body}");

    // Resource labels
    assert!(
        body.contains("service_name=\"proxmox-ve\""),
        "missing service_name label:\n{body}"
    );
    assert!(
        body.contains("host_name=\"pve01\""),
        "missing host_name label:\n{body}"
    );

    // Scope labels
    assert!(
        body.contains("otel_scope_name=\"pvestatd\""),
        "missing scope name:\n{body}"
    );
    assert!(
        body.contains("otel_scope_version=\"8.4.0\""),
        "missing scope version:\n{body}"
    );

    // HELP and TYPE lines
    assert!(body.contains("# HELP "), "missing HELP line:\n{body}");
    assert!(body.contains("# TYPE "), "missing TYPE line:\n{body}");
}

#[tokio::test]
async fn http_otlp_json_gzip() {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let store = Arc::new(MetricStore::new(StoreConfig {
        max_series: 1000,
        stale_after_secs: 3600,
    }));

    let addr = start_http_server(Arc::clone(&store)).await;

    let payload = serde_json::json!({
        "resourceMetrics": [{
            "resource": {
                "attributes": [
                    {"key": "service.name", "value": {"stringValue": "gzip-test"}}
                ]
            },
            "scopeMetrics": [{
                "metrics": [{
                    "name": "gzip.json.test",
                    "description": "Gzip JSON test metric",
                    "unit": "",
                    "gauge": {
                        "dataPoints": [{
                            "timeUnixNano": "1000000000",
                            "asDouble": 123.45
                        }]
                    }
                }]
            }]
        }]
    });

    let json_bytes = serde_json::to_vec(&payload).unwrap();
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(&json_bytes).unwrap();
    let gzip_bytes = encoder.finish().unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{addr}/v1/metrics"))
        .header("content-type", "application/json")
        .header("content-encoding", "gzip")
        .body(gzip_bytes)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);
    assert!(
        resp.headers()
            .get("content-type")
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );

    // Verify the metric was ingested
    let body = store.render_metrics();
    assert!(
        body.contains("gzip_json_test"),
        "gzip JSON metric not found in:\n{body}"
    );
    assert!(
        body.contains("123.45"),
        "gzip JSON value not found in:\n{body}"
    );
}

#[tokio::test]
async fn http_otlp_json_content_type_with_charset() {
    let store = Arc::new(MetricStore::new(StoreConfig {
        max_series: 1000,
        stale_after_secs: 3600,
    }));

    let (http_addr, metrics_addr) = start_http_and_metrics(Arc::clone(&store)).await;

    let payload = serde_json::json!({
        "resourceMetrics": [{
            "resource": {},
            "scopeMetrics": [{
                "metrics": [{
                    "name": "charset.test",
                    "gauge": {
                        "dataPoints": [{
                            "timeUnixNano": "1000000000",
                            "asDouble": 99.0
                        }]
                    }
                }]
            }]
        }]
    });

    let body_bytes = serde_json::to_vec(&payload).unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{http_addr}/v1/metrics"))
        .header("content-type", "application/json; charset=utf-8")
        .body(body_bytes)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);

    let metrics_resp = reqwest::get(format!("http://{metrics_addr}/metrics"))
        .await
        .unwrap();
    let body = metrics_resp.text().await.unwrap();
    assert!(
        body.contains("charset_test"),
        "charset test metric not found:\n{body}"
    );
}

#[tokio::test]
async fn http_otlp_json_invalid_body() {
    let store = Arc::new(MetricStore::new(StoreConfig::default()));
    let addr = start_http_server(store).await;

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{addr}/v1/metrics"))
        .header("content-type", "application/json")
        .body("not valid json")
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 400);
}

#[tokio::test]
async fn http_otlp_json_protobuf_content_type_with_charset() {
    let store = Arc::new(MetricStore::new(StoreConfig {
        max_series: 1000,
        stale_after_secs: 3600,
    }));

    let (http_addr, metrics_addr) = start_http_and_metrics(Arc::clone(&store)).await;

    let req = make_request(vec![make_gauge_metric("proto.charset.test", 77.0, &[])]);
    let mut body_bytes = Vec::with_capacity(req.encoded_len());
    req.encode(&mut body_bytes).unwrap();

    let client = reqwest::Client::new();
    let resp = client
        .post(format!("http://{http_addr}/v1/metrics"))
        .header("content-type", "application/x-protobuf; charset=utf-8")
        .body(body_bytes)
        .send()
        .await
        .unwrap();

    assert_eq!(resp.status(), 200);

    let metrics_resp = reqwest::get(format!("http://{metrics_addr}/metrics"))
        .await
        .unwrap();
    let body = metrics_resp.text().await.unwrap();
    assert!(
        body.contains("proto_charset_test"),
        "protobuf charset test metric not found:\n{body}"
    );
}

// ---------------------------------------------------------------------------
// Full end-to-end test: gRPC + HTTP → /metrics scrape → verify exact output
// ---------------------------------------------------------------------------

#[tokio::test]
async fn e2e_grpc_and_http_metrics() {
    let store = Arc::new(MetricStore::new(StoreConfig {
        max_series: 1000,
        stale_after_secs: 3600,
    }));

    let grpc_addr = find_available_addr();
    let http_addr = find_available_addr();
    let prom_addr = find_available_addr();

    // Start gRPC server
    let grpc_svc = rotel_collector::grpc::GrpcMetricsService::new(Arc::new(
        rotel_collector::batcher::IngestBatcher::new(Arc::clone(&store), Arc::new(Vec::new()), 0),
    ));
    let grpc_server = tonic::transport::Server::builder()
        .add_service(
            rotel_collector::proto::opentelemetry::proto::collector::metrics::v1::metrics_service_server::MetricsServiceServer::new(grpc_svc),
        )
        .serve(grpc_addr);

    // Start HTTP OTLP server
    let otlp_batcher = Arc::new(rotel_collector::batcher::IngestBatcher::new(
        Arc::clone(&store),
        Arc::new(Vec::new()),
        0,
    ));
    let otlp_router = axum::Router::new().route(
        "/v1/metrics",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                rotel_collector::http_otlp::otlp_metrics_handler(
                    Arc::clone(&otlp_batcher),
                    headers,
                    body,
                )
            },
        ),
    );
    let http_listener = tokio::net::TcpListener::bind(http_addr).await.unwrap();
    let http_server = axum::serve(http_listener, otlp_router.into_make_service());

    // Start Prometheus /metrics + /healthz server
    let prom_router = rotel_collector::prom_http::prom_router(Arc::clone(&store));
    let prom_listener = tokio::net::TcpListener::bind(prom_addr).await.unwrap();
    let prom_server = axum::serve(prom_listener, prom_router.into_make_service());

    tokio::spawn(async move { grpc_server.await.unwrap() });
    tokio::spawn(async move { http_server.await.unwrap() });
    tokio::spawn(async move { prom_server.await.unwrap() });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;

    // --- Send via gRPC: a monotonic sum counter ---
    let mut grpc_client = MetricsServiceClient::connect(format!("http://{grpc_addr}"))
        .await
        .unwrap();

    let grpc_req = make_request(vec![make_sum_metric(
        "http.server.requests",
        100.0,
        true,
        "",
    )]);
    grpc_client.export(grpc_req).await.unwrap();

    // --- Send via HTTP: a gauge ---
    let http_req = make_request(vec![make_gauge_metric(
        "system.memory.usage",
        512.0,
        &[("type", "used")],
    )]);
    let mut body_bytes = Vec::with_capacity(http_req.encoded_len());
    http_req.encode(&mut body_bytes).unwrap();

    let http_client = reqwest::Client::new();
    let resp = http_client
        .post(format!("http://{http_addr}/v1/metrics"))
        .header("content-type", "application/x-protobuf")
        .body(body_bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 200);

    // --- Scrape /metrics ---
    let metrics_resp = reqwest::get(format!("http://{prom_addr}/metrics"))
        .await
        .unwrap();
    assert_eq!(metrics_resp.status(), 200);
    let content_type = metrics_resp
        .headers()
        .get("content-type")
        .unwrap()
        .to_str()
        .unwrap();
    assert!(
        content_type.starts_with("text/plain"),
        "content-type: {content_type}"
    );
    let body = metrics_resp.text().await.unwrap();

    // Verify gRPC-sent counter
    assert!(
        body.contains("http_server_requests_total"),
        "missing counter metric:\n{body}"
    );
    assert!(body.contains("100"), "missing counter value:\n{body}");

    // Verify HTTP-sent gauge
    assert!(
        body.contains("system_memory_usage"),
        "missing gauge metric:\n{body}"
    );
    assert!(body.contains("512"), "missing gauge value:\n{body}");
    assert!(
        body.contains("type=\"used\""),
        "missing gauge label:\n{body}"
    );

    // Verify resource label promotion (both metrics share test-svc resource)
    assert!(
        body.contains("service_name=\"test-svc\""),
        "missing resource label:\n{body}"
    );

    // Verify scope labels
    assert!(
        body.contains("otel_scope_name=\"test-scope\""),
        "missing scope label:\n{body}"
    );

    // Verify HELP and TYPE lines exist
    assert!(body.contains("# HELP "), "missing HELP line:\n{body}");
    assert!(body.contains("# TYPE "), "missing TYPE line:\n{body}");

    // --- Test /healthz ---
    let healthz_resp = reqwest::get(format!("http://{prom_addr}/healthz"))
        .await
        .unwrap();
    assert_eq!(healthz_resp.status(), 200);
    let healthz_body = healthz_resp.text().await.unwrap();
    assert_eq!(healthz_body, "ok");
}
