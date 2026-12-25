//! HTTP OTLP receiver — POST /v1/metrics on port 4318.
//!
//! Accepts both `application/x-protobuf` and `application/json` with optional
//! parameters (e.g. `; charset=utf-8`) and optional `Content-Encoding: gzip`.

use crate::batcher::IngestBatcher;
use crate::proto::opentelemetry::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use axum::{
    body::Bytes,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use prost::Message;
use std::sync::Arc;

// ---------------------------------------------------------------------------
// JSON adapter types — standard OTLP proto3 JSON mapping (camelCase fields).
// Deserialized with serde and converted into our prost types for ingestion.
// ---------------------------------------------------------------------------

mod json_adapter {
    use serde::Deserialize;

    // --- Top-level request ---

    #[derive(Debug, Deserialize)]
    pub struct Request {
        #[serde(default)]
        #[serde(rename = "resourceMetrics")]
        pub resource_metrics: Vec<ResourceMetrics>,
    }

    #[derive(Debug, Deserialize)]
    pub struct ResourceMetrics {
        #[serde(default)]
        pub resource: Option<Resource>,
        #[serde(default)]
        #[serde(rename = "scopeMetrics")]
        pub scope_metrics: Vec<ScopeMetrics>,
        #[serde(default)]
        #[serde(rename = "schemaUrl")]
        pub schema_url: String,
    }

    #[derive(Debug, Deserialize)]
    pub struct Resource {
        #[serde(default)]
        pub attributes: Vec<KeyValue>,
        #[serde(default)]
        #[serde(rename = "droppedAttributesCount")]
        pub dropped_attributes_count: u32,
    }

    #[derive(Debug, Deserialize)]
    pub struct ScopeMetrics {
        #[serde(default)]
        pub scope: Option<InstrumentationScope>,
        #[serde(default)]
        pub metrics: Vec<Metric>,
        #[serde(default)]
        #[serde(rename = "schemaUrl")]
        pub schema_url: String,
    }

    #[derive(Debug, Deserialize)]
    pub struct InstrumentationScope {
        #[serde(default)]
        pub name: String,
        #[serde(default)]
        pub version: String,
        #[serde(default)]
        pub attributes: Vec<KeyValue>,
        #[serde(default)]
        #[serde(rename = "droppedAttributesCount")]
        #[allow(dead_code)]
        pub dropped_attributes_count: u32,
    }

    #[derive(Debug, Deserialize)]
    pub struct Metric {
        #[serde(default)]
        pub name: String,
        #[serde(default)]
        pub description: String,
        #[serde(default)]
        pub unit: String,
        #[serde(default)]
        pub gauge: Option<Gauge>,
        #[serde(default)]
        pub sum: Option<Sum>,
        #[serde(default)]
        pub histogram: Option<Histogram>,
    }

    #[derive(Debug, Deserialize)]
    pub struct Gauge {
        #[serde(default)]
        #[serde(rename = "dataPoints")]
        pub data_points: Vec<NumberDataPoint>,
    }

    #[derive(Debug, Deserialize)]
    pub struct Sum {
        #[serde(default)]
        #[serde(rename = "dataPoints")]
        pub data_points: Vec<NumberDataPoint>,
        #[serde(default)]
        #[serde(rename = "aggregationTemporality")]
        pub aggregation_temporality: i32,
        #[serde(default)]
        #[serde(rename = "isMonotonic")]
        pub is_monotonic: bool,
    }

    #[derive(Debug, Deserialize)]
    pub struct Histogram {
        #[serde(default)]
        #[serde(rename = "dataPoints")]
        pub data_points: Vec<HistogramDataPoint>,
        #[serde(default)]
        #[serde(rename = "aggregationTemporality")]
        pub aggregation_temporality: i32,
    }

    #[derive(Debug, Deserialize)]
    pub struct NumberDataPoint {
        #[serde(default)]
        pub attributes: Vec<KeyValue>,
        #[serde(default, deserialize_with = "deserialize_flexible_u64")]
        #[serde(rename = "startTimeUnixNano")]
        pub start_time_unix_nano: u64,
        #[serde(default, deserialize_with = "deserialize_flexible_u64")]
        #[serde(rename = "timeUnixNano")]
        pub time_unix_nano: u64,
        #[serde(default)]
        #[serde(rename = "asDouble")]
        pub as_double: Option<f64>,
        #[serde(default, deserialize_with = "deserialize_flexible_i64_option")]
        #[serde(rename = "asInt")]
        pub as_int: Option<i64>,
    }

    #[derive(Debug, Deserialize)]
    pub struct HistogramDataPoint {
        #[serde(default)]
        pub attributes: Vec<KeyValue>,
        #[serde(default, deserialize_with = "deserialize_flexible_u64")]
        #[serde(rename = "startTimeUnixNano")]
        pub start_time_unix_nano: u64,
        #[serde(default, deserialize_with = "deserialize_flexible_u64")]
        #[serde(rename = "timeUnixNano")]
        pub time_unix_nano: u64,
        #[serde(default)]
        pub sum: Option<f64>,
        #[serde(default, deserialize_with = "deserialize_flexible_u64")]
        pub count: u64,
        #[serde(default)]
        #[serde(rename = "bucketCounts")]
        pub bucket_counts: Vec<u64>,
        #[serde(default)]
        #[serde(rename = "explicitBounds")]
        pub explicit_bounds: Vec<f64>,
    }

    #[derive(Debug, Deserialize)]
    pub struct KeyValue {
        #[serde(default)]
        pub key: String,
        #[serde(default)]
        pub value: Option<AnyValue>,
    }

    #[derive(Debug, Deserialize)]
    pub struct AnyValue {
        #[serde(default)]
        #[serde(rename = "stringValue")]
        pub string_value: Option<String>,
        #[serde(default, deserialize_with = "deserialize_flexible_i64_option")]
        #[serde(rename = "intValue")]
        pub int_value: Option<i64>,
        #[serde(default)]
        #[serde(rename = "doubleValue")]
        pub double_value: Option<f64>,
        #[serde(default)]
        #[serde(rename = "boolValue")]
        pub bool_value: Option<bool>,
    }

    // --- Flexible deserializers for 64-bit ints (string per proto3 JSON, or bare number) ---

    fn deserialize_flexible_u64<'de, D>(deserializer: D) -> Result<u64, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{self, Visitor};
        use std::fmt;

        struct FlexU64;
        impl<'de> Visitor<'de> for FlexU64 {
            type Value = u64;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a u64 integer or a string containing a u64")
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<u64, E> {
                Ok(v)
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<u64, E> {
                u64::try_from(v).map_err(de::Error::custom)
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<u64, E> {
                v.parse::<u64>().map_err(de::Error::custom)
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<u64, E> {
                // Some senders use float for integer fields — truncate
                Ok(v as u64)
            }
        }

        deserializer.deserialize_any(FlexU64)
    }

    fn deserialize_flexible_i64_option<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        use serde::de::{self, Visitor};
        use std::fmt;

        struct FlexI64Option;
        impl<'de> Visitor<'de> for FlexI64Option {
            type Value = Option<i64>;

            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an i64 integer, a string containing an i64, or null")
            }

            fn visit_none<E: de::Error>(self) -> Result<Option<i64>, E> {
                Ok(None)
            }
            fn visit_unit<E: de::Error>(self) -> Result<Option<i64>, E> {
                Ok(None)
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Option<i64>, E> {
                Ok(Some(v))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Option<i64>, E> {
                Ok(Some(v as i64))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Option<i64>, E> {
                v.parse::<i64>().map(Some).map_err(de::Error::custom)
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Option<i64>, E> {
                Ok(Some(v as i64))
            }
        }

        deserializer.deserialize_any(FlexI64Option)
    }

    // --- Conversion helpers ---

    use crate::proto::opentelemetry::proto::{
        collector::metrics::v1::ExportMetricsServiceRequest as ProstRequest,
        common::v1::{
            AnyValue as ProstAnyValue, InstrumentationScope as ProstScope,
            KeyValue as ProstKeyValue, any_value,
        },
        metrics::v1::{
            Gauge as ProstGauge, Histogram as ProstHistogram,
            HistogramDataPoint as ProstHistogramDataPoint, Metric as ProstMetric,
            NumberDataPoint as ProstNumberDataPoint, ResourceMetrics as ProstResourceMetrics,
            ScopeMetrics as ProstScopeMetrics, Sum as ProstSum, metric, number_data_point,
        },
        resource::v1::Resource as ProstResource,
    };

    impl AnyValue {
        fn into_prost(self) -> Option<ProstAnyValue> {
            let value = self
                .string_value
                .map(any_value::Value::StringValue)
                .or_else(|| self.int_value.map(any_value::Value::IntValue))
                .or_else(|| self.double_value.map(any_value::Value::DoubleValue))
                .or_else(|| self.bool_value.map(any_value::Value::BoolValue))?;
            Some(ProstAnyValue { value: Some(value) })
        }
    }

    impl KeyValue {
        fn into_prost(self) -> ProstKeyValue {
            ProstKeyValue {
                key: self.key,
                value: self.value.and_then(|v| v.into_prost()),
                ..Default::default()
            }
        }
    }

    impl NumberDataPoint {
        fn into_prost(self) -> ProstNumberDataPoint {
            let value = self
                .as_double
                .map(number_data_point::Value::AsDouble)
                .or_else(|| self.as_int.map(number_data_point::Value::AsInt));

            ProstNumberDataPoint {
                attributes: self
                    .attributes
                    .into_iter()
                    .map(|kv| kv.into_prost())
                    .collect(),
                start_time_unix_nano: self.start_time_unix_nano,
                time_unix_nano: self.time_unix_nano,
                value,
                ..Default::default()
            }
        }
    }

    impl HistogramDataPoint {
        fn into_prost(self) -> ProstHistogramDataPoint {
            ProstHistogramDataPoint {
                attributes: self
                    .attributes
                    .into_iter()
                    .map(|kv| kv.into_prost())
                    .collect(),
                start_time_unix_nano: self.start_time_unix_nano,
                time_unix_nano: self.time_unix_nano,
                sum: self.sum,
                count: self.count,
                bucket_counts: self.bucket_counts,
                explicit_bounds: self.explicit_bounds,
                ..Default::default()
            }
        }
    }

    impl Gauge {
        fn into_prost(self) -> ProstGauge {
            ProstGauge {
                data_points: self
                    .data_points
                    .into_iter()
                    .map(|dp| dp.into_prost())
                    .collect(),
            }
        }
    }

    impl Sum {
        fn into_prost(self) -> ProstSum {
            ProstSum {
                data_points: self
                    .data_points
                    .into_iter()
                    .map(|dp| dp.into_prost())
                    .collect(),
                aggregation_temporality: self.aggregation_temporality,
                is_monotonic: self.is_monotonic,
            }
        }
    }

    impl Histogram {
        fn into_prost(self) -> ProstHistogram {
            ProstHistogram {
                data_points: self
                    .data_points
                    .into_iter()
                    .map(|dp| dp.into_prost())
                    .collect(),
                aggregation_temporality: self.aggregation_temporality,
            }
        }
    }

    impl Metric {
        fn into_prost(self) -> ProstMetric {
            let data = self
                .gauge
                .map(|g| metric::Data::Gauge(g.into_prost()))
                .or_else(|| self.sum.map(|s| metric::Data::Sum(s.into_prost())))
                .or_else(|| {
                    self.histogram
                        .map(|h| metric::Data::Histogram(h.into_prost()))
                });

            ProstMetric {
                name: self.name,
                description: self.description,
                unit: self.unit,
                data,
                ..Default::default()
            }
        }
    }

    impl InstrumentationScope {
        fn into_prost(self) -> ProstScope {
            ProstScope {
                name: self.name,
                version: self.version,
                attributes: self
                    .attributes
                    .into_iter()
                    .map(|kv| kv.into_prost())
                    .collect(),
                ..Default::default()
            }
        }
    }

    impl ScopeMetrics {
        fn into_prost(self) -> ProstScopeMetrics {
            ProstScopeMetrics {
                scope: self.scope.map(|s| s.into_prost()),
                metrics: self.metrics.into_iter().map(|m| m.into_prost()).collect(),
                schema_url: self.schema_url,
            }
        }
    }

    impl Resource {
        fn into_prost(self) -> ProstResource {
            ProstResource {
                attributes: self
                    .attributes
                    .into_iter()
                    .map(|kv| kv.into_prost())
                    .collect(),
                dropped_attributes_count: self.dropped_attributes_count,
                ..Default::default()
            }
        }
    }

    impl ResourceMetrics {
        fn into_prost(self) -> ProstResourceMetrics {
            ProstResourceMetrics {
                resource: self.resource.map(|r| r.into_prost()),
                scope_metrics: self
                    .scope_metrics
                    .into_iter()
                    .map(|sm| sm.into_prost())
                    .collect(),
                schema_url: self.schema_url,
            }
        }
    }

    impl Request {
        pub fn into_prost(self) -> ProstRequest {
            ProstRequest {
                resource_metrics: self
                    .resource_metrics
                    .into_iter()
                    .map(|rm| rm.into_prost())
                    .collect(),
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Content-Type helpers
// ---------------------------------------------------------------------------

/// Extract the media type (before any `;` parameters) from a Content-Type
/// header value, trimmed and lowercased.
fn media_type(content_type: &str) -> &str {
    content_type.split(';').next().unwrap_or("").trim()
}

/// Returns true if the Content-Type value indicates JSON.
fn is_json(content_type: &str) -> bool {
    media_type(content_type) == "application/json"
}

/// Returns true if the Content-Type value indicates protobuf.
fn is_protobuf(content_type: &str) -> bool {
    media_type(content_type) == "application/x-protobuf"
}

// ---------------------------------------------------------------------------
// Handler
// ---------------------------------------------------------------------------

/// Handle POST /v1/metrics — decode protobuf or JSON body, submit for
/// ingestion (immediate or buffered depending on the batcher's flush
/// interval), and return the matching response format.
#[optimize(speed)]
pub async fn otlp_metrics_handler(
    batcher: Arc<IngestBatcher>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let content_type = headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    // Determine request format
    let is_json_req = is_json(content_type);
    let is_proto_req = is_protobuf(content_type);

    if !is_json_req && !is_proto_req {
        return (
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "unsupported Content-Type; expected application/x-protobuf or application/json",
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

    // Decode
    let req = if is_json_req {
        match decode_json(&payload) {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    format!("failed to decode JSON ExportMetricsServiceRequest: {e}"),
                )
                    .into_response();
            }
        }
    } else {
        match ExportMetricsServiceRequest::decode(payload.as_slice()) {
            Ok(r) => r,
            Err(e) => {
                return (
                    StatusCode::BAD_REQUEST,
                    format!("failed to decode ExportMetricsServiceRequest: {e}"),
                )
                    .into_response();
            }
        }
    };

    // Ingest (immediate when the flush interval is 0, otherwise buffered
    // until the next periodic flush or explicit drain).
    batcher.submit(req).await;

    // Build response
    if is_json_req {
        // JSON response: {"partialSuccess": {}} or just {}
        let resp_body = serde_json::json!({"partialSuccess": {}});
        let resp_bytes = serde_json::to_vec(&resp_body).unwrap_or_default();

        // Optionally gzip the response if client accepts it
        let accepts_gzip = headers
            .get("accept-encoding")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.contains("gzip"))
            .unwrap_or(false);

        if accepts_gzip {
            match compress_gzip(&resp_bytes) {
                Ok(compressed) => {
                    return Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "application/json")
                        .header("content-encoding", "gzip")
                        .body(axum::body::Body::from(compressed))
                        .unwrap();
                }
                Err(_) => { /* fall through to uncompressed */ }
            }
        }

        return (
            StatusCode::OK,
            [("content-type", "application/json")],
            resp_bytes,
        )
            .into_response();
    }

    // Protobuf response
    let resp = ExportMetricsServiceResponse {
        partial_success: None,
    };
    let mut resp_bytes = Vec::with_capacity(resp.encoded_len());
    resp.encode(&mut resp_bytes)
        .expect("encode ExportMetricsServiceResponse");

    let accepts_gzip = headers
        .get("accept-encoding")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.contains("gzip"))
        .unwrap_or(false);

    if accepts_gzip {
        match compress_gzip(&resp_bytes) {
            Ok(compressed) => {
                return Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/x-protobuf")
                    .header("content-encoding", "gzip")
                    .body(axum::body::Body::from(compressed))
                    .unwrap();
            }
            Err(_) => { /* fall through to uncompressed */ }
        }
    }

    (
        StatusCode::OK,
        [("content-type", "application/x-protobuf")],
        resp_bytes,
    )
        .into_response()
}

// ---------------------------------------------------------------------------
// Decode helpers
// ---------------------------------------------------------------------------

#[optimize(speed)]
fn decode_json(payload: &[u8]) -> Result<ExportMetricsServiceRequest, String> {
    let json_req: json_adapter::Request =
        serde_json::from_slice(payload).map_err(|e| e.to_string())?;
    Ok(json_req.into_prost())
}

#[optimize(speed)]
fn decompress_gzip(data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    use flate2::read::GzDecoder;
    use std::io::Read;

    let mut decoder = GzDecoder::new(data);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out)?;
    Ok(out)
}

#[optimize(speed)]
fn compress_gzip(data: &[u8]) -> Result<Vec<u8>, std::io::Error> {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder.write_all(data)?;
    encoder.finish()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn media_type_parses_simple() {
        assert_eq!(media_type("application/json"), "application/json");
    }

    #[test]
    fn media_type_parses_with_charset() {
        assert_eq!(
            media_type("application/json; charset=utf-8"),
            "application/json"
        );
    }

    #[test]
    fn media_type_parses_protobuf_with_params() {
        assert_eq!(
            media_type("application/x-protobuf; charset=utf-8"),
            "application/x-protobuf"
        );
    }

    #[test]
    fn is_json_true() {
        assert!(is_json("application/json"));
        assert!(is_json("application/json; charset=utf-8"));
    }

    #[test]
    fn is_json_false() {
        assert!(!is_json("application/x-protobuf"));
        assert!(!is_json("text/plain"));
    }

    #[test]
    fn is_protobuf_true() {
        assert!(is_protobuf("application/x-protobuf"));
        assert!(is_protobuf("application/x-protobuf; charset=utf-8"));
    }

    #[test]
    fn decode_minimal_json() {
        let json = r#"{"resourceMetrics":[]}"#;
        let req = decode_json(json.as_bytes()).unwrap();
        assert!(req.resource_metrics.is_empty());
    }

    #[test]
    fn decode_gauge_json() {
        let json = r#"{
            "resourceMetrics": [{
                "resource": {
                    "attributes": [
                        {"key": "service.name", "value": {"stringValue": "myapp"}}
                    ]
                },
                "scopeMetrics": [{
                    "scope": {"name": "test.scope", "version": "1.0"},
                    "metrics": [{
                        "name": "cpu.utilization",
                        "unit": "1",
                        "gauge": {
                            "dataPoints": [{
                                "attributes": [
                                    {"key": "cpu", "value": {"stringValue": "0"}}
                                ],
                                "timeUnixNano": "1000000000",
                                "asDouble": 0.75
                            }]
                        }
                    }]
                }]
            }]
        }"#;

        let req = decode_json(json.as_bytes()).unwrap();
        assert_eq!(req.resource_metrics.len(), 1);

        let rm = &req.resource_metrics[0];
        let resource = rm.resource.as_ref().unwrap();
        assert_eq!(resource.attributes.len(), 1);
        assert_eq!(resource.attributes[0].key, "service.name");

        let sm = &rm.scope_metrics[0];
        let scope = sm.scope.as_ref().unwrap();
        assert_eq!(scope.name, "test.scope");

        let metric = &sm.metrics[0];
        assert_eq!(metric.name, "cpu.utilization");

        if let Some(crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Gauge(g)) =
            &metric.data
        {
            assert_eq!(g.data_points.len(), 1);
            let dp = &g.data_points[0];
            assert_eq!(dp.attributes.len(), 1);
            assert_eq!(dp.time_unix_nano, 1_000_000_000);
        } else {
            panic!("expected gauge");
        }
    }

    #[test]
    fn decode_sum_json() {
        let json = r#"{
            "resourceMetrics": [{
                "resource": {},
                "scopeMetrics": [{
                    "metrics": [{
                        "name": "http.requests",
                        "sum": {
                            "dataPoints": [{
                                "timeUnixNano": "2000000000",
                                "asInt": "42"
                            }],
                            "aggregationTemporality": 1,
                            "isMonotonic": true
                        }
                    }]
                }]
            }]
        }"#;

        let req = decode_json(json.as_bytes()).unwrap();
        let metric = &req.resource_metrics[0].scope_metrics[0].metrics[0];
        assert_eq!(metric.name, "http.requests");

        if let Some(crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Sum(s)) =
            &metric.data
        {
            assert!(s.is_monotonic);
            assert_eq!(s.data_points.len(), 1);
        } else {
            panic!("expected sum");
        }
    }

    #[test]
    fn decode_json_with_bare_number_times() {
        // Some senders use bare numbers instead of strings for uint64 fields
        let json = r#"{
            "resourceMetrics": [{
                "resource": {},
                "scopeMetrics": [{
                    "metrics": [{
                        "name": "test.metric",
                        "gauge": {
                            "dataPoints": [{
                                "timeUnixNano": 1000000000,
                                "startTimeUnixNano": 0,
                                "asDouble": 1.0
                            }]
                        }
                    }]
                }]
            }]
        }"#;

        let req = decode_json(json.as_bytes()).unwrap();
        let metric = &req.resource_metrics[0].scope_metrics[0].metrics[0];
        assert_eq!(metric.name, "test.metric");
    }

    #[test]
    fn decode_json_with_histogram() {
        let json = r#"{
            "resourceMetrics": [{
                "resource": {},
                "scopeMetrics": [{
                    "metrics": [{
                        "name": "http.server.duration",
                        "unit": "s",
                        "histogram": {
                            "dataPoints": [{
                                "timeUnixNano": "1000000000",
                                "sum": 1.5,
                                "count": "10",
                                "bucketCounts": [3, 5, 2],
                                "explicitBounds": [0.1, 0.5, 1.0]
                            }],
                            "aggregationTemporality": 2
                        }
                    }]
                }]
            }]
        }"#;

        let req = decode_json(json.as_bytes()).unwrap();
        let metric = &req.resource_metrics[0].scope_metrics[0].metrics[0];

        if let Some(crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Histogram(h)) =
            &metric.data
        {
            assert_eq!(h.data_points.len(), 1);
            let dp = &h.data_points[0];
            assert_eq!(dp.count, 10);
            assert_eq!(dp.bucket_counts, vec![3, 5, 2]);
            assert_eq!(dp.explicit_bounds, vec![0.1, 0.5, 1.0]);
        } else {
            panic!("expected histogram");
        }
    }

    #[test]
    fn decode_json_with_all_attr_types() {
        let json = r#"{
            "resourceMetrics": [{
                "resource": {
                    "attributes": [
                        {"key": "str", "value": {"stringValue": "hello"}},
                        {"key": "int", "value": {"intValue": "42"}},
                        {"key": "float", "value": {"doubleValue": 3.14}},
                        {"key": "flag", "value": {"boolValue": true}}
                    ]
                },
                "scopeMetrics": []
            }]
        }"#;

        let req = decode_json(json.as_bytes()).unwrap();
        let resource = req.resource_metrics[0].resource.as_ref().unwrap();
        assert_eq!(resource.attributes.len(), 4);
    }
}
