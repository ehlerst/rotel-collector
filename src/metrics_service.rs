use crate::proto::opentelemetry::proto::collector::metrics::v1::metrics_service_server::MetricsService;
use crate::proto::opentelemetry::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use crate::store::MetricStore;
use std::sync::Arc;
use tonic::{Request, Response, Status};

/// MetricsService implementation backed by the shared MetricStore.
pub(crate) struct MetricsServiceImpl {
    store: Arc<MetricStore>,
}

impl MetricsServiceImpl {
    pub(crate) fn new(store: Arc<MetricStore>) -> Self {
        Self { store }
    }
}

#[tonic::async_trait]
impl MetricsService for MetricsServiceImpl {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let req = request.into_inner();

        for resource_metrics in &req.resource_metrics {
            let resource_attrs: Vec<(String, String)> = resource_metrics
                .resource
                .as_ref()
                .map(|r| {
                    r.attributes
                        .iter()
                        .map(|kv| (kv.key.clone(), value_as_string(&kv.value)))
                        .collect()
                })
                .unwrap_or_default();

            for scope_metrics in &resource_metrics.scope_metrics {
                let scope_name = scope_metrics
                    .scope
                    .as_ref()
                    .map(|s| s.name.as_str())
                    .unwrap_or("");
                let scope_version = scope_metrics
                    .scope
                    .as_ref()
                    .and_then(|s| {
                        if s.version.is_empty() {
                            None
                        } else {
                            Some(s.version.as_str())
                        }
                    })
                    .unwrap_or("");

                for metric in &scope_metrics.metrics {
                    let metric_name = &metric.name;
                    let unit = &metric.unit;
                    let description = &metric.description;

                    match &metric.data {
                        Some(data) => match data {
                            crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Gauge(gauge) => {
                                for dp in &gauge.data_points {
                                    let dp_attrs = kv_attrs_to_pairs(&dp.attributes);
                                    let value = data_point_value(dp);
                                    self.store.upsert_gauge(
                                        &resource_attrs,
                                        scope_name,
                                        scope_version,
                                        metric_name,
                                        unit,
                                        description,
                                        &dp_attrs,
                                        value,
                                    );
                                }
                            }
                            crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Sum(sum) => {
                                for dp in &sum.data_points {
                                    let dp_attrs = kv_attrs_to_pairs(&dp.attributes);
                                    let value = data_point_value(dp);
                                    self.store.upsert_sum(
                                        &resource_attrs,
                                        scope_name,
                                        scope_version,
                                        metric_name,
                                        unit,
                                        description,
                                        &dp_attrs,
                                        value,
                                        sum.is_monotonic,
                                    );
                                }
                            }
                            crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Histogram(histogram) => {
                                for dp in &histogram.data_points {
                                    let dp_attrs = kv_attrs_to_pairs(&dp.attributes);
                                    let buckets: Vec<crate::store::HistogramBucket> = dp
                                        .explicit_bounds
                                        .iter()
                                        .zip(dp.bucket_counts.iter())
                                        .map(|(bound, count)| crate::store::HistogramBucket {
                                            upper_bound: *bound,
                                            count: *count,
                                        })
                                        .collect();
                                    self.store.upsert_histogram(
                                        &resource_attrs,
                                        scope_name,
                                        scope_version,
                                        metric_name,
                                        unit,
                                        description,
                                        &dp_attrs,
                                        dp.sum.unwrap_or(0.0),
                                        dp.count,
                                        buckets,
                                    );
                                }
                            }
                            _ => {
                                tracing::debug!(
                                    "skipping unsupported metric data type for {}",
                                    metric_name
                                );
                            }
                        },
                        None => {
                            tracing::debug!("metric {} has no data", metric_name);
                        }
                    }
                }
            }
        }

        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}

/// Extract the numeric value from a NumberDataPoint.
fn data_point_value(dp: &crate::proto::opentelemetry::proto::metrics::v1::NumberDataPoint) -> f64 {
    match &dp.value {
        Some(v) => match v {
            crate::proto::opentelemetry::proto::metrics::v1::number_data_point::Value::AsDouble(
                d,
            ) => *d,
            crate::proto::opentelemetry::proto::metrics::v1::number_data_point::Value::AsInt(i) => {
                *i as f64
            }
        },
        None => 0.0,
    }
}

/// Convert protobuf KeyValue list to owned (String, String) pairs.
fn kv_attrs_to_pairs(
    attrs: &[crate::proto::opentelemetry::proto::common::v1::KeyValue],
) -> Vec<(String, String)> {
    attrs
        .iter()
        .map(|kv| (kv.key.clone(), value_as_string(&kv.value)))
        .collect()
}

/// Render an AnyValue as an owned String.
fn value_as_string(v: &Option<crate::proto::opentelemetry::proto::common::v1::AnyValue>) -> String {
    match v {
        Some(any) => match &any.value {
            Some(val) => match val {
                crate::proto::opentelemetry::proto::common::v1::any_value::Value::StringValue(
                    s,
                ) => s.clone(),
                crate::proto::opentelemetry::proto::common::v1::any_value::Value::IntValue(i) => {
                    i.to_string()
                }
                crate::proto::opentelemetry::proto::common::v1::any_value::Value::DoubleValue(
                    d,
                ) => d.to_string(),
                crate::proto::opentelemetry::proto::common::v1::any_value::Value::BoolValue(b) => {
                    b.to_string()
                }
                _ => String::new(),
            },
            None => String::new(),
        },
        None => String::new(),
    }
}
