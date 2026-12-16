//! gRPC OTLP receiver (tonic MetricsService on port 4317).

use crate::ingest::ingest_metrics;
use crate::proto::opentelemetry::proto::collector::metrics::v1::metrics_service_server::MetricsService;
use crate::proto::opentelemetry::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use crate::store::MetricStore;
use std::sync::Arc;
use tonic::{Request, Response, Status};

pub struct GrpcMetricsService {
    store: Arc<MetricStore>,
}

impl GrpcMetricsService {
    pub fn new(store: Arc<MetricStore>) -> Self {
        Self { store }
    }
}

#[tonic::async_trait]
impl MetricsService for GrpcMetricsService {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        let req = request.into_inner();
        ingest_metrics(&self.store, &req);
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}
