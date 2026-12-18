//! gRPC OTLP receiver (tonic MetricsService on port 4317).

use crate::batcher::IngestBatcher;
use crate::proto::opentelemetry::proto::collector::metrics::v1::metrics_service_server::MetricsService;
use crate::proto::opentelemetry::proto::collector::metrics::v1::{
    ExportMetricsServiceRequest, ExportMetricsServiceResponse,
};
use std::sync::Arc;
use tonic::{Request, Response, Status};

pub struct GrpcMetricsService {
    batcher: Arc<IngestBatcher>,
}

impl GrpcMetricsService {
    pub fn new(batcher: Arc<IngestBatcher>) -> Self {
        Self { batcher }
    }
}

#[tonic::async_trait]
impl MetricsService for GrpcMetricsService {
    async fn export(
        &self,
        request: Request<ExportMetricsServiceRequest>,
    ) -> Result<Response<ExportMetricsServiceResponse>, Status> {
        self.batcher.submit(request.into_inner()).await;
        Ok(Response::new(ExportMetricsServiceResponse {
            partial_success: None,
        }))
    }
}
