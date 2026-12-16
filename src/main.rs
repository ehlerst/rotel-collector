use axum::{Router, routing::get};
use clap::Parser;
use std::net::SocketAddr;
use std::sync::Arc;
use tonic::transport::Server;

mod metrics_service;
mod normalize;
mod proto;
mod store;

/// rotel-collector — minimal OTLP metrics collector → Prometheus /metrics exporter.
#[derive(Parser, Debug)]
#[command(name = "rotel-collector")]
struct Args {
    /// gRPC OTLP listen address (default: 0.0.0.0:4317).
    #[arg(long, default_value = "0.0.0.0:4317")]
    grpc_listen: SocketAddr,

    /// HTTP OTLP listen address (default: 0.0.0.0:4318).
    #[arg(long, default_value = "0.0.0.0:4318")]
    http_listen: SocketAddr,

    /// Prometheus /metrics listen address (default: 0.0.0.0:8889).
    #[arg(long, default_value = "0.0.0.0:8889")]
    metrics_listen: SocketAddr,

    /// Staleness TTL in seconds (default: 300 = 5 min).
    #[arg(long, default_value = "300")]
    stale_after_secs: u64,

    /// Maximum number of active time series (default: 100000).
    #[arg(long, default_value = "100000")]
    max_series: usize,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    let store = Arc::new(store::MetricStore::new(store::StoreConfig {
        max_series: args.max_series,
        stale_after_secs: args.stale_after_secs,
    }));

    let store_for_handler = Arc::clone(&store);
    let metrics_router = Router::new().route(
        "/metrics",
        get(move || {
            let store = Arc::clone(&store_for_handler);
            async move { metrics_handler(store).await }
        }),
    );

    let grpc_addr = args.grpc_listen;
    let metrics_addr = args.metrics_listen;

    let metrics_svc = metrics_service::MetricsServiceImpl::new(Arc::clone(&store));

    tracing::info!("OTLP gRPC server listening on {}", grpc_addr);
    tracing::info!("Prometheus /metrics server listening on {}", metrics_addr);

    let grpc_server = Server::builder()
        .add_service(
            proto::opentelemetry::proto::collector::metrics::v1::metrics_service_server::MetricsServiceServer::new(metrics_svc),
        )
        .serve(grpc_addr);

    let metrics_server = axum::serve(
        tokio::net::TcpListener::bind(metrics_addr).await?,
        metrics_router.into_make_service(),
    );

    tokio::select! {
        res = grpc_server => {
            tracing::error!("gRPC server exited: {:?}", res);
        }
        res = metrics_server => {
            tracing::error!("Metrics HTTP server exited: {:?}", res);
        }
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("Shutting down");
        }
    }

    Ok(())
}

async fn metrics_handler(store: Arc<store::MetricStore>) -> String {
    store.render_metrics()
}
