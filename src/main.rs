use axum::{Router, routing::get};
use clap::Parser;
use std::net::SocketAddr;
use tonic::transport::Server;

mod metrics_service;
mod proto;

/// rotel-collector — minimal OTLP metrics collector → Prometheus /metrics exporter.
#[derive(Parser, Debug)]
#[command(name = "rotel-collector")]
struct Args {
    /// gRPC OTLP listen address (default: 0.0.0.0:4317).
    #[arg(long, default_value = "0.0.0.0:4317")]
    grpc_listen: SocketAddr,

    /// HTTP /metrics listen address (default: 0.0.0.0:8889).
    #[arg(long, default_value = "0.0.0.0:8889")]
    metrics_listen: SocketAddr,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    let metrics_router = Router::new().route("/metrics", get(metrics_handler));

    let grpc_addr = args.grpc_listen;
    let metrics_addr = args.metrics_listen;

    let metrics_svc = metrics_service::MetricsServiceImpl;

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

async fn metrics_handler() -> String {
    // TODO: render Prometheus text format from the in-memory metric store
    String::new()
}
