use axum::Router;
use clap::Parser;
use rotel_collector::batcher::IngestBatcher;
use rotel_collector::config;
use rotel_collector::grpc;
use rotel_collector::http_otlp;
use rotel_collector::ingest::AggregateRule;
use rotel_collector::prom_http;
use rotel_collector::proto;
use rotel_collector::store;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tonic::transport::Server;

/// rotel-collector — minimal OTLP metrics collector → Prometheus /metrics exporter.
#[derive(Parser, Debug)]
#[command(name = "rotel-collector")]
struct Args {
    /// Path to a YAML config file (see README for the format).
    #[arg(long)]
    config: Option<PathBuf>,

    /// gRPC OTLP listen address (overrides the config file value).
    #[arg(long)]
    grpc_listen: Option<SocketAddr>,

    /// HTTP OTLP listen address (overrides the config file value).
    #[arg(long)]
    http_listen: Option<SocketAddr>,

    /// Prometheus /metrics and /healthz listen address (overrides the config file value).
    #[arg(long)]
    prom_listen: Option<SocketAddr>,

    /// Staleness TTL in seconds (default: 300 = 5 min).
    #[arg(long)]
    stale_after: Option<u64>,

    /// Maximum number of active time series.
    #[arg(long)]
    max_series: Option<usize>,

    /// Repeatable label-aggregation rule: prefix=<prefix>,drop=<label[;label]>,op=<sum|avg|min|max>.
    /// Appended after config-file rules.
    #[arg(long = "aggregate-rule", value_parser = parse_aggregate_rule)]
    aggregate_rules: Vec<AggregateRule>,
}

#[optimize(size)]
fn parse_aggregate_rule(s: &str) -> Result<AggregateRule, String> {
    s.parse()
}

#[optimize(size)]
#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();

    let args = Args::parse();

    // Precedence: CLI flag > config file > built-in default.
    let file_config = match &args.config {
        Some(path) => {
            tracing::info!("Loading config file {}", path.display());
            config::Config::from_file(path)?
        }
        None => config::Config::default(),
    };
    let resolved = file_config.resolve(&config::CliOverrides {
        grpc_listen: args.grpc_listen,
        http_listen: args.http_listen,
        prom_listen: args.prom_listen,
        stale_after: args.stale_after,
        max_series: args.max_series,
        flush_interval: None,
        aggregate_rules: args.aggregate_rules,
    })?;

    let store = Arc::new(store::MetricStore::new(store::StoreConfig {
        max_series: resolved.max_series,
        stale_after_secs: resolved.stale_after,
    }));

    let rules = Arc::new(resolved.aggregate_rules);

    // --- Ingest batcher (buffers OTLP requests when flush_interval > 0) ---
    let batcher = Arc::new(IngestBatcher::new(
        Arc::clone(&store),
        Arc::clone(&rules),
        resolved.flush_interval,
    ));

    // --- Background staleness reaper ---
    let _reaper = store.start_reaper();

    // --- Background ingest flusher (only when buffering is enabled) ---
    let _flusher = batcher.start_flusher();

    // --- gRPC OTLP server ---
    let grpc_svc = grpc::GrpcMetricsService::new(Arc::clone(&batcher));
    let grpc_addr = resolved.grpc_listen;
    let grpc_server = Server::builder()
        .add_service(
            proto::opentelemetry::proto::collector::metrics::v1::metrics_service_server::MetricsServiceServer::new(grpc_svc),
        )
        .serve(grpc_addr);
    tracing::info!("OTLP gRPC server listening on {}", grpc_addr);

    // --- HTTP OTLP server ---
    let http_batcher = Arc::clone(&batcher);
    let otlp_router = Router::new().route(
        "/v1/metrics",
        axum::routing::post(
            move |headers: axum::http::HeaderMap, body: axum::body::Bytes| {
                let batcher = Arc::clone(&http_batcher);
                http_otlp::otlp_metrics_handler(batcher, headers, body)
            },
        ),
    );
    let http_addr = resolved.http_listen;
    let http_server = axum::serve(
        tokio::net::TcpListener::bind(http_addr).await?,
        otlp_router.into_make_service(),
    );
    tracing::info!("OTLP HTTP server listening on {}", http_addr);

    // --- Prometheus /metrics + /healthz server ---
    let prom_router = prom_http::prom_router(Arc::clone(&store));
    let prom_addr = resolved.prom_listen;
    let prom_server = axum::serve(
        tokio::net::TcpListener::bind(prom_addr).await?,
        prom_router.into_make_service(),
    );
    tracing::info!("Prometheus /metrics server listening on {}", prom_addr);

    // --- Graceful shutdown ---
    tokio::select! {
        res = grpc_server => {
            tracing::error!("gRPC server exited: {:?}", res);
        }
        res = http_server => {
            tracing::error!("HTTP OTLP server exited: {:?}", res);
        }
        res = prom_server => {
            tracing::error!("Prometheus server exited: {:?}", res);
        }
        _ = shutdown_signal() => {
            tracing::info!("Shutdown signal received, draining...");
        }
    }

    // Drain any buffered OTLP requests so no data is lost on shutdown.
    batcher.flush().await;

    Ok(())
}

/// Wait for SIGINT or SIGTERM, then return.
#[optimize(size)]
async fn shutdown_signal() {
    tokio::signal::ctrl_c()
        .await
        .expect("failed to install Ctrl+C handler");
    tracing::info!("SIGINT received");
}
