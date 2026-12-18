//! rotel-collector library — re-exports for integration tests and potential
//! library consumers.

pub mod batcher;
pub mod config;
pub mod grpc;
pub mod http_otlp;
pub mod ingest;
pub mod normalize;
pub mod prom_http;
pub mod proto;
pub mod store;

// Re-export proto module for integration tests
pub use proto::opentelemetry;
