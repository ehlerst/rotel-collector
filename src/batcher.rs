//! OTLP ingest batching.
//!
//! Buffers `ExportMetricsServiceRequest`s and periodically flushes them into
//! the [`MetricStore`]. When the flush interval is 0, requests are ingested
//! immediately with no buffering (legacy behaviour).

use crate::ingest::{self, AggregateRule};
use crate::proto::opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceRequest;
use crate::store::MetricStore;
use std::sync::Arc;
use tokio::sync::Mutex;

/// Default maximum number of requests held in the buffer before the oldest
/// request is dropped (with a warning).
pub const DEFAULT_MAX_QUEUED_REQUESTS: usize = 1_000;

/// Batches OTLP ingest requests before pushing them into the metric store.
///
/// Wrap in an `Arc` to share between the gRPC and HTTP receivers and the
/// background flusher task.
pub struct IngestBatcher {
    store: Arc<MetricStore>,
    rules: Arc<Vec<AggregateRule>>,
    flush_interval: u64,
    max_queued: usize,
    buffer: Mutex<Vec<ExportMetricsServiceRequest>>,
}

impl IngestBatcher {
    /// Create a new batcher.
    ///
    /// `flush_interval` of 0 means immediate ingest (no buffering); any value
    /// greater than 0 enables buffering with a flush every
    /// `flush_interval` seconds (see [`start_flusher`](Self::start_flusher)).
    pub fn new(
        store: Arc<MetricStore>,
        rules: Arc<Vec<AggregateRule>>,
        flush_interval: u64,
    ) -> Self {
        Self {
            store,
            rules,
            flush_interval,
            max_queued: DEFAULT_MAX_QUEUED_REQUESTS,
            buffer: Mutex::new(Vec::new()),
        }
    }

    /// Override the maximum number of buffered requests (primarily for tests).
    pub fn with_max_queued(mut self, max_queued: usize) -> Self {
        self.max_queued = max_queued.max(1);
        self
    }

    /// Returns true when requests are buffered before ingestion
    /// (`flush_interval > 0`).
    pub fn buffering_enabled(&self) -> bool {
        self.flush_interval > 0
    }

    /// Number of requests currently waiting in the buffer.
    pub async fn queued(&self) -> usize {
        self.buffer.lock().await.len()
    }

    /// Submit a request for ingestion.
    ///
    /// With `flush_interval == 0` the request is ingested immediately.
    /// Otherwise it is buffered until the next
    /// [`flush`](Self::flush); when the buffer is full the oldest request
    /// is dropped with a warning.
    pub async fn submit(&self, req: ExportMetricsServiceRequest) {
        if self.flush_interval == 0 {
            ingest::ingest_metrics(&self.store, &req, &self.rules);
            return;
        }
        let mut buf = self.buffer.lock().await;
        if buf.len() >= self.max_queued {
            let dropped = buf.remove(0);
            tracing::warn!(
                dropped_metrics = metric_count(&dropped),
                buffer_capacity = self.max_queued,
                "ingest batcher buffer full, dropped oldest buffered request"
            );
        }
        buf.push(req);
    }

    /// Drain the buffer and ingest every buffered request into the store.
    ///
    /// The buffer is drained with `std::mem::take` under the lock and the
    /// lock is released immediately, so ingestion never blocks concurrent
    /// submits.
    pub async fn flush(&self) {
        let drained = {
            let mut buf = self.buffer.lock().await;
            std::mem::take(&mut *buf)
        };
        if drained.is_empty() {
            return;
        }
        tracing::debug!("flushing {} buffered OTLP request(s)", drained.len());
        for req in &drained {
            ingest::ingest_metrics(&self.store, req, &self.rules);
        }
    }

    /// Spawn a background task that calls [`flush`](Self::flush) every
    /// `flush_interval` seconds.
    ///
    /// Returns `None` when buffering is disabled (`flush_interval == 0`).
    pub fn start_flusher(self: &Arc<Self>) -> Option<tokio::task::JoinHandle<()>> {
        if self.flush_interval == 0 {
            return None;
        }
        let batcher = Arc::clone(self);
        let flush_interval = self.flush_interval;
        Some(tokio::spawn(async move {
            let mut interval =
                tokio::time::interval(std::time::Duration::from_secs(flush_interval));
            loop {
                interval.tick().await;
                batcher.flush().await;
            }
        }))
    }
}

/// Count the total number of metrics in a request (for log messages).
fn metric_count(req: &ExportMetricsServiceRequest) -> usize {
    req.resource_metrics
        .iter()
        .flat_map(|rm| rm.scope_metrics.iter())
        .map(|sm| sm.metrics.len())
        .sum()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::opentelemetry::proto::metrics::v1::{
        Gauge, Metric, NumberDataPoint, ResourceMetrics, ScopeMetrics, metric, number_data_point,
    };
    use crate::store::StoreConfig;

    fn test_store() -> Arc<MetricStore> {
        Arc::new(MetricStore::new(StoreConfig {
            max_series: 1000,
            stale_after_secs: 3600,
        }))
    }

    fn gauge_request(name: &str, value: f64) -> ExportMetricsServiceRequest {
        ExportMetricsServiceRequest {
            resource_metrics: vec![ResourceMetrics {
                resource: None,
                scope_metrics: vec![ScopeMetrics {
                    scope: None,
                    metrics: vec![Metric {
                        name: name.to_string(),
                        unit: String::new(),
                        description: String::new(),
                        data: Some(metric::Data::Gauge(Gauge {
                            data_points: vec![NumberDataPoint {
                                attributes: vec![],
                                start_time_unix_nano: 0,
                                time_unix_nano: 1_000_000_000,
                                value: Some(number_data_point::Value::AsDouble(value)),
                                exemplars: vec![],
                                flags: 0,
                            }],
                        })),
                        ..Default::default()
                    }],
                    schema_url: String::new(),
                }],
                schema_url: String::new(),
            }],
        }
    }

    #[tokio::test]
    async fn zero_interval_ingests_immediately() {
        let store = test_store();
        let batcher = IngestBatcher::new(store.clone(), Arc::new(Vec::new()), 0);

        assert!(!batcher.buffering_enabled());
        batcher.submit(gauge_request("immediate.metric", 1.0)).await;

        let out = store.render_metrics();
        assert!(out.contains("immediate_metric"), "got:\n{out}");
        assert_eq!(batcher.queued().await, 0);
    }

    #[tokio::test]
    async fn positive_interval_buffers_until_flush() {
        let store = test_store();
        let batcher = IngestBatcher::new(store.clone(), Arc::new(Vec::new()), 30);

        assert!(batcher.buffering_enabled());
        batcher.submit(gauge_request("buffered.metric", 2.0)).await;

        // Still buffered — not in the store yet.
        assert_eq!(batcher.queued().await, 1);
        assert!(!store.render_metrics().contains("buffered_metric"));

        batcher.flush().await;

        assert_eq!(batcher.queued().await, 0);
        let out = store.render_metrics();
        assert!(out.contains("buffered_metric"), "got:\n{out}");
        assert!(out.contains("} 2"), "got:\n{out}");
    }

    #[tokio::test]
    async fn flush_empty_buffer_is_noop() {
        let store = test_store();
        let batcher = IngestBatcher::new(store.clone(), Arc::new(Vec::new()), 30);

        batcher.flush().await;
        assert_eq!(store.render_metrics().len(), 0);
    }

    #[tokio::test]
    async fn drops_oldest_when_buffer_full() {
        let store = test_store();
        let batcher =
            IngestBatcher::new(store.clone(), Arc::new(Vec::new()), 30).with_max_queued(2);

        batcher.submit(gauge_request("m.first", 1.0)).await;
        batcher.submit(gauge_request("m.second", 2.0)).await;
        // Buffer full — submitting a third request drops the oldest ("m.first").
        batcher.submit(gauge_request("m.third", 3.0)).await;

        assert_eq!(batcher.queued().await, 2);
        batcher.flush().await;

        let out = store.render_metrics();
        assert!(
            !out.contains("m_first"),
            "oldest request should be dropped:\n{out}"
        );
        assert!(out.contains("m_second"), "got:\n{out}");
        assert!(out.contains("m_third"), "got:\n{out}");
    }

    #[tokio::test]
    async fn start_flusher_none_when_disabled() {
        let store = test_store();
        let batcher = Arc::new(IngestBatcher::new(store, Arc::new(Vec::new()), 0));
        assert!(batcher.start_flusher().is_none());
    }

    #[tokio::test]
    async fn start_flusher_periodically_drains_buffer() {
        let store = test_store();
        let batcher = Arc::new(IngestBatcher::new(store.clone(), Arc::new(Vec::new()), 1));

        let _handle = batcher.start_flusher().expect("flusher handle");

        batcher.submit(gauge_request("ticked.metric", 7.0)).await;

        // Wait for the periodic flush (1s interval + margin).
        tokio::time::sleep(std::time::Duration::from_millis(1500)).await;

        assert_eq!(batcher.queued().await, 0);
        let out = store.render_metrics();
        assert!(out.contains("ticked_metric"), "got:\n{out}");
    }
}
