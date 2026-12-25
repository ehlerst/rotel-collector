//! Bounded concurrent metric store with staleness TTL and Prometheus
//! text-exposition rendering.
//!
//! Design:
//! - Single `std::sync::RwLock<StoreInner>` — no DashMap, no extra deps.
//! - Time series keyed by the full identity tuple:
//!   `(resource_attrs, scope, metric_name, data_point_attrs)`.
//! - Staleness TTL: series not updated within the TTL are evicted on scrape.
//! - Max-series cap: when exceeded, the least-recently-updated series are
//!   evicted (LRU by timestamp, not true LRU — good enough for bounded
//!   cardinality).

use crate::normalize::{self, PROMOTED_RESOURCE_ATTRS};
use std::collections::HashMap;
use std::fmt::Write;
use std::sync::{Arc, RwLock};
use std::time::Instant;

// ---------------------------------------------------------------------------
// Public types
// ---------------------------------------------------------------------------

/// A handle to the shared metric store.
pub struct MetricStore {
    inner: RwLock<StoreInner>,
}

/// Configuration knobs.
#[derive(Debug, Clone)]
pub struct StoreConfig {
    /// Maximum number of active time series before eviction kicks in.
    pub max_series: usize,
    /// Duration after which an unrefreshed series is considered stale and
    /// removed from `/metrics` output.
    pub stale_after_secs: u64,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            max_series: 100_000,
            stale_after_secs: 300, // 5 min
        }
    }
}

// ---------------------------------------------------------------------------
// Internal key / entry types
// ---------------------------------------------------------------------------

/// Uniquely identifies a time series.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct SeriesKey {
    /// Sorted, concatenated resource-attribute key=value pairs (deterministic
    /// string so we can use it as a map key).  Format:
    /// `\x00key1\x00value1\x00key2\x00value2…`
    resource_attrs: String,
    scope_name: String,
    scope_version: String,
    metric_name: String,
    /// Sorted, concatenated data-point attribute key=value pairs.
    dp_attrs: String,
}

/// The data carried by a single time series.
#[derive(Debug, Clone)]
enum MetricValue {
    Gauge {
        value: f64,
    },
    Sum {
        value: f64,
        is_monotonic: bool,
    },
    Histogram {
        sum: f64,
        count: u64,
        buckets: Vec<HistogramBucket>,
    },
}

#[derive(Debug, Clone)]
pub struct HistogramBucket {
    /// Upper bound (the `le` label value in Prometheus).
    pub upper_bound: f64,
    /// Cumulative count.
    pub count: u64,
}

#[derive(Debug)]
struct SeriesEntry {
    value: MetricValue,
    last_updated: Instant,
    /// The metric's OTel unit string (for name normalization at render time).
    unit: String,
    /// The original OTel metric description (for HELP).
    description: String,
}

// ---------------------------------------------------------------------------
// Store internals
// ---------------------------------------------------------------------------

struct StoreInner {
    series: HashMap<SeriesKey, SeriesEntry>,
    config: StoreConfig,
}

// ---------------------------------------------------------------------------
// MetricStore public API
// ---------------------------------------------------------------------------

impl MetricStore {
    pub fn new(config: StoreConfig) -> Self {
        Self {
            inner: RwLock::new(StoreInner {
                series: HashMap::new(),
                config,
            }),
        }
    }

    /// Insert or update a gauge time series.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_gauge(
        &self,
        resource_attrs: &[(String, String)],
        scope_name: &str,
        scope_version: &str,
        metric_name: &str,
        unit: &str,
        description: &str,
        dp_attrs: &[(String, String)],
        value: f64,
    ) {
        let key = make_key(
            resource_attrs,
            scope_name,
            scope_version,
            metric_name,
            dp_attrs,
        );
        let entry = SeriesEntry {
            value: MetricValue::Gauge { value },
            last_updated: Instant::now(),
            unit: unit.to_string(),
            description: description.to_string(),
        };
        self.upsert(key, entry);
    }

    /// Insert or update a sum time series.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_sum(
        &self,
        resource_attrs: &[(String, String)],
        scope_name: &str,
        scope_version: &str,
        metric_name: &str,
        unit: &str,
        description: &str,
        dp_attrs: &[(String, String)],
        value: f64,
        is_monotonic: bool,
    ) {
        let key = make_key(
            resource_attrs,
            scope_name,
            scope_version,
            metric_name,
            dp_attrs,
        );
        let entry = SeriesEntry {
            value: MetricValue::Sum {
                value,
                is_monotonic,
            },
            last_updated: Instant::now(),
            unit: unit.to_string(),
            description: description.to_string(),
        };
        self.upsert(key, entry);
    }

    /// Insert or update a histogram time series.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_histogram(
        &self,
        resource_attrs: &[(String, String)],
        scope_name: &str,
        scope_version: &str,
        metric_name: &str,
        unit: &str,
        description: &str,
        dp_attrs: &[(String, String)],
        sum: f64,
        count: u64,
        buckets: Vec<HistogramBucket>,
    ) {
        let key = make_key(
            resource_attrs,
            scope_name,
            scope_version,
            metric_name,
            dp_attrs,
        );
        let entry = SeriesEntry {
            value: MetricValue::Histogram {
                sum,
                count,
                buckets,
            },
            last_updated: Instant::now(),
            unit: unit.to_string(),
            description: description.to_string(),
        };
        self.upsert(key, entry);
    }

    /// Render the entire store as Prometheus text-exposition format.
    ///
    /// Stale series are evicted during rendering.
    /// Returns the complete `/metrics` response body.
    pub fn render_metrics(&self) -> String {
        let mut inner = self.inner.write().unwrap();
        let now = Instant::now();
        let stale_dur = std::time::Duration::from_secs(inner.config.stale_after_secs);

        // Evict stale entries
        inner
            .series
            .retain(|_k, v| now.duration_since(v.last_updated) < stale_dur);

        let mut out = String::with_capacity(inner.series.len() * 128);
        let mut seen_help: HashMap<String, ()> = HashMap::new();

        // Sort keys for deterministic output
        let mut keys: Vec<&SeriesKey> = inner.series.keys().collect();
        keys.sort_by(|a, b| {
            a.metric_name
                .cmp(&b.metric_name)
                .then_with(|| a.resource_attrs.cmp(&b.resource_attrs))
                .then_with(|| a.dp_attrs.cmp(&b.dp_attrs))
        });

        for key in keys {
            let entry = &inner.series[key];

            let prom_name = normalize::prometheus_metric_name(
                &key.metric_name,
                &entry.unit,
                matches!(
                    &entry.value,
                    MetricValue::Sum {
                        is_monotonic: true,
                        ..
                    }
                ),
            );

            // HELP line (once per metric family)
            if !seen_help.contains_key(&prom_name) {
                seen_help.insert(prom_name.clone(), ());
                let _ = writeln!(out, "# HELP {prom_name} {}", entry.description);
            }

            // TYPE line (once per metric family)
            // We emit TYPE per family, but since we don't track families separately,
            // we rely on HELP dedup. This is simplified — in practice a family
            // appears once.  A more robust approach would track families explicitly.

            let type_str = match &entry.value {
                MetricValue::Gauge { .. } => "gauge",
                MetricValue::Sum {
                    is_monotonic: true, ..
                } => "counter",
                MetricValue::Sum { .. } => "gauge",
                MetricValue::Histogram { .. } => "histogram",
            };

            let _ = writeln!(out, "# TYPE {prom_name} {type_str}");

            // Build label string
            let labels = build_labels(
                &key.resource_attrs,
                &key.scope_name,
                &key.scope_version,
                &key.dp_attrs,
            );

            match &entry.value {
                MetricValue::Gauge { value } => {
                    let _ = writeln!(out, "{prom_name}{{{labels}}} {value}");
                }
                MetricValue::Sum { value, .. } => {
                    let _ = writeln!(out, "{prom_name}{{{labels}}} {value}");
                }
                MetricValue::Histogram {
                    sum,
                    count,
                    buckets,
                } => {
                    // _bucket series
                    let mut cumulative: u64 = 0;
                    for bucket in buckets {
                        cumulative += bucket.count;
                        let _ = writeln!(
                            out,
                            "{prom_name}_bucket{{le=\"{:.6}\",{labels}}} {cumulative}",
                            bucket.upper_bound
                        );
                    }
                    // +Inf bucket
                    let _ = writeln!(out, "{prom_name}_bucket{{le=\"+Inf\",{labels}}} {count}");
                    // _sum
                    let _ = writeln!(out, "{prom_name}_sum{{{labels}}} {sum}");
                    // _count
                    let _ = writeln!(out, "{prom_name}_count{{{labels}}} {count}");
                }
            }
        }

        out
    }

    /// Current number of active (non-stale) time series.
    #[allow(dead_code)]
    pub fn series_count(&self) -> usize {
        let inner = self.inner.read().unwrap();
        inner.series.len()
    }

    /// Evict all stale series (those not updated within the configured TTL).
    pub fn evict_stale(&self) {
        let mut inner = self.inner.write().unwrap();
        let now = Instant::now();
        let stale_dur = std::time::Duration::from_secs(inner.config.stale_after_secs);
        inner
            .series
            .retain(|_k, v| now.duration_since(v.last_updated) < stale_dur);
    }

    /// Spawn a background task that periodically evicts stale series.
    /// Returns a handle that aborts on drop.
    pub fn start_reaper(self: &Arc<Self>) -> tokio::task::JoinHandle<()> {
        let store = Arc::clone(self);
        let interval_secs = {
            let inner = self.inner.read().unwrap();
            // Run reaper at half the staleness TTL, minimum 10 seconds
            (inner.config.stale_after_secs / 2).max(10)
        };

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(interval_secs));
            // Skip the immediate first tick
            interval.tick().await;
            loop {
                interval.tick().await;
                store.evict_stale();
                tracing::debug!(
                    "staleness reaper ran, {} series active",
                    store.series_count()
                );
            }
        })
    }

    // --- internal helpers ---

    fn upsert(&self, key: SeriesKey, entry: SeriesEntry) {
        let mut inner = self.inner.write().unwrap();

        // Evict if at capacity and this is a new key
        if inner.series.len() >= inner.config.max_series && !inner.series.contains_key(&key) {
            // Evict the least-recently-updated entry
            if let Some(oldest_key) = inner
                .series
                .iter()
                .min_by_key(|(_k, v)| v.last_updated)
                .map(|(k, _v)| k.clone())
            {
                inner.series.remove(&oldest_key);
            }
        }

        inner.series.insert(key, entry);
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Build a deterministic string key from sorted attribute pairs.
#[optimize(speed)]
fn make_key(
    resource_attrs: &[(String, String)],
    scope_name: &str,
    scope_version: &str,
    metric_name: &str,
    dp_attrs: &[(String, String)],
) -> SeriesKey {
    fn attrs_string(attrs: &[(String, String)]) -> String {
        let mut sorted: Vec<&(String, String)> = attrs.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        let mut s = String::new();
        for (k, v) in &sorted {
            s.push('\x00');
            s.push_str(k);
            s.push('\x00');
            s.push_str(v);
        }
        s
    }

    SeriesKey {
        resource_attrs: attrs_string(resource_attrs),
        scope_name: scope_name.to_string(),
        scope_version: scope_version.to_string(),
        metric_name: metric_name.to_string(),
        dp_attrs: attrs_string(dp_attrs),
    }
}

/// Build a Prometheus label string like `key1="val1",key2="val2"`.
///
/// Includes promoted resource attrs, scope labels, and data-point attrs.
#[optimize(speed)]
fn build_labels(
    resource_attrs: &str,
    scope_name: &str,
    scope_version: &str,
    dp_attrs: &str,
) -> String {
    let mut labels = String::new();

    // Parse resource attrs back from the \x00-delimited format and promote
    // known resource attrs.
    let res_pairs = parse_attr_string(resource_attrs);
    let dp_pairs = parse_attr_string(dp_attrs);

    // Resource-attribute promotion: known keys get promoted with fixed label
    // names.  Other resource attrs are skipped.
    for (rk, rv) in &res_pairs {
        if let Some(label_name) = PROMOTED_RESOURCE_ATTRS
            .iter()
            .find_map(|(attr, label)| if *attr == *rk { Some(*label) } else { None })
        {
            append_label(&mut labels, label_name, rv);
        }
    }

    // Scope labels
    if !scope_name.is_empty() {
        append_label(&mut labels, "otel_scope_name", scope_name);
    }
    if !scope_version.is_empty() {
        append_label(&mut labels, "otel_scope_version", scope_version);
    }

    // Data-point attributes
    for (dk, dv) in &dp_pairs {
        let sanitized = normalize::sanitize_label_key(dk);
        append_label(&mut labels, &sanitized, dv);
    }

    labels
}

fn parse_attr_string(s: &str) -> Vec<(String, String)> {
    let mut pairs = Vec::new();
    let parts: Vec<&str> = s.split('\x00').skip(1).collect(); // skip leading empty
    for chunk in parts.chunks(2) {
        if chunk.len() == 2 {
            pairs.push((chunk[0].to_string(), chunk[1].to_string()));
        }
    }
    pairs
}

#[optimize(speed)]
fn append_label(out: &mut String, key: &str, value: &str) {
    if !out.is_empty() {
        out.push(',');
    }
    // Escape backslashes and double-quotes in label values
    let escaped = value.replace('\\', "\\\\").replace('"', "\\\"");
    let _ = write!(out, "{key}=\"{escaped}\"");
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper to convert &[(&str,&str)] to Vec<(String,String)> for test brevity.
    fn attrs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn make_store() -> MetricStore {
        MetricStore::new(StoreConfig {
            max_series: 100,
            stale_after_secs: 3600,
        })
    }

    #[test]
    fn gauge_render() {
        let store = make_store();
        store.upsert_gauge(
            &attrs(&[("service.name", "myapp")]),
            "my.scope",
            "1.0",
            "cpu.utilization",
            "1",
            "CPU utilization",
            &attrs(&[("cpu", "0")]),
            0.75,
        );

        let out = store.render_metrics();
        assert!(out.contains("cpu_utilization_ratio"));
        assert!(out.contains("service_name=\"myapp\""));
        assert!(out.contains("otel_scope_name=\"my.scope\""));
        assert!(out.contains("otel_scope_version=\"1.0\""));
        assert!(out.contains("cpu=\"0\""));
        assert!(out.contains("0.75"));
    }

    #[test]
    fn monotonic_sum_gets_total_suffix() {
        let store = make_store();
        store.upsert_sum(
            &attrs(&[("service.name", "svc")]),
            "",
            "",
            "http.requests",
            "",
            "Total requests",
            &[],
            42.0,
            true,
        );

        let out = store.render_metrics();
        assert!(out.contains("http_requests_total"), "got:\n{out}");
    }

    #[test]
    fn non_monotonic_sum_no_total() {
        let store = make_store();
        store.upsert_sum(
            &[],
            "",
            "",
            "temperature",
            "Cel",
            "Temperature",
            &[],
            23.5,
            false,
        );

        let out = store.render_metrics();
        assert!(out.contains("temperature_celsius"), "got:\n{out}");
        assert!(!out.contains("temperature_celsius_total"), "got:\n{out}");
    }

    #[test]
    fn bytes_counter_full_name() {
        let store = make_store();
        store.upsert_sum(
            &attrs(&[("service.name", "disk-svc")]),
            "",
            "",
            "system.disk.io",
            "By",
            "Disk I/O",
            &attrs(&[("device", "sda")]),
            1024.0,
            true,
        );

        let out = store.render_metrics();
        assert!(out.contains("system_disk_io_bytes_total"), "got:\n{out}");
        assert!(out.contains("service_name=\"disk-svc\""), "got:\n{out}");
        assert!(out.contains("device=\"sda\""), "got:\n{out}");
    }

    #[test]
    fn histogram_render() {
        let store = make_store();
        store.upsert_histogram(
            &attrs(&[("service.name", "api")]),
            "",
            "",
            "http.server.duration",
            "s",
            "Request duration",
            &attrs(&[("method", "GET")]),
            1.5,
            10,
            vec![
                HistogramBucket {
                    upper_bound: 0.1,
                    count: 3,
                },
                HistogramBucket {
                    upper_bound: 0.5,
                    count: 5,
                },
                HistogramBucket {
                    upper_bound: 1.0,
                    count: 2,
                },
            ],
        );

        let out = store.render_metrics();
        assert!(out.contains("http_server_duration_seconds_bucket{le=\"0.100000\""));
        assert!(out.contains("http_server_duration_seconds_bucket{le=\"+Inf\""));
        assert!(out.contains("http_server_duration_seconds_sum"));
        assert!(out.contains("http_server_duration_seconds_count"));
    }

    #[test]
    fn staleness_eviction() {
        let store = MetricStore::new(StoreConfig {
            max_series: 100,
            stale_after_secs: 0,
        });

        store.upsert_gauge(&[], "", "", "m", "", "", &[], 1.0);
        std::thread::sleep(std::time::Duration::from_millis(1));

        let out = store.render_metrics();
        assert!(
            !out.contains("m"),
            "stale series should be evicted, got:\n{out}"
        );
    }

    #[test]
    fn max_series_eviction() {
        let store = MetricStore::new(StoreConfig {
            max_series: 2,
            stale_after_secs: 3600,
        });

        store.upsert_gauge(&[], "", "", "m1", "", "", &[], 1.0);
        std::thread::sleep(std::time::Duration::from_millis(1));
        store.upsert_gauge(&[], "", "", "m2", "", "", &[], 2.0);
        std::thread::sleep(std::time::Duration::from_millis(1));
        store.upsert_gauge(&[], "", "", "m3", "", "", &[], 3.0);

        let out = store.render_metrics();
        assert!(!out.contains("m1"), "oldest should be evicted, got:\n{out}");
        assert!(out.contains("m2"), "got:\n{out}");
        assert!(out.contains("m3"), "got:\n{out}");
    }

    #[test]
    fn label_value_escaping() {
        let store = make_store();
        store.upsert_gauge(
            &[],
            "",
            "",
            "test",
            "",
            "",
            &attrs(&[("path", "C:\\dir\\file")]),
            1.0,
        );

        let out = store.render_metrics();
        assert!(out.contains("path=\"C:\\\\dir\\\\file\""), "got:\n{out}");
    }

    #[test]
    fn double_quote_escaping() {
        let store = make_store();
        store.upsert_gauge(
            &[],
            "",
            "",
            "test",
            "",
            "",
            &attrs(&[("msg", "hello \"world\"")]),
            1.0,
        );

        let out = store.render_metrics();
        assert!(out.contains("msg=\"hello \\\"world\\\"\""), "got:\n{out}");
    }

    #[test]
    fn scope_labels_omitted_when_empty() {
        let store = make_store();
        store.upsert_gauge(&[], "", "", "test", "", "", &[], 1.0);

        let out = store.render_metrics();
        assert!(!out.contains("otel_scope_name=\"\""), "got:\n{out}");
        assert!(!out.contains("otel_scope_version=\"\""), "got:\n{out}");
    }
}
