//! Shared OTLP metrics ingestion — deserializes an ExportMetricsServiceRequest
//! and upserts into the MetricStore.  Used by both the gRPC and HTTP receivers.

use crate::proto::opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceRequest;
use crate::store::{HistogramBucket, MetricStore};
use std::collections::HashMap;

// ---------------------------------------------------------------------------
// Aggregate rule types
// ---------------------------------------------------------------------------

/// Aggregation operation for label-dropped data points.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AggregateOp {
    Sum,
    Avg,
    Min,
    Max,
}

/// A rule that matches metrics by name prefix and aggregates data points
/// after stripping the given labels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AggregateRule {
    pub prefix: String,
    pub drop_labels: Vec<String>,
    pub op: AggregateOp,
}

impl std::str::FromStr for AggregateRule {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let mut prefix: Option<String> = None;
        let mut drop_labels: Vec<String> = Vec::new();
        let mut op: Option<AggregateOp> = None;

        for part in s.split(',') {
            let (key, value) = part.split_once('=').ok_or_else(|| {
                format!("invalid aggregate-rule part (expected key=value): {part}")
            })?;
            match key {
                "prefix" => {
                    if value.is_empty() {
                        return Err("aggregate-rule 'prefix' must not be empty".to_string());
                    }
                    prefix = Some(value.to_string());
                }
                "drop" => {
                    for label in value.split(';') {
                        let label = label.trim();
                        if !label.is_empty() {
                            drop_labels.push(label.to_string());
                        }
                    }
                }
                "op" => {
                    op = Some(match value {
                        "sum" => AggregateOp::Sum,
                        "avg" => AggregateOp::Avg,
                        "min" => AggregateOp::Min,
                        "max" => AggregateOp::Max,
                        other => return Err(format!("unknown aggregate op: {other}")),
                    });
                }
                other => return Err(format!("unknown aggregate-rule key: {other}")),
            }
        }

        let prefix = prefix.ok_or_else(|| "aggregate-rule missing 'prefix'".to_string())?;
        let op = op.ok_or_else(|| "aggregate-rule missing 'op'".to_string())?;

        Ok(AggregateRule {
            prefix,
            drop_labels,
            op,
        })
    }
}

/// Ingest an OTLP ExportMetricsServiceRequest into the store.
#[optimize(speed)]
pub fn ingest_metrics(
    store: &MetricStore,
    req: &ExportMetricsServiceRequest,
    rules: &[AggregateRule],
) {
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
                ingest_metric(
                    store,
                    metric,
                    &resource_attrs,
                    scope_name,
                    scope_version,
                    rules,
                );
            }
        }
    }
}

#[optimize(speed)]
fn ingest_metric(
    store: &MetricStore,
    metric: &crate::proto::opentelemetry::proto::metrics::v1::Metric,
    resource_attrs: &[(String, String)],
    scope_name: &str,
    scope_version: &str,
    rules: &[AggregateRule],
) {
    let metric_name = &metric.name;
    let unit = &metric.unit;
    let description = &metric.description;

    // Find the first matching aggregate rule for this metric name.
    let matching_rule = rules.iter().find(|r| metric_name.starts_with(&r.prefix));

    match &metric.data {
        Some(data) => match data {
            crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Gauge(gauge) => {
                if let Some(rule) = matching_rule {
                    let groups = aggregate_number_points(&gauge.data_points, rule);
                    for (dp_attrs, value) in groups {
                        store.upsert_gauge(
                            resource_attrs,
                            scope_name,
                            scope_version,
                            metric_name,
                            unit,
                            description,
                            &dp_attrs,
                            value,
                        );
                    }
                } else {
                    for dp in &gauge.data_points {
                        let dp_attrs = kv_attrs_to_pairs(&dp.attributes);
                        let value = data_point_value(dp);
                        store.upsert_gauge(
                            resource_attrs,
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
            }
            crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Sum(sum) => {
                if let Some(rule) = matching_rule {
                    let groups = aggregate_number_points(&sum.data_points, rule);
                    for (dp_attrs, value) in groups {
                        store.upsert_sum(
                            resource_attrs,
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
                } else {
                    for dp in &sum.data_points {
                        let dp_attrs = kv_attrs_to_pairs(&dp.attributes);
                        let value = data_point_value(dp);
                        store.upsert_sum(
                            resource_attrs,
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
            }
            crate::proto::opentelemetry::proto::metrics::v1::metric::Data::Histogram(histogram) => {
                // Histograms are not aggregated — pass through unchanged.
                for dp in &histogram.data_points {
                    let dp_attrs = kv_attrs_to_pairs(&dp.attributes);
                    let buckets: Vec<HistogramBucket> = dp
                        .explicit_bounds
                        .iter()
                        .zip(dp.bucket_counts.iter())
                        .map(|(bound, count)| HistogramBucket {
                            upper_bound: *bound,
                            count: *count,
                        })
                        .collect();
                    store.upsert_histogram(
                        resource_attrs,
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
                tracing::debug!("skipping unsupported metric data type for {}", metric_name);
            }
        },
        None => {
            tracing::debug!("metric {} has no data", metric_name);
        }
    }
}

#[optimize(speed)]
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

/// Group data points by their remaining attributes (after stripping drop_labels)
/// and aggregate values according to the rule's operation.
#[optimize(speed)]
fn aggregate_number_points(
    data_points: &[crate::proto::opentelemetry::proto::metrics::v1::NumberDataPoint],
    rule: &AggregateRule,
) -> Vec<(Vec<(String, String)>, f64)> {
    // Build a stable grouping key from the remaining attribute pairs.
    // We use a sorted, concatenated string so it can serve as a HashMap key.
    fn group_key(attrs: &[(String, String)]) -> String {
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

    fn init_acc(op: AggregateOp) -> f64 {
        match op {
            AggregateOp::Sum | AggregateOp::Avg => 0.0,
            AggregateOp::Min => f64::INFINITY,
            AggregateOp::Max => f64::NEG_INFINITY,
        }
    }

    fn update_acc(op: AggregateOp, acc: f64, val: f64) -> f64 {
        match op {
            AggregateOp::Sum | AggregateOp::Avg => acc + val,
            AggregateOp::Min => acc.min(val),
            AggregateOp::Max => acc.max(val),
        }
    }

    fn finalize(op: AggregateOp, acc: f64, count: usize) -> f64 {
        match op {
            AggregateOp::Sum | AggregateOp::Min | AggregateOp::Max => acc,
            AggregateOp::Avg => acc / count as f64,
        }
    }

    // (remaining attrs, online accumulator, count)
    type GroupAccum = (Vec<(String, String)>, f64, usize);
    let mut groups: HashMap<String, GroupAccum> = HashMap::new();

    for dp in data_points {
        // Filter drop_labels BEFORE calling value_as_string / cloning keys.
        let remaining: Vec<(String, String)> = dp
            .attributes
            .iter()
            .filter(|kv| !rule.drop_labels.contains(&kv.key))
            .map(|kv| (kv.key.clone(), value_as_string(&kv.value)))
            .collect();
        let key = group_key(&remaining);
        let value = data_point_value(dp);

        let entry = groups
            .entry(key)
            .or_insert_with(|| (remaining, init_acc(rule.op), 0));
        entry.1 = update_acc(rule.op, entry.1, value);
        entry.2 += 1;
    }

    groups
        .into_values()
        .map(|(attrs, acc, count)| (attrs, finalize(rule.op, acc, count)))
        .collect()
}

fn kv_attrs_to_pairs(
    attrs: &[crate::proto::opentelemetry::proto::common::v1::KeyValue],
) -> Vec<(String, String)> {
    attrs
        .iter()
        .map(|kv| (kv.key.clone(), value_as_string(&kv.value)))
        .collect()
}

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

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::proto::opentelemetry::proto::{
        common::v1::{AnyValue, KeyValue, any_value},
        metrics::v1::{Gauge, Metric, NumberDataPoint, Sum, metric, number_data_point},
    };
    use crate::store::StoreConfig;
    use std::str::FromStr;

    // --- AggregateRule parsing ---

    #[test]
    fn parse_aggregate_rule_sum() {
        let rule = AggregateRule::from_str("prefix=scaph_process_,drop=pid,op=sum").unwrap();
        assert_eq!(rule.prefix, "scaph_process_");
        assert_eq!(rule.drop_labels, vec!["pid"]);
        assert_eq!(rule.op, AggregateOp::Sum);
    }

    #[test]
    fn parse_aggregate_rule_multiple_drop() {
        let rule =
            AggregateRule::from_str("prefix=scaph_process_,drop=pid;cmdline,op=avg").unwrap();
        assert_eq!(rule.prefix, "scaph_process_");
        assert_eq!(rule.drop_labels, vec!["pid", "cmdline"]);
        assert_eq!(rule.op, AggregateOp::Avg);
    }

    #[test]
    fn parse_aggregate_rule_all_ops() {
        for (op_str, expected) in [
            ("sum", AggregateOp::Sum),
            ("avg", AggregateOp::Avg),
            ("min", AggregateOp::Min),
            ("max", AggregateOp::Max),
        ] {
            let rule = AggregateRule::from_str(&format!("prefix=x,drop=a,op={op_str}")).unwrap();
            assert_eq!(rule.op, expected, "failed for op={op_str}");
        }
    }

    #[test]
    fn parse_aggregate_rule_missing_prefix() {
        let err = AggregateRule::from_str("drop=pid,op=sum").unwrap_err();
        assert!(err.contains("missing 'prefix'"), "got: {err}");
    }

    #[test]
    fn parse_aggregate_rule_missing_op() {
        let err = AggregateRule::from_str("prefix=x,drop=pid").unwrap_err();
        assert!(err.contains("missing 'op'"), "got: {err}");
    }

    #[test]
    fn parse_aggregate_rule_unknown_op() {
        let err = AggregateRule::from_str("prefix=x,drop=pid,op=multiply").unwrap_err();
        assert!(err.contains("unknown aggregate op"), "got: {err}");
    }

    #[test]
    fn parse_aggregate_rule_unknown_key() {
        let err = AggregateRule::from_str("prefix=x,wrong=bad,op=sum").unwrap_err();
        assert!(err.contains("unknown aggregate-rule key"), "got: {err}");
    }

    #[test]
    fn parse_aggregate_rule_empty_prefix() {
        let err = AggregateRule::from_str("prefix=,drop=pid,op=sum").unwrap_err();
        assert!(err.contains("must not be empty"), "got: {err}");
    }

    // --- Aggregation behaviour ---

    fn make_store() -> MetricStore {
        MetricStore::new(StoreConfig {
            max_series: 100,
            stale_after_secs: 3600,
        })
    }

    fn make_kv(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(any_value::Value::StringValue(value.to_string())),
            }),
            ..Default::default()
        }
    }

    fn make_number_dp(attrs: Vec<KeyValue>, value: f64) -> NumberDataPoint {
        NumberDataPoint {
            attributes: attrs,
            value: Some(number_data_point::Value::AsDouble(value)),
            ..Default::default()
        }
    }

    /// Two scaph_process_power_consumption_microwatts points with same
    /// exe='dockerd' and different pid='101','102' → aggregate into a single
    /// series with exe='dockerd', no pid label, and summed value.
    #[test]
    fn aggregate_gauge_drops_pid_and_sums() {
        let store = make_store();
        let rule = AggregateRule {
            prefix: "scaph_process_".to_string(),
            drop_labels: vec!["pid".to_string()],
            op: AggregateOp::Sum,
        };

        let metric = Metric {
            name: "scaph_process_power_consumption_microwatts".to_string(),
            unit: "W".to_string(),
            description: "Power consumption".to_string(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![
                    make_number_dp(
                        vec![make_kv("exe", "dockerd"), make_kv("pid", "101")],
                        100.0,
                    ),
                    make_number_dp(
                        vec![make_kv("exe", "dockerd"), make_kv("pid", "102")],
                        200.0,
                    ),
                ],
            })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[rule]);

        let out = store.render_metrics();
        // Should have exe label but no pid label
        assert!(out.contains("exe=\"dockerd\""), "got:\n{out}");
        assert!(!out.contains("pid"), "got:\n{out}");
        // Value should be 300.0 (summed)
        assert!(out.contains("300"), "got:\n{out}");
    }

    /// Non-matching metrics pass through untouched with all labels intact.
    #[test]
    fn non_matching_metric_passes_through() {
        let store = make_store();
        let rule = AggregateRule {
            prefix: "scaph_process_".to_string(),
            drop_labels: vec!["pid".to_string()],
            op: AggregateOp::Sum,
        };

        let metric = Metric {
            name: "http_requests_total".to_string(),
            unit: "".to_string(),
            description: "Total requests".to_string(),
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![make_number_dp(vec![make_kv("pid", "42")], 10.0)],
                is_monotonic: true,
                ..Default::default()
            })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[rule]);

        let out = store.render_metrics();
        // pid label should still be present
        assert!(out.contains("pid=\"42\""), "got:\n{out}");
    }

    /// Empty rules slice: all metrics pass through untouched.
    #[test]
    fn empty_rules_passes_through() {
        let store = make_store();

        let metric = Metric {
            name: "scaph_process_cpu".to_string(),
            unit: "".to_string(),
            description: "CPU".to_string(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![make_number_dp(
                    vec![make_kv("pid", "1"), make_kv("exe", "bash")],
                    50.0,
                )],
            })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[]);

        let out = store.render_metrics();
        assert!(out.contains("pid=\"1\""), "got:\n{out}");
        assert!(out.contains("exe=\"bash\""), "got:\n{out}");
        assert!(out.contains("50"), "got:\n{out}");
    }

    /// Sum aggregation with multiple groups (different exe values).
    #[test]
    fn aggregate_sum_multiple_groups() {
        let store = make_store();
        let rule = AggregateRule {
            prefix: "scaph_process_".to_string(),
            drop_labels: vec!["pid".to_string()],
            op: AggregateOp::Sum,
        };

        let metric = Metric {
            name: "scaph_process_cpu".to_string(),
            unit: "".to_string(),
            description: "CPU".to_string(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![
                    make_number_dp(vec![make_kv("exe", "dockerd"), make_kv("pid", "101")], 10.0),
                    make_number_dp(vec![make_kv("exe", "dockerd"), make_kv("pid", "102")], 20.0),
                    make_number_dp(vec![make_kv("exe", "bash"), make_kv("pid", "1")], 5.0),
                ],
            })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[rule]);

        let out = store.render_metrics();
        // Two series: exe=dockerd (30.0) and exe=bash (5.0)
        assert!(out.contains("exe=\"dockerd\""), "got:\n{out}");
        assert!(out.contains("exe=\"bash\""), "got:\n{out}");
        assert!(out.contains("30"), "got:\n{out}");
        assert!(out.contains("5"), "got:\n{out}");
    }

    /// Avg aggregation.
    #[test]
    fn aggregate_avg() {
        let store = make_store();
        let rule = AggregateRule {
            prefix: "scaph_process_".to_string(),
            drop_labels: vec!["pid".to_string()],
            op: AggregateOp::Avg,
        };

        let metric = Metric {
            name: "scaph_process_cpu".to_string(),
            unit: "".to_string(),
            description: "CPU".to_string(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![
                    make_number_dp(vec![make_kv("exe", "dockerd"), make_kv("pid", "101")], 10.0),
                    make_number_dp(vec![make_kv("exe", "dockerd"), make_kv("pid", "102")], 20.0),
                ],
            })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[rule]);

        let out = store.render_metrics();
        // Average of 10 and 20 = 15
        assert!(out.contains("15"), "got:\n{out}");
    }

    /// Min aggregation.
    #[test]
    fn aggregate_min() {
        let store = make_store();
        let rule = AggregateRule {
            prefix: "scaph_process_".to_string(),
            drop_labels: vec!["pid".to_string()],
            op: AggregateOp::Min,
        };

        let metric = Metric {
            name: "scaph_process_cpu".to_string(),
            unit: "".to_string(),
            description: "CPU".to_string(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![
                    make_number_dp(vec![make_kv("exe", "dockerd"), make_kv("pid", "101")], 10.0),
                    make_number_dp(vec![make_kv("exe", "dockerd"), make_kv("pid", "102")], 20.0),
                ],
            })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[rule]);

        let out = store.render_metrics();
        // Min of 10 and 20 = 10
        assert!(out.contains("10"), "got:\n{out}");
    }

    /// Max aggregation.
    #[test]
    fn aggregate_max() {
        let store = make_store();
        let rule = AggregateRule {
            prefix: "scaph_process_".to_string(),
            drop_labels: vec!["pid".to_string()],
            op: AggregateOp::Max,
        };

        let metric = Metric {
            name: "scaph_process_cpu".to_string(),
            unit: "".to_string(),
            description: "CPU".to_string(),
            data: Some(metric::Data::Gauge(Gauge {
                data_points: vec![
                    make_number_dp(vec![make_kv("exe", "dockerd"), make_kv("pid", "101")], 10.0),
                    make_number_dp(vec![make_kv("exe", "dockerd"), make_kv("pid", "102")], 20.0),
                ],
            })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[rule]);

        let out = store.render_metrics();
        // Max of 10 and 20 = 20
        assert!(out.contains("20"), "got:\n{out}");
    }

    /// Aggregation with Sum type (monotonic).
    #[test]
    fn aggregate_sum_type() {
        let store = make_store();
        let rule = AggregateRule {
            prefix: "scaph_process_".to_string(),
            drop_labels: vec!["pid".to_string()],
            op: AggregateOp::Sum,
        };

        let metric = Metric {
            name: "scaph_process_requests".to_string(),
            unit: "".to_string(),
            description: "Requests".to_string(),
            data: Some(metric::Data::Sum(Sum {
                data_points: vec![
                    make_number_dp(vec![make_kv("exe", "app"), make_kv("pid", "1")], 100.0),
                    make_number_dp(vec![make_kv("exe", "app"), make_kv("pid", "2")], 200.0),
                ],
                is_monotonic: true,
                ..Default::default()
            })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[rule]);

        let out = store.render_metrics();
        assert!(out.contains("exe=\"app\""), "got:\n{out}");
        assert!(!out.contains("pid"), "got:\n{out}");
        assert!(out.contains("300"), "got:\n{out}");
        // Should be a counter (monotonic sum → _total suffix)
        assert!(out.contains("_total"), "got:\n{out}");
    }

    /// Large batch: 2000 PIDs across 50 exes — verifies online accumulator
    /// correctness and that drop-label filtering avoids wasted allocations.
    #[test]
    fn aggregate_large_batch_2000_pids_50_exes() {
        let store = make_store();
        let rule = AggregateRule {
            prefix: "scaph_process_".to_string(),
            drop_labels: vec!["pid".to_string()],
            op: AggregateOp::Sum,
        };

        let mut data_points = Vec::with_capacity(2000);
        for exe_idx in 0..50 {
            let exe_name = format!("exe_{exe_idx:03}");
            for pid in 0..40 {
                data_points.push(make_number_dp(
                    vec![make_kv("exe", &exe_name), make_kv("pid", &format!("{pid}"))],
                    pid as f64,
                ));
            }
        }

        let metric = Metric {
            name: "scaph_process_cpu".to_string(),
            unit: "".to_string(),
            description: "CPU".to_string(),
            data: Some(metric::Data::Gauge(Gauge { data_points })),
            ..Default::default()
        };

        ingest_metric(&store, &metric, &[], "", "", &[rule]);

        let out = store.render_metrics();
        // 50 series, one per exe
        for exe_idx in 0..50 {
            let exe_name = format!("exe_{exe_idx:03}");
            assert!(
                out.contains(&format!("exe=\"{exe_name}\"")),
                "missing exe={exe_name}"
            );
        }
        assert!(!out.contains("pid"), "pid label should be dropped");

        // Each exe has PIDs 0..39, sum = 39*40/2 = 780
        let expected_sum = (0..40).sum::<i32>() as f64; // 780.0
        for exe_idx in 0..50 {
            let exe_name = format!("exe_{exe_idx:03}");
            let line = out
                .lines()
                .find(|l| l.contains(&format!("exe=\"{exe_name}\"")))
                .unwrap();
            assert!(
                line.contains(&expected_sum.to_string()),
                "wrong sum for {exe_name}: {line}"
            );
        }
    }
}
