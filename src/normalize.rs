//! OTel → Prometheus metric name and label normalization.
//!
//! Rules match the OpenTelemetry Collector `prometheusexporter` exactly so
//! existing Grafana dashboards work as a drop-in replacement.

/// Normalize an OTel metric name to a Prometheus-compatible metric name.
///
/// Steps (in order):
/// 1. Replace every `'.'`, `'-'`, `'/'` with `'_'`.
/// 2. Replace any remaining character not in `[a-zA-Z0-9_]` with `'_'`.
/// 3. Collapse consecutive `'_'` into a single `'_'`.
/// 4. Trim leading and trailing `'_'`.
#[optimize(speed)]
pub fn normalize_name(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());

    for ch in raw.chars() {
        match ch {
            '.' | '-' | '/' => out.push('_'),
            c if c.is_ascii_alphanumeric() || c == '_' => out.push(c),
            _ => out.push('_'),
        }
    }

    // Collapse consecutive underscores
    let mut collapsed = String::with_capacity(out.len());
    let mut prev_underscore = false;
    for ch in out.chars() {
        if ch == '_' {
            if !prev_underscore {
                collapsed.push('_');
            }
            prev_underscore = true;
        } else {
            collapsed.push(ch);
            prev_underscore = false;
        }
    }

    // Trim leading/trailing underscores
    let trimmed = collapsed.trim_matches('_');
    trimmed.to_string()
}

/// Map an OTel unit string to its Prometheus metric name suffix.
///
/// Returns `None` if the unit is unrecognized (no suffix appended).
/// Returns `Some("")` for dimensionless/ratio units (the `_ratio` suffix
/// is handled separately — this just signals the unit is known).
pub fn unit_suffix(unit: &str) -> Option<&'static str> {
    match unit {
        "" => None,
        // Bytes
        "By" | "by" | "byte" | "bytes" => Some("_bytes"),
        // Seconds
        "s" | "second" | "seconds" => Some("_seconds"),
        // Ratio / dimensionless
        "1" | "ratio" | "percent" => Some("_ratio"),
        // Hertz
        "Hz" | "hertz" => Some("_hertz"),
        // Celsius
        "Cel" | "celsius" => Some("_celsius"),
        // Volts
        "V" | "volt" | "volts" => Some("_volts"),
        // Bits
        "bit" => Some("_bit"),
        // Parts per million
        "ppm" => Some("_ppm"),
        // Microseconds
        "us" | "microsecond" | "microseconds" => Some("_microseconds"),
        // Milliseconds
        "ms" | "millisecond" | "milliseconds" => Some("_milliseconds"),
        _ => None,
    }
}

/// Build the full Prometheus metric name from an OTel metric name, unit, and
/// monotonic-sum flag.
///
/// Order: `normalize(name)` + `unit_suffix(unit)` + `_total` (if monotonic sum).
/// No suffix is duplicated if the name already ends with it.
#[optimize(speed)]
pub fn prometheus_metric_name(otel_name: &str, unit: &str, is_monotonic_sum: bool) -> String {
    let mut name = normalize_name(otel_name);

    if let Some(suffix) = unit_suffix(unit)
        && !name.ends_with(suffix)
    {
        name.push_str(suffix);
    }

    if is_monotonic_sum && !name.ends_with("_total") {
        name.push_str("_total");
    }

    name
}

/// Sanitize an attribute key for use as a Prometheus label name.
///
/// Same rules as `normalize_name` but additionally ensures the first
/// character is `[a-zA-Z_]` (Prometheus label names must start with a letter
/// or underscore).
#[optimize(speed)]
pub fn sanitize_label_key(raw: &str) -> String {
    let mut name = normalize_name(raw);

    // Prometheus label names must start with [a-zA-Z_]
    if let Some(first) = name.chars().next() {
        if first.is_ascii_digit() {
            name.insert(0, '_');
        }
    } else {
        name.push_str("empty");
    }

    name
}

/// Standard resource attributes promoted to labels on every time series.
pub const PROMOTED_RESOURCE_ATTRS: &[(&str, &str)] = &[
    ("service.name", "service_name"),
    ("service.namespace", "service_namespace"),
    ("service.instance.id", "service_instance_id"),
    ("host.name", "host_name"),
];

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_dots_to_underscores() {
        assert_eq!(
            normalize_name("http.server.duration"),
            "http_server_duration"
        );
    }

    #[test]
    fn normalize_hyphens() {
        assert_eq!(normalize_name("my-metric"), "my_metric");
    }

    #[test]
    fn normalize_slashes() {
        assert_eq!(normalize_name("cpu/utilization"), "cpu_utilization");
    }

    #[test]
    fn collapse_multiple_underscores() {
        assert_eq!(normalize_name("foo_.bar"), "foo_bar");
        assert_eq!(normalize_name("foo.-bar"), "foo_bar");
    }

    #[test]
    fn trim_leading_trailing_underscores() {
        assert_eq!(normalize_name("_metric_"), "metric");
        assert_eq!(normalize_name(".leading"), "leading");
    }

    #[test]
    fn non_alphanumeric_to_underscore() {
        assert_eq!(normalize_name("cpu%util"), "cpu_util");
    }

    #[test]
    fn unit_suffix_bytes() {
        assert_eq!(unit_suffix("By"), Some("_bytes"));
        assert_eq!(unit_suffix("bytes"), Some("_bytes"));
        assert_eq!(unit_suffix("byte"), Some("_bytes"));
    }

    #[test]
    fn unit_suffix_seconds() {
        assert_eq!(unit_suffix("s"), Some("_seconds"));
        assert_eq!(unit_suffix("seconds"), Some("_seconds"));
    }

    #[test]
    fn unit_suffix_ratio() {
        assert_eq!(unit_suffix("1"), Some("_ratio"));
        assert_eq!(unit_suffix("ratio"), Some("_ratio"));
    }

    #[test]
    fn unit_suffix_unknown_is_none() {
        assert_eq!(unit_suffix("parsecs"), None);
        assert_eq!(unit_suffix(""), None);
    }

    #[test]
    fn prometheus_name_ratio() {
        // system.cpu.utilization with unit=1 (ratio) -> system_cpu_utilization_ratio
        let name = prometheus_metric_name("system.cpu.utilization", "1", false);
        assert_eq!(name, "system_cpu_utilization_ratio");
    }

    #[test]
    fn prometheus_name_bytes_counter() {
        // system.disk.io with unit=By, monotonic sum -> system_disk_io_bytes_total
        let name = prometheus_metric_name("system.disk.io", "By", true);
        assert_eq!(name, "system_disk_io_bytes_total");
    }

    #[test]
    fn prometheus_name_no_duplicate_suffix() {
        // Already ends with _bytes
        let name = prometheus_metric_name("system.disk.io_bytes", "By", true);
        assert_eq!(name, "system_disk_io_bytes_total");
    }

    #[test]
    fn prometheus_name_no_duplicate_total() {
        let name = prometheus_metric_name("http_requests_total", "", true);
        assert_eq!(name, "http_requests_total");
    }

    #[test]
    fn label_key_digit_prefix() {
        assert_eq!(sanitize_label_key("404"), "_404");
    }

    #[test]
    fn label_key_empty() {
        assert_eq!(sanitize_label_key(""), "empty");
    }

    #[test]
    fn label_key_dots() {
        assert_eq!(sanitize_label_key("service.name"), "service_name");
    }
}
