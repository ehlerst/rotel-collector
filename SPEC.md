# rotel-collector Specification

## Purpose

`rotel-collector` is a tailor-made, minimal Rust binary that replaces
`otelcol-custom`. It ingests OTLP metrics over gRPC and HTTP, stores them in
a bounded in-memory store, applies OTel→Prometheus normalization, and exposes
the result as a Prometheus `/metrics` scrape endpoint — 100% drop-in
compatible with existing Grafana dashboards.

## Anti-goals (explicitly excluded)

- **No generic plugin registry.** Every pipeline stage is hand-wired in code.
- **No traces or logs pipelines.** Only metrics.
- **No `opentelemetry` / `opentelemetry_sdk` crates.** Use vendored protos
  with `tonic` + `prost` directly.
- **No OpenTelemetry Collector builder, no OTel contrib, no receiver/processor/
  exporter plugin model.**
- **No private hostnames, IPs, or secrets** in the repository.

## Ingress: OTLP receivers

| Protocol | Default listen address | Implementation        |
|----------|------------------------|-----------------------|
| gRPC     | `0.0.0.0:4317`         | `tonic` gRPC server   |
| HTTP     | `0.0.0.0:4318`         | `axum` HTTP server    |

Both receivers accept `ExportMetricsServiceRequest` payloads (the standard
OTLP metrics proto). The HTTP receiver accepts protobuf-encoded binary body
at `POST /v1/metrics` with `Content-Type: application/x-protobuf`.

## Metric store (bounded, in-memory)

- **Resource → Scope → Metric → TimeSeries** hierarchy mirrors the OTLP
  data model.
- Each unique time series is keyed by the full identity tuple:
  `(resource_attributes, scope_name, scope_version, metric_name, data_point_attributes)`.
- **Staleness TTL:** a configurable duration (default 5 min). Any time series
  not updated within the TTL is removed from the store and disappears from
  `/metrics` output.
- **Bounded cardinality:** a configurable maximum number of active time series
  (default 200 000). When the limit is hit the oldest-accessed series are
  evicted.
- **resource_to_telemetry_conversion:** resource-level attributes (e.g.
  `service.name`, `service.namespace`, `host.name`) are promoted into every
  time series as identifying labels — matching the behaviour of the
  `resource_to_telemetry_conversion` processor in otelcol.

## Egress: Prometheus `/metrics`

- Default listen address: `0.0.0.0:8889`
- Exposes `GET /metrics` in Prometheus text exposition format
  (`Content-Type: text/plain; version=0.0.4`).
- Every active time series in the store is rendered.

## OTel → Prometheus metric name & unit normalisation

These rules are designed to produce the **exact same metric names** that the
OpenTelemetry Collector's `prometheusexporter` produces, so existing Grafana
dashboards work without modification.

### Name sanitisation

| Rule                        | Example input                | Output                         |
|-----------------------------|------------------------------|--------------------------------|
| `.` → `_`                   | `http.server.duration`       | `http_server_duration`         |
| Non-`[a-zA-Z0-9_]` → `_`   | `my-metric`                  | `my_metric`                    |
| Collapse multiple `_` to 1  | `foo_.bar`                   | `foo_bar`                      |
| Trim leading/trailing `_`   | `_metric_`                   | `metric`                       |

### Unit suffix appending

When a metric has a known unit, a suffix is appended to the sanitised name:

| Unit string (case-insensitive) | Suffix            |
|-------------------------------|-------------------|
| `By` / `byte` / `bytes`      | `_bytes`          |
| `s` / `second` / `seconds`   | `_seconds`        |
| `1` / `ratio` / `percent`    | `_ratio`          |
| `Hz` / `hertz`                | `_hertz`          |
| `Cel` / `celsius`            | `_celsius`        |
| `V` / `volt` / `volts`       | `_volts`          |
| `bit`                         | `_bit`            |
| `ppm`                         | `_ppm`            |
| `us` / `microsecond`         | `_microseconds`   |
| `ms` / `millisecond`         | `_milliseconds`   |

If the sanitised name already ends with the suffix it is not duplicated.
Unrecognised units are silently dropped (no suffix appended).

### `_total` suffix for monotonic Sums

If a metric has type **Sum** and `is_monotonic == true`, the name receives a
`_total` suffix (after unit suffixing). If the name already ends with
`_total`, it is not duplicated.

### Resource-attribute label promotion

The following resource attributes are promoted to labels on every time series
from that resource:

| Resource attribute   | Prometheus label    |
|----------------------|---------------------|
| `service.name`       | `service_name`      |
| `service.namespace`  | `service_namespace` |
| `service.instance.id`| `service_instance_id` |
| `host.name`          | `host_name`         |

Additional labels from data-point attributes are added as-is with `.` → `_`
and key sanitisation.

### Instrumentation-scope labels

Every time series also carries these fixed labels:

| Label                 | Source                      |
|-----------------------|-----------------------------|
| `otel_scope_name`     | `InstrumentationScope.name` |
| `otel_scope_version`  | `InstrumentationScope.version` (empty string if unset) |

### Metric type mapping

| OTLP type            | Prometheus type | Notes                                    |
|----------------------|-----------------|------------------------------------------|
| Gauge                | gauge           | Last-write-wins per scrape               |
| Sum (delta)          | gauge           | Hold last reported value                 |
| Sum (cumulative)     | counter         | Must be monotonic; `_total` suffix added |
| Histogram            | histogram       | `_bucket`, `_sum`, `_count` series       |
| ExponentialHistogram | histogram       | Mapped to explicit-bucket histogram      |
| Summary              | summary         | `_count`, `_sum`, quantile labels        |

### Start-time tracking for cumulative → counter reset detection

For cumulative monotonic sums, the store tracks `start_time_unix_nano` per
time series. If the start time changes between successive exports (indicating
a counter reset), the cumulative value is treated as a new baseline — no
spurious rate spike appears in Prometheus.

## Configuration (CLI)

```
rotel-collector
  --grpc-listen 0.0.0.0:4317
  --http-listen 0.0.0.0:4318
  --metrics-listen 0.0.0.0:8889
  --staleness-ttl-secs 300
  --max-series 200000
```

## Build & dependencies

- **Rust edition 2024**, compiled with `~/.cargo/bin/cargo` (v1.100.0).
- **Runtime crates:** `tonic`, `prost`, `tokio`, `clap`, `axum`, `tracing`,
  `tracing-subscriber`.
- **Build crates:** `tonic-build`.
- **Protobuf compiler:** `~/.local/bin/protoc` (libprotoc 29.x).
- **Vendored protos** live in `proto/opentelemetry/proto/…` (copied from
  the upstream OTLP proto repository; do not add private hostnames/IPs).

## Repository conventions

- Commit on feature branches, push, and open PRs with `gh pr create --base main`.
- Before closing any work item:
  1. `~/.cargo/bin/cargo test`
  2. `~/.cargo/bin/cargo clippy --all-targets -- -D warnings`
  3. `~/.cargo/bin/cargo fmt --check`
- See `AGENTS.md` for workflow details.
