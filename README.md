# rotel-collector

Minimal Rust OTLP metrics collector → Prometheus `/metrics` exporter.
Drop-in replacement for `otelcol-custom` with no plugin registry, no traces/logs,
and no `opentelemetry` / `opentelemetry_sdk` crate dependencies.

## Quick start

```bash
# Build
PROTOC=~/.local/bin/protoc cargo build --release

# Run
./target/release/rotel-collector \
  --grpc-listen 0.0.0.0:4317 \
  --http-listen 0.0.0.0:4318 \
  --prom-listen 0.0.0.0:8889
```

## Ports

| Port  | Protocol  | Endpoint          |
|-------|-----------|-------------------|
| 4317  | gRPC      | OTLP metrics      |
| 4318  | HTTP      | `POST /v1/metrics`|
| 8889  | HTTP      | `GET /metrics`, `GET /healthz` |

## CLI flags

| Flag              | Default         | Description                  |
|-------------------|-----------------|------------------------------|
| `--grpc-listen`   | `0.0.0.0:4317`  | gRPC OTLP listen address     |
| `--http-listen`   | `0.0.0.0:4318`  | HTTP OTLP listen address     |
| `--prom-listen`   | `0.0.0.0:8889`  | Prometheus /metrics address  |
| `--stale-after`   | `300`           | Staleness TTL in seconds     |
| `--max-series`    | `100000`        | Max active time series       |

## OTel → Prometheus normalization

Metric names follow the exact same rules as the OpenTelemetry Collector
`prometheusexporter`, so existing Grafana dashboards work as a drop-in
replacement.

- `.` → `_` (e.g. `http.server.duration` → `http_server_duration`)
- Unit suffixes: `_bytes`, `_seconds`, `_ratio`, `_hertz`, `_celsius`, `_volts`, `_bit`, `_ppm`, `_microseconds`, `_milliseconds`
- `_total` suffix for monotonic Sum counters
- Resource attributes promoted: `service.name` → `service_name`, `host.name` → `host_name`, etc.
- Scope labels: `otel_scope_name`, `otel_scope_version`

See [SPEC.md](SPEC.md) for the full normalization spec.

## Systemd

```bash
sudo cp systemd/rotel-collector.service /etc/systemd/system/
sudo useradd -r -s /bin/false rotel-collector
sudo mkdir -p /var/lib/rotel-collector
sudo chown rotel-collector:rotel-collector /var/lib/rotel-collector
sudo systemctl daemon-reload
sudo systemctl enable --now rotel-collector
```

The unit file is hardened: `NoNewPrivileges`, `ProtectSystem=strict`,
`RestrictAddressFamilies`, `MemoryDenyWriteExecute`, and more.

## Binary size

| Variant     | Size   |
|-------------|--------|
| Release     | 5.1 MB |
| Stripped    | 3.5 MB |

RSS at idle: ~4–6 MB (with default 100k max series, no data).

## Requirements

- Rust 1.100+ (edition 2024)
- `protoc` (libprotoc 29.x)

## Anti-goals

- ❌ No generic plugin registry
- ❌ No traces or logs pipelines
- ❌ No `opentelemetry` / `opentelemetry_sdk` crates
- ❌ No OpenTelemetry Collector builder or contrib
