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

### Ingest batching

and pushed into the metric store once every 30 seconds by a background
flusher (any requests still in the buffer are also drained on graceful
with no buffering (the pre-0.3.0 behaviour). The buffer is bounded;
when full, the oldest buffered request is dropped with a warning.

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

## Docker

A slim multi-arch (`linux/amd64`, `linux/arm64`) image is published to
Docker Hub as `ehlers320/rotel-collector` on every `v*` tag (distroless
base, prebuilt stripped binary, ~20 MB, runs as nonroot UID 65532):

```bash
# Pull and run
podman run -d --name rotel-collector \
  -p 4317:4317 \
  -p 4318:4318 \
  -p 8889:8889 \
  ehlers320/rotel-collector:latest

# Point your OTLP exporters at this host:
#   OTLP/gRPC  : 4317
#   OTLP/HTTP  : 4318   (POST /v1/metrics)
# Scrape the Prometheus endpoint:
#   8889/metrics
```

To build the image locally, the build context must contain the prebuilt
binaries assembled by the `docker` job in `.github/workflows/release.yml`
(`docker-ctx/Dockerfile`, `docker-ctx/amd64/rotel-collector`,
`docker-ctx/arm64/rotel-collector`), then:

```bash
docker buildx build --platform linux/amd64,linux/arm64 \
  -t ehlers320/rotel-collector:latest docker-ctx/
```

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
