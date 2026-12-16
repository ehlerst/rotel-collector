# AGENTS.md

## Build

```bash
PROTOC=~/.local/bin/protoc ~/.cargo/bin/cargo build --release
```

Requires:
- Rust toolchain via `~/.cargo/bin/cargo` (v1.100.0, edition 2024)
- `protoc` at `~/.local/bin/protoc` (libprotoc 29.x)
- OTLP proto files vendored in `proto/opentelemetry/…`

## Test

```bash
PROTOC=~/.local/bin/protoc ~/.cargo/bin/cargo test
PROTOC=~/.local/bin/protoc ~/.cargo/bin/cargo clippy --all-targets -- -D warnings
~/.cargo/bin/cargo fmt --check
```

## Run

```bash
rotel-collector \
  --grpc-listen 0.0.0.0:4317 \
  --http-listen 0.0.0.0:4318 \
  --prom-listen 0.0.0.0:8889 \
  --stale-after 300 \
  --max-series 100000
```

## Architecture

```
OTLP gRPC :4317 ──┐
                  ├── ingest ──→ MetricStore ──→ /metrics :8889
OTLP HTTP :4318 ──┘                         ──→ /healthz :8889
```

- **src/ingest.rs** — shared OTLP → store deserialization (Gauge, Sum, Histogram)
- **src/store.rs** — bounded `RwLock<HashMap>` store with staleness TTL + Prometheus text renderer
- **src/normalize.rs** — exact OTel→Prometheus name & label conversion
- **src/grpc.rs** — tonic gRPC `MetricsService` on `:4317`
- **src/http_otlp.rs** — `POST /v1/metrics` on `:4318` with gzip support
- **src/prom_http.rs** — `GET /metrics` + `GET /healthz` on `:8889`
- **src/proto.rs** — vendored OTLP proto codegen includes

## Anti-goals

- No generic plugin registry
- No traces or logs pipelines
- No `opentelemetry` / `opentelemetry_sdk` crates
- No private hostnames, IPs, or secrets in the repository

## Before closing any bead

1. `~/.cargo/bin/cargo test`
2. `~/.cargo/bin/cargo clippy --all-targets -- -D warnings`
3. `~/.cargo/bin/cargo fmt --check`
4. Commit with short imperative message, push, open PR with `gh pr create --base main`
