# LogStream Proxy

A high-performance, memory-safe reverse proxy that ingests structured telemetry logs via HTTP, filters them based on dynamic rules, and reliably routes them to configured storage sinks.

## Who is this for?
SREs and DevOps engineers managing high-volume application logs who need a lightweight, high-performance edge component to ingest and pre-filter logs before sending them to heavy aggregation systems.

## Non-Goals
- **Distributed clustering:** Instances are meant to be stateless and scaled horizontally behind a load balancer.
- **TLS Termination:** Assumed to be handled by an ingress controller (e.g., Nginx, Envoy, or an AWS ALB).
- **Log Transformation / Mutation:** We only filter and route. We do not rewrite the logs.
- **Web UI:** Configuration is purely via file/environment variables.

## Getting Started

### Prerequisites
- Rust 1.80+

> **Verified:** This project has been verified to build and pass all tests end-to-end from a clean clone using Rust 1.80+.

### Build
```bash
cargo build --release
```

### Test
The default test suite uses mocks and does not require AWS, Redis, or a live WASM runtime.

```bash
cargo test --all-targets
cargo test --all-targets --all-features
```

### Coverage
```bash
cargo tarpaulin --out Lcov --fail-under 60 --all-features --exclude-files src/main.rs --exclude-files src/wasm.rs
```

### One-command targets
```bash
make build
make test
make coverage
```

You can also open the repository in a devcontainer. It uses the same Rust toolchain and is meant to make the build/test flow reproducible from a clean checkout.

### Run
```bash
cargo run -- --config ./config.example.toml
```

### Example Usage
Start the service via Docker Compose (uses `.env` and `config.example.toml` by default):
```bash
cp .env.example .env
docker compose up
```

Send a log:
```bash
curl -X POST http://localhost:8080/ingest \
  -H "Content-Type: application/json" \
  -d '{"app": "frontend", "level": "error", "message": "Failed to load chunk"}'
```

View Prometheus metrics:
```bash
curl http://localhost:8080/metrics
```

## Configuration

LogStream Proxy uses a TOML configuration file to define its routing rules. See [`./config.example.toml`](./config.example.toml) for a complete example.
You can use a `.env` file to set environment variables consumed by the application (see `.env.example`). 

**Security Note:** The `auth_token` in `[server]` and any `bearer_token` in `[routes.sink]` (for `http_webhook`) are sensitive secrets. They must be supplied via a secrets-managed config file or environment substitution. **Never commit real secrets to version control.**

### Filters
Filters determine which logs match a route. Available types:
- `match_all`: Matches all logs.
- `field_equals`: Matches if a specified field exactly equals a value.
- `field_contains`: Matches if a specified field contains a substring.
- `regex_match`: Matches if a specified field matches a regex pattern.

### Sinks
Sinks determine where a matched log is sent. Available types:
- `stdout`: Prints the log to standard output.
- `local_file`: Appends the log to a specified file path.
- `http_webhook`: Forwards the log to an HTTP webhook URL (optionally with a bearer token).


## Architecture

LogStream Proxy processes incoming logs in a straight-line pipeline for high throughput:
1. **Ingest (`src/api.rs`)**: Exposes the `/ingest` HTTP endpoint, validates payload schemas, and enforces rate-limiting and authorization.
2. **Filter & Route (`src/api.rs` & `src/config.rs`)**: Evaluates logs against configured rules (e.g. regex, substring) to determine zero or more matching sinks.
3. **Mask (`src/masking.rs`)**: Applies PII masking rules (e.g. redacting passwords or credit cards) securely before any data leaves the process.
4. **Dispatch (`src/batch.rs`)**: For HTTP webhook sinks, logs are sent via bounded channels to background workers which batch them up, emitting via a trait-based `WebhookSender` with exponential backoff retries and DLQ (Dead Letter Queue) on failure.

`local_file` sinks are written directly in the request pipeline for immediate persistence.

`/ingest` currently returns `202 Accepted` to indicate that the payload passed validation and was queued/routed for processing.

### API Reference

- `POST /ingest`
  - Request body:
    - `app` (string, required, non-empty)
    - `level` (string, required, non-empty)
    - `message` (string, required, non-empty)
    - additional fields are allowed and forwarded via `extra`.
  - Auth:
    - If `server.auth_token` is configured: `Authorization: Bearer <token>` required.
    - If `server.api_keys` is configured: token must map to tenant id in the key map.
  - Response:
    - `202 Accepted` — payload validated and queued/routed.
    - `400 Bad Request` — schema validation failed (`error` + `details` JSON body).
    - `401 Unauthorized` — missing/invalid auth.
    - `429 Too Many Requests` — rate limiter denied.
- `GET /health`
  - Response: `200 OK` with plain text `"OK\n"`.
- `GET /metrics`
  - Response: Prometheus exposition metrics.

### DLQ Replay

Replaying dead-letter logs uses the local replay command:

```bash
cargo run -- --config config.toml replay --dlq ./dlq.jsonl
```

The replay path reads each JSON line in the DLQ file and POSTs it back to `/ingest` with the configured auth token.

### WASM Transform Contract

If a route defines `wasm_transform`, the module must expose:
- `transform(input_ptr: i32, input_len: i32) -> i32`
- exported linear memory named `memory`

`input_ptr/input_len` points to UTF-8 JSON input in WASM memory.
The function must write transformed JSON to memory and return a pointer to the output buffer.
The value immediately before `output_ptr` must be a 32-bit little-endian length.

### Coverage

This project uses `cargo-tarpaulin` to enforce a minimum line coverage of 60%. Coverage is enforced on every CI run.
To run coverage locally:
```bash
cargo tarpaulin --out Lcov --fail-under 60 --all-features --exclude-files src/main.rs --exclude-files src/wasm.rs
```

### Optional runtime features

Core ingestion paths do not require external connector crates.

- `--features redis` enables Redis-based rate limiting.
- `--features s3` enables AWS S3 sink uploads.
- `--features wasm` enables WASM transform loading and execution.

Use full feature coverage with:
```bash
cargo test --all-features
```
