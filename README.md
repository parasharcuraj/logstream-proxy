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
```bash
cargo test
```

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

### Coverage

This project uses `cargo-tarpaulin` to enforce a minimum line coverage of 60%. Coverage is enforced on every CI run.
To run coverage locally:
```bash
cargo tarpaulin --out Lcov --fail-under 60
```
