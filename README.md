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
cargo run -- --config ./config.toml
```

### Example Usage
Start the server:
```bash
cargo run
```

Send a log:
```bash
curl -X POST http://localhost:8080/ingest \
  -H "Content-Type: application/json" \
  -d '{"app": "frontend", "level": "error", "message": "Failed to load chunk"}'
```
