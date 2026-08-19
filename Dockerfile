# Build Stage
FROM rust:1.80-slim as builder

# Create app user for security
RUN USER=root cargo new --bin logstream_proxy
WORKDIR /logstream_proxy

# Copy manifests
COPY ./Cargo.lock ./Cargo.lock
COPY ./Cargo.toml ./Cargo.toml

# Build only the dependencies to cache them
RUN cargo build --release
RUN rm src/*.rs

# Copy source code
COPY ./src ./src

# Touch main.rs to prevent cached release build from ignoring the new source
RUN rm ./target/release/deps/logstream_proxy*
RUN cargo build --release

# Final Stage
FROM debian:bookworm-slim

# Install CA certificates for HTTPS webhooks
RUN apt-get update && apt-get install -y ca-certificates && rm -rf /var/lib/apt/lists/*

# Create a non-root user
RUN useradd -m logstream
USER logstream

WORKDIR /app

# Copy the compiled binary
COPY --from=builder /logstream_proxy/target/release/logstream_proxy /app/logstream_proxy

# Copy example config as default
COPY ./config.example.toml /app/config.toml

EXPOSE 8080

CMD ["./logstream_proxy", "--config", "/app/config.toml"]
