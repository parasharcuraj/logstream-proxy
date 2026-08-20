# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Added schema-based validation to the `/ingest` boundary.
- Refactored `WebhookWorker` to use a trait-based HTTP client abstraction (`WebhookSender`) and mocked it in tests.
- Implemented `local_file` sink persistence in `/ingest` so matches are durably appended to disk.
- Fixed router construction path in integration tests and added a lightweight router wrapper for `tests`.
- Removed stubbed config-file watcher behavior and finalized a deterministic startup/shutdown lifecycle.
- Fixed service bootstrap to keep wasm-transform caching and rate limiter initialization separate and testable.
- Added mock-based `main`-level DLQ replay path coverage and corrected DLQ replay fixture handling.
- Added API docs and WASM transform contract details to the README.
- Added explicit CI runs for `--all-features` tests and all-features tarpaulin to validate optional paths.
- Fixed optional Redis build path in `RateLimiter` by properly gating Redis-specific type definitions under `feature = "redis"`.
- Expanded `main.rs` DLQ replay coverage with invalid JSON and failed-send branches without external socket usage.

## [0.1.0] - 2026-08-19
### Added
- Initial release of LogStream Proxy.
- Ingests structured telemetry logs via HTTP, filters based on dynamic rules, and reliably routes them to configured storage sinks.
