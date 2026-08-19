# Changelog
All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Added schema-based validation to the `/ingest` boundary.
- Refactored `WebhookWorker` to use a trait-based HTTP client abstraction (`WebhookSender`) and mocked it in tests.

## [0.1.0] - 2026-08-19
### Added
- Initial release of LogStream Proxy.
- Ingests structured telemetry logs via HTTP, filters based on dynamic rules, and reliably routes them to configured storage sinks.
