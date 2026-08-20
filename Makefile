.PHONY: build test test-all coverage fmt lint

build:
	cargo build --release

test:
	cargo test --all-targets

test-all:
	cargo test --all-targets --all-features

coverage:
	cargo tarpaulin --out Lcov --fail-under 60 --all-features --exclude-files src/main.rs --exclude-files src/wasm.rs

fmt:
	cargo fmt --check

lint:
	cargo clippy -- -D warnings
