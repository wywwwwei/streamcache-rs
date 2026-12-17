#!/usr/bin/env bash
set -euo pipefail

echo "==> Checking formatting..."
cargo fmt --all -- --check

echo "==> Running clippy..."
cargo clippy --workspace --all-targets -- -D warnings

echo "==> Running workspace unit and integration tests..."
cargo test --workspace

echo "==> All checks passed!"
