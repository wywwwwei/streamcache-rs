#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cargo build -p streamcache-uniffi --lib

LIB_EXT="so"
if [[ "$(uname -s)" == "Darwin" ]]; then
  LIB_EXT="dylib"
fi
LIB_PATH="${ROOT_DIR}/target/debug/libstreamcache_uniffi.${LIB_EXT}"

cargo run -p streamcache-uniffi --features bindgen-cli --bin uniffi-bindgen -- generate --config "${ROOT_DIR}/crates/streamcache-uniffi/uniffi.toml" --library "${LIB_PATH}" --language swift \
  --out-dir "${ROOT_DIR}/bindings/ios/StreamCacheKit/Sources/StreamCacheKit/Generated"
cargo run -p streamcache-uniffi --features bindgen-cli --bin uniffi-bindgen -- generate --config "${ROOT_DIR}/crates/streamcache-uniffi/uniffi.toml" --library "${LIB_PATH}" --language kotlin \
  --out-dir "${ROOT_DIR}/bindings/android/streamcache-kit/src/main/kotlin"
echo "==> UniFFI Swift & Kotlin bindings generated."
