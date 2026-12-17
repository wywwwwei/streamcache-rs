#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cargo build -p ktvc-uniffi

LIB_EXT="so"
if [[ "$(uname -s)" == "Darwin" ]]; then
  LIB_EXT="dylib"
fi
LIB_PATH="${ROOT_DIR}/target/debug/libktvc_uniffi.${LIB_EXT}"

uniffi-bindgen generate --library "${LIB_PATH}" --language swift \
  --out-dir "${ROOT_DIR}/bindings/ios/KTVCacheKit/Sources/KTVCacheKit/Generated"
uniffi-bindgen generate --library "${LIB_PATH}" --language kotlin \
  --out-dir "${ROOT_DIR}/bindings/android/ktvc-kit/src/main/kotlin"
echo "==> UniFFI Swift & Kotlin bindings generated."
