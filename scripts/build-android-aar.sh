#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
KIT_DIR="${ROOT_DIR}/bindings/android/streamcache-kit"
JNI_DIR="${KIT_DIR}/src/main/jniLibs"
KT_OUT="${KIT_DIR}/src/main/kotlin"

echo "==> Building streamcache-uniffi JNI libraries with 16KB page alignment (Android 15+)..."
export RUSTFLAGS="-C link-arg=-Wl,-z,max-page-size=16384"

cargo ndk \
  -t arm64-v8a \
  -t armeabi-v7a \
  -t x86_64 \
  -t x86 \
  -o "${JNI_DIR}" \
  build --release -p streamcache-uniffi

echo "==> Generating Kotlin UniFFI bindings..."
cargo build --release -p streamcache-uniffi
LIB_EXT="so"
if [[ "$(uname -s)" == "Darwin" ]]; then
  LIB_EXT="dylib"
fi

uniffi-bindgen generate \
  --library "${ROOT_DIR}/target/release/libstreamcache_uniffi.${LIB_EXT}" \
  --language kotlin \
  --out-dir "${KT_OUT}"

echo "==> Done: JNI libraries in ${JNI_DIR} and Kotlin bindings in ${KT_OUT}"
