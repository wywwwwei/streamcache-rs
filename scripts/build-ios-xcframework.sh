#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
OUT_DIR="${ROOT_DIR}/bindings/ios/KTVCacheKit"
GEN_DIR="${OUT_DIR}/Sources/KTVCacheKit/Generated"
HEADERS_DIR="${ROOT_DIR}/target/uniffi-headers"

echo "==> Building ktvc-uniffi for iOS device and simulator..."
rustup target add aarch64-apple-ios aarch64-apple-ios-sim x86_64-apple-ios >/dev/null

export RUSTFLAGS="-C panic=unwind"
cargo build --release -p ktvc-uniffi --target aarch64-apple-ios
cargo build --release -p ktvc-uniffi --target aarch64-apple-ios-sim
cargo build --release -p ktvc-uniffi --target x86_64-apple-ios

echo "==> Creating universal simulator static library..."
mkdir -p "${ROOT_DIR}/target/ios-sim-universal" "${GEN_DIR}" "${HEADERS_DIR}"
lipo -create \
  "${ROOT_DIR}/target/aarch64-apple-ios-sim/release/libktvc_uniffi.a" \
  "${ROOT_DIR}/target/x86_64-apple-ios/release/libktvc_uniffi.a" \
  -output "${ROOT_DIR}/target/ios-sim-universal/libktvc_uniffi.a"

echo "==> Generating Swift UniFFI bindings..."
cargo build --release -p ktvc-uniffi
uniffi-bindgen generate \
  --library "${ROOT_DIR}/target/release/libktvc_uniffi.dylib" \
  --language swift \
  --out-dir "${GEN_DIR}"

cp "${GEN_DIR}"/*.h "${HEADERS_DIR}/" || true
cp "${GEN_DIR}"/*.modulemap "${HEADERS_DIR}/module.modulemap" || true

echo "==> Packaging KTVCore.xcframework..."
rm -rf "${OUT_DIR}/KTVCore.xcframework"
xcodebuild -create-xcframework \
  -library "${ROOT_DIR}/target/aarch64-apple-ios/release/libktvc_uniffi.a" \
  -headers "${HEADERS_DIR}" \
  -library "${ROOT_DIR}/target/ios-sim-universal/libktvc_uniffi.a" \
  -headers "${HEADERS_DIR}" \
  -output "${OUT_DIR}/KTVCore.xcframework"

echo "==> Done: ${OUT_DIR}/KTVCore.xcframework"
