#!/usr/bin/env bash
set -euo pipefail

# Optional helper: clones ChangbaDevs/KTVHTTPCache locally into an untracked
# Vendor/ directory and wraps it as a local Swift Package so Xcode can run the
# 3-way comparison (streamcache-rs vs KTVHTTPCache vs Direct AVPlayer) without
# checking any third-party Objective-C code into this repository.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
VENDOR_DIR="$SCRIPT_DIR/../Vendor/KTVHTTPCache"

if [ -d "$VENDOR_DIR" ]; then
  echo "==> $VENDOR_DIR already exists, skipping clone."
else
  mkdir -p "$(dirname "$VENDOR_DIR")"
  echo "==> Cloning ChangbaDevs/KTVHTTPCache into $VENDOR_DIR..."
  git clone --depth 1 https://github.com/ChangbaDevs/KTVHTTPCache.git "$VENDOR_DIR"
fi

echo "==> Creating namespaced public headers under KTVHTTPCache/include/KTVHTTPCache/..."
mkdir -p "$VENDOR_DIR/KTVHTTPCache/include/KTVHTTPCache"
while IFS= read -r -d '' hdr; do
  base="$(basename "$hdr")"
  ln -sf "$hdr" "$VENDOR_DIR/KTVHTTPCache/include/KTVHTTPCache/$base"
done < <(find "$VENDOR_DIR/KTVHTTPCache" -maxdepth 4 -name '*.h' ! -path '*/include/*' -print0)

cat > "$VENDOR_DIR/Package.swift" <<'EOF'
// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "KTVHTTPCache",
    platforms: [
        .iOS(.v12),
        .macOS(.v10_15),
    ],
    products: [
        .library(name: "KTVHTTPCache", targets: ["KTVHTTPCache"]),
    ],
    targets: [
        .target(
            name: "CocoaAsyncSocket",
            path: "Vendors/CocoaAsyncSocket",
            publicHeadersPath: ".",
            cSettings: [
                .headerSearchPath("."),
            ]
        ),
        .target(
            name: "KTVHTTPCache",
            dependencies: ["CocoaAsyncSocket"],
            path: "KTVHTTPCache",
            publicHeadersPath: "include",
            cSettings: [
                .headerSearchPath("."),
                .headerSearchPath("Classes"),
                .headerSearchPath("Classes/KTVHCCommon"),
                .headerSearchPath("Classes/KTVHCDataStorage"),
                .headerSearchPath("Classes/KTVHCDownload"),
                .headerSearchPath("Classes/KTVHCHTTPServer"),
                .headerSearchPath("Classes/KTVHCTools"),
                .headerSearchPath("CocoaHTTPServer"),
                .headerSearchPath("CocoaHTTPServer/Categories"),
                .headerSearchPath("CocoaHTTPServer/Mime"),
                .headerSearchPath("CocoaHTTPServer/Responses"),
            ],
            linkerSettings: [
                .linkedFramework("Foundation"),
                .linkedFramework("UIKit", .when(platforms: [.iOS])),
                .linkedFramework("AppKit", .when(platforms: [.macOS])),
            ]
        ),
    ]
)
EOF

echo "==> Done! In Xcode: File -> Add Package Dependencies... -> Add Local... -> $VENDOR_DIR"
