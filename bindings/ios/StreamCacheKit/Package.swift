// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "StreamCacheKit",
    platforms: [
        .iOS(.v14),
        .macOS(.v12),
    ],
    products: [
        .library(name: "StreamCacheKit", targets: ["StreamCacheKit"]),
    ],
    targets: [
        // Built via `scripts/build-ios-xcframework.sh`
        .binaryTarget(
            name: "StreamCacheCoreFFI",
            path: "StreamCacheCore.xcframework"
        ),
        .target(
            name: "StreamCacheKit",
            dependencies: ["StreamCacheCoreFFI"],
            path: "Sources/StreamCacheKit"
        ),
        .testTarget(
            name: "StreamCacheKitTests",
            dependencies: ["StreamCacheKit"],
            path: "Tests/StreamCacheKitTests"
        ),
    ]
)
