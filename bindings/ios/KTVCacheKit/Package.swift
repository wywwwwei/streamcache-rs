// swift-tools-version: 5.9
import PackageDescription

let package = Package(
    name: "KTVCacheKit",
    platforms: [
        .iOS(.v14),
        .macOS(.v12),
    ],
    products: [
        .library(name: "KTVCacheKit", targets: ["KTVCacheKit"]),
    ],
    targets: [
        // Built via `scripts/build-ios-xcframework.sh`
        .binaryTarget(
            name: "KTVCoreFFI",
            path: "KTVCore.xcframework"
        ),
        .target(
            name: "KTVCacheKit",
            dependencies: ["KTVCoreFFI"],
            path: "Sources/KTVCacheKit"
        ),
        .testTarget(
            name: "KTVCacheKitTests",
            dependencies: ["KTVCacheKit"],
            path: "Tests/KTVCacheKitTests"
        ),
    ]
)
