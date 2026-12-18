# iOS `AVPlayer` Benchmark Harness

**English** | [简体中文](README.zh-CN.md)

Reproducible three-way iOS `AVPlayer` benchmark comparing:
1. **`streamcache-rs`** (`StreamCacheKit` + `URLSessionTransport`)
2. **`ChangbaDevs/KTVHTTPCache`** *(optional, auto-enabled via `#if canImport(KTVHTTPCache)`)*
3. **Direct `AVPlayer`** *(uncached native baseline)*

> [!NOTE]
> To preserve this repository's clean-room status, **zero source code** from `ChangbaDevs/KTVHTTPCache` and no large `.mp4`/`.ts` fixtures are checked into git. Helper scripts generate fixtures locally and optionally fetch `KTVHTTPCache` into an untracked `Vendor/` directory.

## Directory Layout

- `StreamCacheBench/` — SwiftUI benchmark app (`StreamCacheBenchApp.swift`, `ContentView.swift`) running 3-round ABBA comparison across 7 scenarios (`cold-mp4-15mb`, `warm-mp4-15mb`, `rapid-seek-mp4`, `cold-hls-vod`, `warm-hls-vod`, `preload-hls-vod`, `concurrent-same-url`).
- `scripts/gen-fixtures.sh` — Generates deterministic ~15 MiB MP4 (`faststart`) + VOD HLS fixtures via `ffmpeg`.
- `scripts/fetch-ktvhttpcache-spm.sh` — Optionally clones `ChangbaDevs/KTVHTTPCache` into untracked `Vendor/KTVHTTPCache` and wraps it as a local Swift Package (Xcode 16+ compatible, no CocoaPods needed).
- `scripts/aggregate.py` — Aggregates exported JSON into a Markdown median comparison table.

## Quick Reproduction Steps

```bash
# 1. Build the iOS XCFramework & Swift bindings from repo root
./scripts/build-ios-xcframework.sh

# 2. Generate deterministic MP4 + HLS VOD fixtures
./benchmarks/ios/scripts/gen-fixtures.sh

# 3. Start the throttled local benchmark origin
cargo run --release -p streamcache-cli -- bench-origin \
  --dir ./benchmarks/ios/fixtures \
  --port 9000 \
  --latency-ms 100 \
  --throttle-kbps 8000

# 4. (Optional) Fetch KTVHTTPCache as a local Swift Package for 3-way comparison
./benchmarks/ios/scripts/fetch-ktvhttpcache-spm.sh
```

5. Create a new iOS App target in Xcode (SwiftUI), replace its sources with `benchmarks/ios/StreamCacheBench/*.swift`, and add:
   - Local Swift Package: `bindings/ios/StreamCacheKit`
   - *(Optional)* Local Swift Package: `benchmarks/ios/Vendor/KTVHTTPCache`
   - Enable `NSAllowsLocalNetworking = YES` in `Info.plist` for `http://127.0.0.1:9000`
6. Run on an iOS Simulator (or physical device using your Mac's LAN IP) and tap **开始一键对比跑分 (ABBA)**.
7. Copy the JSON printed between `=== BENCHMARK_JSON_START ===` and `=== BENCHMARK_JSON_END ===` into a file and summarize:

```bash
python3 ./benchmarks/ios/scripts/aggregate.py benchmark_results.json
```
