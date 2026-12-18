# iOS `AVPlayer` 三方对比基准工程

[English](README.md) | **简体中文**

用于在 iOS 上复现三方媒体缓存对比测试的完整 SwiftUI 基准套件：
1. **`streamcache-rs`**（`StreamCacheKit` + `URLSessionTransport`）
2. **`ChangbaDevs/KTVHTTPCache`** *（可选，通过 `#if canImport(KTVHTTPCache)` 自动启用）*
3. **原生直连 `AVPlayer`** *（无缓存基线）*

> [!NOTE]
> 为严格保持本仓库的洁净室实现声明，仓库内**不包含**任何 `ChangbaDevs/KTVHTTPCache` 源码，也不提交体积较大的 `.mp4` / `.ts` 测试素材。通过下方脚本可在本地一键生成素材并按需拉取对比库（均已加入 `.gitignore`）。

## 目录结构

- `StreamCacheBench/` — SwiftUI 对比测试 App 源码（`StreamCacheBenchApp.swift`、`ContentView.swift`），内置 3 轮 ABBA 交替跑分，覆盖 7 个场景（`cold-mp4-15mb`、`warm-mp4-15mb`、`rapid-seek-mp4`、`cold-hls-vod`、`warm-hls-vod`、`preload-hls-vod`、`concurrent-same-url`）。
- `scripts/gen-fixtures.sh` — 通过 `ffmpeg` 一键生成 ~15 MiB MP4（`faststart`）与 VOD HLS 测试素材。
- `scripts/fetch-ktvhttpcache-spm.sh` — 可选脚本：将 `ChangbaDevs/KTVHTTPCache` 克隆到被忽略的 `Vendor/KTVHTTPCache` 并自动封装为本地 Swift Package（兼容 Xcode 16+，无需 CocoaPods）。
- `scripts/aggregate.py` — 解析控制台导出的 JSON 结果，自动输出 Markdown 中位数汇总表。

## 复现步骤

```bash
# 1. 在仓库根目录构建 iOS XCFramework 与 Swift 绑定
./scripts/build-ios-xcframework.sh

# 2. 生成确定性 MP4 + HLS 点播素材
./benchmarks/ios/scripts/gen-fixtures.sh

# 3. 启动可控延迟与限速的本地测试源站
cargo run --release -p streamcache-cli -- bench-origin \
  --dir ./benchmarks/ios/fixtures \
  --port 9000 \
  --latency-ms 100 \
  --throttle-kbps 8000

# 4. （可选）拉取 KTVHTTPCache 并封装为本地 SPM 用于三方对比
./benchmarks/ios/scripts/fetch-ktvhttpcache-spm.sh
```

5. 在 Xcode 中新建 iOS App（SwiftUI），将源码替换为 `benchmarks/ios/StreamCacheBench/*.swift`，并添加：
   - 本地 Swift Package：`bindings/ios/StreamCacheKit`
   - *（可选）* 本地 Swift Package：`benchmarks/ios/Vendor/KTVHTTPCache`
   - 在 `Info.plist` 中开启 `App Transport Security Settings → Allow Local Networking = YES`
6. 在 iOS 模拟器（或真机，源站地址填 Mac 局域网 IP）运行并点击 **开始一键对比跑分 (ABBA)**。
7. 将控制台 `=== BENCHMARK_JSON_START ===` 到 `=== BENCHMARK_JSON_END ===` 之间的内容保存为 `benchmark_results.json`，运行汇总脚本：

```bash
python3 ./benchmarks/ios/scripts/aggregate.py benchmark_results.json
```
