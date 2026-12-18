# streamcache-rs

[English](README.md) | **简体中文**

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#开源协议与合规说明)

灵感源自 KTVHTTPCache 的现代 Rust 洁净室重写：本地 HTTP 媒体代理、Range/HLS 分片缓存与 iOS/Android UniFFI SDK。

---

## 架构概览

```text
播放器 (AVPlayer / Media3 ExoPlayer / VLC / curl)
   │  GET http://127.0.0.1:<port>/v1/<session_token>/<b64url(origin_url)>/<filename.ext>
   │  Range: bytes=...
   ▼
streamcache-proxy (tokio + hyper 1.x)
   ├─ 路由与会话 Token 校验（非开放代理）
   ├─ HLS (.m3u8/.m3u) → 拉取/缓存点播清单 → 改写所有子 URI 为代理 URL → 200 OK
   └─ 普通音视频 / TS / fMP4 → streamcache-engine (Reader + SourceManager)
                                 ├─ streamcache-cache: 稀疏 <offset>.seg 文件、原子 JSON 元数据、LRU 淘汰
                                 ├─ streamcache-core:  RangeSet 区间代数、File/Network 源规划器
                                 └─ 可插拔 Transport trait:
                                      ├─ iOS:     URLSessionTransport（经 UniFFI 注入）
                                      ├─ Android: OkHttpTransport（经 UniFFI 注入）
                                      └─ CLI/测试: streamcache-transport-http (reqwest)
```

### Workspace Crate 分层

| Crate | 职责 |
|---|---|
| `streamcache-core` | 纯逻辑核心：`ByteRange`、`RangeSet`、`SourcePlan`、代理路由编码、HLS 解析/改写、`Transport` trait、`Config`、`StreamCacheError`；零 HTTP Server 与平台依赖。 |
| `streamcache-cache` | 稀疏 `<offset>.seg` 分片落盘（`pwrite`/`pread`）、唯一临时文件写租约、零拷贝重叠区间拆分、基于 generation 的去抖元数据持久化、崩溃恢复与 LRU 淘汰。 |
| `streamcache-downloader` | 单一下载协调层 `DownloadCoordinator`（single-flight）、真实字节计费 `FlowGate` 背压、统一上游响应校验、分块 idle 超时与后台落盘预取。 |
| `streamcache-engine` | `CacheEngine` 门面、纯状态机 `Reader`、`HlsService`（重定向 `final_url` 与直播 TTL）、基于 `JoinSet` 的结构化预加载。 |
| `streamcache-proxy` | 基于 `tokio` + `hyper 1.x` 的本地 HTTP/1.1 代理：延迟响应头、hop-by-hop 头过滤、流式 `Body`、客户端断开即取消上游。 |
| `streamcache-uniffi` | UniFFI 跨语言门面（`StreamCacheEngine`、`TransportCallback`、`LoaderHandleFfi`），入口 `catch_unwind` 防止 panic 跨 FFI。 |
| `streamcache-transport-http` | 可选 `reqwest` `Transport`，用于 CLI、桌面端与集成测试。 |
| `streamcache-cli` | 命令行工具：启动本地代理、生成代理 URL、缓存检查/清理、HLS 改写测试、`bench-origin` 压测源站。 |

---

## 使用场景

### 高价值适用场景

1. **iOS `AVPlayer` 渐进式视频 / 音频与 HLS 磁盘缓存**
   - `AVPlayer` 原生不提供好用的稀疏分片磁盘缓存（`AVAssetResourceLoaderDelegate` 对标准 HTTP 与 HLS 限制较多）。通过本地代理 + `URLSessionTransport`，既能完整保留系统 ATS、系统代理、证书链与 HTTP/3，又能实现边播边存、任意 Seek 命中缓存与离线播放。
2. **iOS + Android 跨端统一缓存与预加载引擎**
   - 同时维护 iOS（`AVPlayer`）和 Android（`Media3/ExoPlayer`）的音视频团队，可共用同一套 Rust 缓存核心、一致的 LRU 淘汰策略、统一的 HLS VOD 预加载队列与缓存查询接口。
3. **替代老旧的 Objective-C 版 `KTVHTTPCache`**
   - 用内存安全的 Rust（`tokio` + `hyper 1.x`）替换长期未维护的 `CocoaHTTPServer` + `GCDAsyncSocket`，获得有界背压、崩溃恢复以及基于属性测试与模糊测试验证的 Range 拼接正确性。
4. **短视频 / 音频 Feed 首帧预加载与弱网优化**
   - 通过 `preload(url, start=0, end=2MiB)` 预热首段字节，或通过 `preload_hls` 预热整条 VOD 流，播放时直接命中磁盘（零回源请求）。
5. **AirPlay / 局域网投屏（带 Token 安全保护）**
   - 支持 `BindHost::Lan`（`0.0.0.0`）监听，配合每会话 128-bit 随机 Token（`/v1/<token>/...`），拒绝未授权局域网请求（返回 `403`）。
6. **桌面端 / CLI 调试与性能基准测试**
   - 直接用 `streamcache-cli serve` 配合 VLC / mpv / `ffplay` 调试，或用 `streamcache-cli bench-origin` 搭建可控延迟与 Range 的本地压测源站。

### 不建议使用的场景

- **纯 Android 单端且无跨端统一需求**：AndroidX Media3（`ExoPlayer`）内置的 `SimpleCache` 已非常成熟，无需额外引入本地 HTTP 代理与 JNI 体积。
- **DRM 加密内容（FairPlay / Widevine）**：v1 明确不做 DRM 解密与 License 代理。
- **HLS 直播播放列表缓存**：直播流（无 `#EXT-X-ENDLIST`）默认每次回源拉取最新清单，不缓存播放列表本身。
- **对包体积极度敏感的超轻量 App**：引入 Rust 静态/动态库会增加数 MB 产物体积。

---

## 快速开始（CLI）

```bash
# 1. 编译并运行全部单测与集成测试
cargo test --workspace

# 2. 启动本地测试源站（支持 Range、HLS、延迟模拟）
cargo run -p streamcache-cli -- bench-origin --dir ./fixtures --port 9000 --latency-ms 50

# 3. 另起终端启动本地缓存代理
cargo run -p streamcache-cli -- serve --port 8080 --token devtoken --cache-dir /tmp/streamcache-cache

# 4. 生成代理 URL 并请求（首次回源并落盘，第二次同范围零回源）
PROXY_URL=$(cargo run -p streamcache-cli -- proxy-url --base http://127.0.0.1:8080 --token devtoken http://127.0.0.1:9000/sample.mp4)
curl -i -H "Range: bytes=0-1023" "$PROXY_URL"

# 5. 查看或清理磁盘缓存
cargo run -p streamcache-cli -- --cache-dir /tmp/streamcache-cache cache list
cargo run -p streamcache-cli -- --cache-dir /tmp/streamcache-cache cache delete-all
```

---

## 移动端接入

### iOS（Swift + `AVPlayer`）

构建 `StreamCacheCore.xcframework` 与 Swift 绑定：

```bash
./scripts/build-ios-xcframework.sh
```

在 App 中引入 `bindings/ios/StreamCacheKit`：

```swift
import AVFoundation
import StreamCacheKit

try StreamCache.shared.configure(maxCacheBytes: 500 * 1024 * 1024)
try StreamCache.shared.startProxy()

let originalURL = URL(string: "https://cdn.example.com/hls/master.m3u8")!
let proxyURL = try StreamCache.shared.proxyURL(withOriginalURL: originalURL)
let player = AVPlayer(url: proxyURL)
player.play()
```

### Android（Kotlin + Media3 / ExoPlayer）

构建支持 Android 15+ 16KB 页对齐的 JNI `.so` 与 Kotlin 绑定：

```bash
./scripts/build-android-aar.sh
```

在 App 中引入 `bindings/android/streamcache-kit`：

```kotlin
StreamCache.configure(cacheDir = File(cacheDir, "streamcache"), maxCacheBytes = 500L * 1024 * 1024)
StreamCache.startProxy()

val proxyUrl = StreamCache.proxyUrl("https://cdn.example.com/video.mp4")
exoPlayer.setMediaItem(MediaItem.fromUri(proxyUrl))
exoPlayer.prepare()
exoPlayer.play()
```

---

## 性能对比（iOS `AVPlayer`）

在 iOS 模拟器上，针对限速本地源站 `streamcache-cli bench-origin`，对 `streamcache-rs`、[ChangbaDevs/KTVHTTPCache](https://github.com/ChangbaDevs/KTVHTTPCache) 与原生直连 `AVPlayer` 进行 3 轮 ABBA 交替对比测试（63/63 全通过，关键场景中位数）：

| 场景 | 指标（中位数） | `streamcache-rs` | `KTVHTTPCache` | 原生 `AVPlayer` | 结论 |
|---|---|---:|---:|---:|---|
| **`cold-mp4-15mb`** | TTFB / Seek | **417 ms / 1258 ms** | 418 ms / 1638 ms | 336 ms / 1562 ms | 冷 Seek 比 `KTVHTTPCache` 快 **23.2%**，反超直连 **19.5%** |
| **`rapid-seek-mp4`** *(6 次冷拖动)* | Seek 均值 | **949 ms** | 1280 ms | 1266 ms | 比 `KTVHTTPCache` 快 **25.9%**，反超直连 **25.1%** |
| **`warm-mp4-15mb`** | TTFB | **63 ms** | 77 ms | 317 ms | 比 `KTVHTTPCache` 快 **17.9%**，比直连快 **5.0x** |
| **`warm-hls-vod`** | TTFB / Seek | **112 ms / 100 ms** | 124 ms / 110 ms | 1292 ms / 4981 ms | 比 `KTVHTTPCache` 快 **9.8% / 8.8%**，Seek 比直连快 **49.7x** |
| **`preload-hls-vod`** | TTFB / Seek | **111 ms / 120 ms** | 1314 ms / 4532 ms | 1291 ms / 4984 ms | 起播快 **11.9x**、Seek 快 **37.7x**（`KTVHTTPCache` 无 HLS 预加载） |
| **`concurrent-same-url`** *(3×2 MiB)* | 落盘 / 回源量 | **2.00 MiB (1×)** | 6.00 MiB (3×) | 0 / 6.00 MiB (3×) | Single-flight 省掉 **66.7%** 回源带宽与重复写盘 |

**核心亮点：**
- **冷 Seek 与高频拖动反超直连**：通过 512 KiB 最小拉取窗口对齐 + 在途写文件直读，消除 `AVPlayer` 串行 64 KiB 碎请求 RTT，冷 Seek 与高频拖动比 `KTVHTTPCache` 快 **23%–26%**，`cold + warm` MP4 总 Seek 耗时 3/3 轮全胜。
- **原生 HLS VOD 预加载与热播优势**：一行 `preloadHLS(url:)` 即可实现 **11.9x** 起播与 **37.7x** Seek 加速；热播 HLS 的 TTFB 与 Seek 也全面领先 `KTVHTTPCache`。
- **Single-flight 请求去重**：多路并发同 URL 自动合并为 1 次上游拉取，避免 `KTVHTTPCache` 3 倍重复回源与 3 倍重复写盘。
- **更低稳态内存**：Run 3 稳态峰值内存 6/7 场景低于 `KTVHTTPCache`（`93.8–110.5 MiB` vs `95.7–112.9 MiB`）。
- **本地复现**：完整的 iOS 对比测试工程源码、素材生成与统计脚本位于 [benchmarks/ios/](benchmarks/ios/README.zh-CN.md)。

---

## 核心配置项

| 配置项 | 默认值 | 说明 |
|---|---|---|
| `bind_host` | `Localhost` (`127.0.0.1`) | 设为 `Lan` (`0.0.0.0`) 可支持 AirPlay（iOS 需配置 `NSLocalNetworkUsageDescription`）。 |
| `port` | `0` | 监听端口（`0` 表示由系统分配可用端口）。 |
| `cache_dir` | 必填 | 缓存根目录（包含 `units/`、`tmp/` 与分片文件）。 |
| `max_cache_bytes` | `500 MiB` | 最大缓存容量上限，超出后按 LRU 自动淘汰空闲 Unit。 |
| `download_timeout_ms` | `30_000` | 上游请求超时时间（毫秒）。 |
| `passthrough_unaccepted` | `false` | `false` 时拒绝非白名单 `Content-Type`（返回 `502`）；`true` 时不缓存直接透传。 |
| `max_prefetch_network_sources` | `1` | 每个 `Reader` 提前预取的后续未缓存网络缺口数量。 |
| `stream_buffer_high_water` | `2 MiB` | 单个 `Reader` 的流式背压水位，超过时向 `Transport` 返回 `FlowControl::Pause`。 |
| `hls.cache_vod_playlists` | `true` | 缓存点播 `.m3u8`（含 `#EXT-X-ENDLIST`）及 Master 清单。 |
| `hls.cache_live_playlists` | `false` | 默认不缓存直播播放列表。 |
| `hls.preload_concurrency` | `2` | `preload_hls` 下载分片的并发度。 |

---

## 已知限制

- **移动端生产环境需注入平台 `Transport`**：iOS 应使用 `URLSessionTransport`，Android 应使用 `OkHttpTransport`，不建议在移动端生产环境直接用 `streamcache-transport-http`。
- **不支持 DRM**：v1 不处理 FairPlay / Widevine 解密或 License 代理。
- **不托管系统后台下载**：iOS `URLSessionConfiguration.background` 与 Android `WorkManager` 由宿主 App 自行编排。
- **协议与路由细节**：见 [docs/PROTOCOL.md](docs/PROTOCOL.md)。

---

## 开源协议与合规说明

本仓库采用 Rust 社区标准的双许可协议，你可任选其一使用：

- **MIT License**（[LICENSE-MIT](LICENSE-MIT)）
- **Apache License, Version 2.0**（[LICENSE-APACHE](LICENSE-APACHE)）

### 洁净室实现与第三方依赖合规提示

1. **洁净室重写声明**：`streamcache-rs` 在架构设计与公开缓存语义上参考了 [ChangbaDevs/KTVHTTPCache](https://github.com/ChangbaDevs/KTVHTTPCache)（MIT 协议），但**未复制任何**原版 `KTVHTTPCache`、`CocoaHTTPServer` 或 `CocoaAsyncSocket` 的源码或头文件。
2. **宽松协议的 Rust 核心依赖**：`tokio`、`hyper`、`serde`、`bytes`、`url`、`sha2`、`base64`、`parking_lot`、`thiserror`、`tracing`、`reqwest`、`clap` 均为宽松开源协议（MIT / Apache-2.0 / BSD-3-Clause / ISC），可安全用于商业闭源 App。
3. **UniFFI（`MPL-2.0`）合规注意**：`streamcache-uniffi` 依赖 Mozilla 的 `uniffi`（**MPL-2.0** 文件级弱传染协议）：
   - 未修改 `uniffi` 源码直接作为依赖链接到 MIT/Apache-2.0 或闭源商业 App 中是完全允许的，**不会传染你自己的业务代码**。
   - 若直接修改了 `uniffi` 自身的文件，则对这些修改文件需保持 MPL-2.0 开源。
   - 分发编译产物（`StreamCacheCore.xcframework` / Android `.aar` / `.so`）时，请一并附带本仓库的 [NOTICE](NOTICE) 文件及 `uniffi` 的 MPL-2.0 版权声明。
