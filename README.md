# streamcache-rs

**English** | [简体中文](README.zh-CN.md)

[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license--open-source-compliance)

A modern, clean-room Rust rewrite of local HTTP media caching (inspired by KTVHTTPCache) with Range/HLS caching and iOS/Android UniFFI SDKs.

---

## Architecture

```text
Player (AVPlayer / Media3 ExoPlayer / VLC / curl)
   │  GET http://127.0.0.1:<port>/v1/<session_token>/<b64url(origin_url)>/<filename.ext>
   │  Range: bytes=...
   ▼
streamcache-proxy (tokio + hyper 1.x)
   ├─ Route & session-token validation (not an open proxy)
   ├─ HLS (.m3u8/.m3u) → fetch/cache VOD playlist → rewrite all child URIs → 200 OK
   └─ Progressive / TS / fMP4 → streamcache-engine (Reader + SourceManager)
                                   ├─ streamcache-cache: sparse <offset>.seg files, atomic JSON meta, LRU
                                   ├─ streamcache-core:  RangeSet algebra, File/Network source planner
                                   └─ Pluggable Transport trait:
                                        ├─ iOS:     URLSessionTransport (via UniFFI)
                                        ├─ Android: OkHttpTransport (via UniFFI)
                                        └─ CLI/Dev: streamcache-transport-http (reqwest)
```

### Workspace Crates

| Crate | Purpose |
|---|---|
| `streamcache-core` | Pure logic: `ByteRange`, `RangeSet`, `SourcePlan`, proxy routing, HLS parser/rewriter, `Transport` trait, `Config`, `StreamCacheError`. Zero HTTP server or platform dependencies. |
| `streamcache-cache` | Sparse `<offset>.seg` disk storage (`pwrite`/`pread`), unique temp-file write leases, disjoint overlap splitting, generation-based debounced metadata persistence, crash recovery, LRU eviction, optional `complete.data` assembly. |
| `streamcache-downloader` | Single-flight `DownloadCoordinator`, byte-accounted `FlowGate` backpressure, unified upstream response validation, per-chunk idle timeout, and background prefetch-to-disk. |
| `streamcache-engine` | `CacheEngine`, sequential `Reader` state machine, `HlsService` (redirect `final_url`, live TTL), and `JoinSet`-based progressive & HLS VOD preloading. |
| `streamcache-proxy` | Local `tokio` + `hyper 1.x` HTTP/1.1 proxy with deferred response headers, hop-by-hop filtering, streaming `Body`, and cancel-on-drop. |
| `streamcache-uniffi` | UniFFI facade (`StreamCacheEngine`, `TransportCallback`, `LoaderHandleFfi`) with `catch_unwind` FFI safety. |
| `streamcache-transport-http` | Optional `reqwest` `Transport` for CLI, desktop, and integration tests. |
| `streamcache-cli` | Local proxy runner, URL generator, cache inspector, HLS rewriter, and `bench-origin` test server. |

---

## Use Cases

### Where `streamcache-rs` Shines

1. **iOS `AVPlayer` Progressive & HLS Disk Caching**
   - `AVPlayer` does not provide a built-in sparse disk cache (and `AVAssetResourceLoaderDelegate` has severe limitations with HLS and standard HTTP schemes). Running a local HTTP caching proxy with `URLSessionTransport` preserves Apple ATS, system proxies, TLS trust chains, and HTTP/3 while giving full Range caching, instant seek hits, and offline playback after preload.
2. **Cross-Platform iOS + Android Unified Media Caching**
   - Teams maintaining both iOS (`AVPlayer`) and Android (`Media3/ExoPlayer`) apps can share a single Rust caching engine, identical LRU eviction rules, unified HLS VOD preload queues, and deterministic cache inspection APIs across both platforms.
3. **Modernizing Legacy Objective-C `KTVHTTPCache`**
   - Replaces unmaintained `CocoaHTTPServer` + `GCDAsyncSocket` internals with memory-safe Rust (`tokio` + `hyper 1.x`), bounded backpressure, crash recovery, and property/fuzz-tested range algebra.
4. **Offline / Weak-Network Preloading**
   - Preload the opening range of feed videos (`preload(url, start=0, end=2MiB)`) or full VOD HLS streams (`preload_hls`) so playback starts instantaneously with zero origin requests on cache hit.
5. **LAN / AirPlay Playback with Token Protection**
   - Supports optional `BindHost::Lan` (`0.0.0.0`) with a per-session 128-bit token (`/v1/<token>/...`), rejecting unauthorized LAN requests with `403 Forbidden`.
6. **Desktop / CLI Media Caching & Testing**
   - Run `streamcache-cli serve` locally in front of VLC, mpv, or `ffplay`, or use `streamcache-cli bench-origin` for deterministic Range/HLS/latency regression testing.

### When NOT to Use This Repository

- **Android-only apps with simple progressive caching**: AndroidX Media3 (`ExoPlayer`) already ships a mature `SimpleCache` that avoids local HTTP proxy overhead and JNI binary size.
- **DRM-protected streams (FairPlay / Widevine)**: v1 explicitly does not decrypt DRM or proxy DRM license exchanges.
- **Live HLS playlist caching**: Live playlists (without `#EXT-X-ENDLIST`) are fetched fresh by default; only VOD playlists and media segments are cached.
- **Apps with ultra-tight binary size budgets** where adding a few MB of Rust static/shared libraries is unacceptable.

---

## Quick Start (CLI)

```bash
# 1. Build and run tests
cargo test --workspace

# 2. Start a local benchmark origin serving a media directory
cargo run -p streamcache-cli -- bench-origin --dir ./fixtures --port 9000 --latency-ms 50

# 3. Start the local caching proxy in another terminal
cargo run -p streamcache-cli -- serve --port 8080 --token devtoken --cache-dir /tmp/streamcache-cache

# 4. Generate a proxy URL and stream it (first request caches, second hits disk with 0 origin traffic)
PROXY_URL=$(cargo run -p streamcache-cli -- proxy-url --base http://127.0.0.1:8080 --token devtoken http://127.0.0.1:9000/sample.mp4)
curl -i -H "Range: bytes=0-1023" "$PROXY_URL"

# 5. Inspect or clean cache
cargo run -p streamcache-cli -- --cache-dir /tmp/streamcache-cache cache list
cargo run -p streamcache-cli -- --cache-dir /tmp/streamcache-cache cache delete-all
```

---

## Mobile Integration

### iOS (Swift + `AVPlayer`)

Build the XCFramework and Swift bindings:

```bash
./scripts/build-ios-xcframework.sh
```

Usage with `StreamCacheKit` (`bindings/ios/StreamCacheKit`):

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

### Android (Kotlin + Media3 / ExoPlayer)

Build JNI `.so` libraries (with Android 15+ 16KB page-size alignment) and Kotlin bindings:

```bash
./scripts/build-android-aar.sh
```

Usage with `streamcache-kit` (`bindings/android/streamcache-kit`):

```kotlin
StreamCache.configure(cacheDir = File(cacheDir, "streamcache"), maxCacheBytes = 500L * 1024 * 1024)
StreamCache.startProxy()

val proxyUrl = StreamCache.proxyUrl("https://cdn.example.com/video.mp4")
exoPlayer.setMediaItem(MediaItem.fromUri(proxyUrl))
exoPlayer.prepare()
exoPlayer.play()
```

---

## Benchmarks (iOS `AVPlayer`)

Three-way comparison against [ChangbaDevs/KTVHTTPCache](https://github.com/ChangbaDevs/KTVHTTPCache) and uncached native `AVPlayer` on iOS Simulator against a throttled local `streamcache-cli bench-origin` (3-round ABBA ordering, all runs passed):

| Scenario | Metric (Median) | `streamcache-rs` | `KTVHTTPCache` | Direct `AVPlayer` | Takeaway |
|---|---|---:|---:|---:|---|
| **`cold-mp4-15mb`** | TTFB / Seek | **410 ms / 1020 ms** | 424 ms / 1668 ms | 336 ms / 1558 ms | Cold seek **38.8% faster** than `KTVHTTPCache` & **34.5% faster** than direct |
| **`rapid-seek-mp4`** *(6x cold scrub)* | Avg Seek | **967 ms** | 1354 ms | 1270 ms | **28.6% faster** than `KTVHTTPCache` & **23.9% faster** than direct |
| **`warm-hls-vod`** | TTFB / Seek | **114 ms / 97 ms** | 109 ms / 109 ms | 1301 ms / 4986 ms | **11.4x** faster startup & **51.4x** faster seek vs. direct |
| **`preload-hls-vod`** | TTFB / Seek | **107 ms / 116 ms** | 1299 ms / 4523 ms | 1291 ms / 4964 ms | **12.2x** faster startup & **39.1x** faster seek (`KTVHTTPCache` lacks HLS preload) |
| **`concurrent-same-url`** *(3×2 MiB)* | Disk / Origin Traffic | **2.00 MiB (1×)** | 6.00 MiB (3×) | 0 / 6.00 MiB (3×) | Single-flight saves **66.7%** origin bandwidth & duplicate disk writes |

**Key Takeaways:**
- **Faster cold & rapid seeking**: 512 KiB minimum fetch window alignment + covering-flight coalescing eliminates serial 64 KiB round-trips, outperforming both `KTVHTTPCache` and direct `AVPlayer` on cold/rapid MP4 seek.
- **Native HLS VOD preload & predictive prefetch**: One-call `preloadHLS(url:)` delivers **11.4x** faster startup and **38.4x** faster seek compared to `KTVHTTPCache`.
- **Single-flight deduplication**: Concurrent requests for the same URL coalesce into a single upstream download, avoiding `KTVHTTPCache`'s 3× duplicate CDN traffic and 3× duplicate disk writes.
- **Lower steady-state memory**: Lower peak `phys_footprint` than `KTVHTTPCache` across all Run 3 steady-state scenarios (`104.8–112.6 MiB` vs. `111.3–119.1 MiB`).

---

## Configuration Reference

| Option | Default | Description |
|---|---|---|
| `bind_host` | `Localhost` (`127.0.0.1`) | Set to `Lan` (`0.0.0.0`) for AirPlay / LAN devices (requires iOS `NSLocalNetworkUsageDescription`). |
| `port` | `0` | Listening port (`0` = OS-assigned ephemeral port). |
| `cache_dir` | required | Root directory for `units/`, `tmp/`, and segment files. |
| `max_cache_bytes` | `500 MiB` | Maximum total cached bytes; triggers LRU eviction of idle units when exceeded. |
| `download_timeout_ms` | `30_000` | Upstream response/download timeout in milliseconds. |
| `passthrough_unaccepted` | `false` | If `false`, rejects non-whitelisted `Content-Type` with `502`; if `true`, streams without caching. |
| `max_prefetch_network_sources` | `1` | Number of subsequent uncached gaps prefetched per `Reader`. |
| `stream_buffer_high_water` | `2 MiB` | Per-reader backpressure threshold triggering `FlowControl::Pause`. |
| `hls.cache_vod_playlists` | `true` | Cache VOD `.m3u8` playlists (`#EXT-X-ENDLIST` present) and Master playlists. |
| `hls.cache_live_playlists` | `false` | Never cache live playlists by default. |
| `hls.preload_concurrency` | `2` | Concurrent segment download workers during `preload_hls`. |

---

## Known Limitations

- **Platform `Transport` adapter required in production**: Do not replace `URLSession` / `OkHttp` with `streamcache-transport-http` in mobile production apps if you rely on OS ATS, system proxies, corporate CAs, or iOS background task assertions.
- **No DRM support**: FairPlay / Widevine license proxying and encrypted key management are out of scope for v1.
- **No background OS download manager**: iOS `URLSessionConfiguration.background` and Android `WorkManager` orchestration remain the host app's responsibility.
- **Protocol details**: See [docs/PROTOCOL.md](docs/PROTOCOL.md).

---

## License & Open-Source Compliance

This project is dual-licensed under your choice of:

- **MIT License** ([LICENSE-MIT](LICENSE-MIT))
- **Apache License, Version 2.0** ([LICENSE-APACHE](LICENSE-APACHE))

### Clean-Room & Third-Party License Notes

1. **Clean-Room Reimplementation**: `streamcache-rs` is an independent Rust reimplementation inspired by the high-level architecture and public caching semantics of [ChangbaDevs/KTVHTTPCache](https://github.com/ChangbaDevs/KTVHTTPCache) (MIT License). **Zero source code** from `KTVHTTPCache`, `CocoaHTTPServer`, or `CocoaAsyncSocket` has been copied into this repository.
2. **Permissive Rust Core Dependencies**: All core crates (`tokio`, `hyper`, `serde`, `bytes`, `url`, `sha2`, `base64`, `parking_lot`, `thiserror`, `tracing`, `reqwest`, `clap`) use permissive licenses (`MIT` / `Apache-2.0` / `BSD-3-Clause` / `ISC`).
3. **UniFFI (`MPL-2.0`) Compliance**: `streamcache-uniffi` depends on Mozilla's `uniffi` crate, which is licensed under **MPL-2.0** (file-level weak copyleft):
   - Linking unmodified `uniffi` in an MIT/Apache-2.0 or proprietary mobile app is permitted without re-licensing your own source code.
   - Any modifications made directly to `uniffi`'s own files must remain under MPL-2.0.
   - When distributing compiled binaries (`StreamCacheCore.xcframework`, Android `.aar`/`.so`), retain the [NOTICE](NOTICE) file and MPL-2.0 attribution for `uniffi`.
