import AVFoundation
import Foundation
import StreamCacheKit

/// Common benchmark interface shared by `RustEngine`, `LegacyEngine` (CocoaPods
/// ChangbaDevs/KTVHTTPCache), and `DirectEngine` (uncached AVPlayer baseline).
public protocol CacheEngineProtocol {
    var name: String { get }
    func start() throws
    func stop()
    func proxyURL(for originalURL: URL) throws -> URL
    func preload(url: URL) throws
    func resetCache() throws
    func cacheBytes() -> UInt64
}

/// Rust-backed engine using `StreamCacheKit` + `URLSessionTransport`.
public final class RustCacheEngine: CacheEngineProtocol {
    public let name = "streamcache-rs"
    private let cache = StreamCache()

    public init() {}

    public func start() throws {
        try cache.configure(maxCacheBytes: 500 * 1024 * 1024)
        _ = try cache.startProxy()
    }

    public func stop() {
        cache.stopProxy()
    }

    public func proxyURL(for originalURL: URL) throws -> URL {
        try cache.proxyURL(withOriginalURL: originalURL)
    }

    public func preload(url: URL) throws {
        let handle = try cache.preload(url: url)
        try handle.wait()
    }

    public func resetCache() throws {
        try cache.deleteAllCache()
    }

    public func cacheBytes() -> UInt64 {
        cache.totalCacheBytes()
    }
}

/// Direct uncached baseline for comparing TTFB and throughput overhead.
public final class DirectEngine: CacheEngineProtocol {
    public let name = "direct-avplayer"
    public init() {}
    public func start() throws {}
    public func stop() {}
    public func proxyURL(for originalURL: URL) throws -> URL { originalURL }
    public func preload(url: URL) throws {}
    public func resetCache() throws {}
    public func cacheBytes() -> UInt64 { 0 }
}
