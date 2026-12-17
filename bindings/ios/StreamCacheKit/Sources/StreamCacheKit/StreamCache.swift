import Foundation
#if canImport(UIKit)
import UIKit
#endif

/// High-level Swift facade for `streamcache-rs`, delegating local HTTP proxy,
/// range caching, HLS rewriting, and LRU eviction to Rust.
public final class StreamCache {
    public static let shared = StreamCache()

    private let lock = NSLock()
    private var core: StreamCacheEngine?
    private var transport: URLSessionTransport?

    public init() {}

    /// Configure and initialize the underlying Rust engine and `URLSession` transport.
    public func configure(
        cacheDirectory: URL? = nil,
        maxCacheBytes: UInt64 = 500 * 1024 * 1024,
        bindHost: BindHostFfi = .localhost,
        port: UInt16 = 0,
        sessionConfiguration: URLSessionConfiguration = .default
    ) throws {
        let dir = cacheDirectory ?? FileManager.default
            .urls(for: .cachesDirectory, in: .userDomainMask)[0]
            .appendingPathComponent("StreamCacheKit", isDirectory: true)

        try FileManager.default.createDirectory(at: dir, withIntermediateDirectories: true)

        let cfg = StreamCacheConfig(
            cacheDir: dir.path,
            bindHost: bindHost,
            port: port,
            maxCacheBytes: maxCacheBytes,
            downloadTimeoutMs: 30_000,
            passthroughUnaccepted: false,
            cacheVodPlaylists: true,
            cacheLivePlaylists: false,
            hlsPreloadConcurrency: 2,
            sessionToken: nil,
            extraRequestHeaders: [:]
        )

        let instance = try StreamCacheEngine(config: cfg)
        let adapter = URLSessionTransport(cache: instance, configuration: sessionConfiguration)
        instance.setTransport(transport: adapter)

        lock.lock()
        self.core = instance
        self.transport = adapter
        lock.unlock()

        #if canImport(UIKit)
        NotificationCenter.default.addObserver(
            forName: UIApplication.didEnterBackgroundNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            try? self?.core?.onBackground()
        }
        NotificationCenter.default.addObserver(
            forName: UIApplication.willEnterForegroundNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            self?.core?.onForeground()
        }
        NotificationCenter.default.addObserver(
            forName: UIApplication.willTerminateNotification,
            object: nil,
            queue: nil
        ) { [weak self] _ in
            try? self?.core?.flushMetadata()
        }
        #endif
    }

    /// Start the local HTTP proxy server (configures defaults automatically if needed).
    @discardableResult
    public func startProxy() throws -> ProxyInfoFfi {
        if core == nil {
            try configure()
        }
        guard let core else {
            throw NSError(domain: "StreamCacheKit", code: -1, userInfo: [NSLocalizedDescriptionKey: "Engine not initialized"])
        }
        return try core.startProxy()
    }

    public func stopProxy() {
        core?.stopProxy()
    }

    public var isRunning: Bool {
        core?.isRunning() ?? false
    }

    /// Convert an original HTTP(S) media or HLS `.m3u8` URL into a local proxy URL for `AVPlayer`.
    public func proxyURL(withOriginalURL originalURL: URL) throws -> URL {
        guard let core else {
            throw NSError(domain: "StreamCacheKit", code: -1, userInfo: [NSLocalizedDescriptionKey: "Proxy not started"])
        }
        let str = try core.proxyUrl(originalUrl: originalURL.absoluteString)
        guard let url = URL(string: str) else {
            throw NSError(domain: "StreamCacheKit", code: -2, userInfo: [NSLocalizedDescriptionKey: "Invalid proxy URL"])
        }
        return url
    }

    public func preload(url: URL, headers: [String: String] = [:], start: UInt64? = nil, end: UInt64? = nil) throws -> LoaderHandleFfi {
        guard let core else {
            throw NSError(domain: "StreamCacheKit", code: -1, userInfo: [NSLocalizedDescriptionKey: "Engine not initialized"])
        }
        return try core.preload(url: url.absoluteString, headers: headers, start: start, end: end)
    }

    public func preloadHLS(url: URL, headers: [String: String] = [:]) throws -> LoaderHandleFfi {
        guard let core else {
            throw NSError(domain: "StreamCacheKit", code: -1, userInfo: [NSLocalizedDescriptionKey: "Engine not initialized"])
        }
        return try core.preloadHls(url: url.absoluteString, headers: headers)
    }

    public func cacheItem(for url: URL) throws -> CacheItemFfi? {
        try core?.cacheItem(url: url.absoluteString)
    }

    public func totalCacheBytes() -> UInt64 {
        core?.totalCacheBytes() ?? 0
    }

    public func setMaxCacheSize(_ bytes: UInt64) throws {
        try core?.setMaxCacheBytes(bytes: bytes)
    }

    public func deleteCache(for url: URL) throws {
        try core?.deleteCache(url: url.absoluteString)
    }

    public func deleteAllCache() throws {
        try core?.deleteAllCaches()
    }
}
