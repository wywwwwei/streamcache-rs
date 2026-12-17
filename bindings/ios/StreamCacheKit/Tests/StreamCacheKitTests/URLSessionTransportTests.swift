import XCTest
@testable import StreamCacheKit

final class URLSessionTransportTests: XCTestCase {
    func testProxyLifecycleAndUrlGeneration() throws {
        let tmp = FileManager.default.temporaryDirectory
            .appendingPathComponent("streamcache-test-\(UUID().uuidString)", isDirectory: true)
        defer { try? FileManager.default.removeItem(at: tmp) }

        let cache = StreamCache()
        try cache.configure(cacheDirectory: tmp, maxCacheBytes: 10 * 1024 * 1024)
        let info = try cache.startProxy()
        XCTAssertTrue(cache.isRunning)
        XCTAssertTrue(info.baseUrl.hasPrefix("http://127.0.0.1:"))

        let original = URL(string: "https://example.com/media/sample.mp4")!
        let proxied = try cache.proxyURL(withOriginalURL: original)
        XCTAssertEqual(proxied.lastPathComponent, "sample.mp4")

        cache.stopProxy()
        XCTAssertFalse(cache.isRunning)
    }
}
