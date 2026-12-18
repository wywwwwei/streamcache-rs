import Foundation
import os.log
#if canImport(UIKit)
import UIKit
#endif

/// `URLSession`-backed `TransportCallback` implementation for iOS and macOS.
///
/// Implements epoch-based Pause/Resume (eliminating lost wakeups when `resumeRequest`
/// races with `didReceive data -> .pause`), honors `followRedirects`, and guarantees
/// exactly-once `transportOnComplete` delivery including on cancel and non-HTTP responses.
public final class URLSessionTransport: NSObject, TransportCallback, @unchecked Sendable {
    private let lock = NSLock()
    private let enableDebugLogging: Bool
    private let logger = Logger(subsystem: "com.streamcache.kit", category: "URLSessionTransport")
    private weak var cache: StreamCacheEngine?
    private var session: URLSession!
    private var tasksByRequestId: [UInt64: URLSessionDataTask] = [:]
    private var requestIdByTaskId: [Int: UInt64] = [:]
    private var followRedirectsByTaskId: [Int: Bool] = [:]
    private var pausedRequestIds: Set<UInt64> = []
    private var resumeEpochByRequestId: [UInt64: UInt64] = [:]
    private var pendingChunksByRequestId: [UInt64: Data] = [:]
    private var flushedFirstChunkIds: Set<UInt64> = []
    private var lastFlushTimeByRequestId: [UInt64: CFAbsoluteTime] = [:]

    /// Coalesce steady-state `URLSession` chunks up to 64 KiB (or 8 ms) to cut FFI
    /// boundary crossings by 4-8x while keeping first-chunk TTFB latency at 0 ms.
    private static let coalesceThresholdBytes = 64 * 1024
    private static let coalesceMaxDelaySec: CFAbsoluteTime = 0.008

    #if canImport(UIKit)
    private var backgroundTaskId: UIBackgroundTaskIdentifier = .invalid
    #endif

    public init(
        cache: StreamCacheEngine,
        configuration: URLSessionConfiguration = .default,
        enableDebugLogging: Bool = false
    ) {
        self.cache = cache
        self.enableDebugLogging = enableDebugLogging
        super.init()
        let cfg = configuration.copy() as! URLSessionConfiguration
        cfg.requestCachePolicy = .reloadIgnoringLocalCacheData
        cfg.urlCache = nil
        cfg.httpMaximumConnectionsPerHost = max(cfg.httpMaximumConnectionsPerHost, 8)
        let queue = OperationQueue()
        queue.name = "com.streamcache.urlsession.delegate"
        queue.maxConcurrentOperationCount = 1
        self.session = URLSession(configuration: cfg, delegate: self, delegateQueue: queue)
    }

    /// Breaks the `URLSession` ↔ delegate retain cycle and cancels all active tasks.
    public func invalidate() {
        lock.lock()
        let tasks = Array(tasksByRequestId.values)
        tasksByRequestId.removeAll()
        requestIdByTaskId.removeAll()
        followRedirectsByTaskId.removeAll()
        pausedRequestIds.removeAll()
        resumeEpochByRequestId.removeAll()
        pendingChunksByRequestId.removeAll()
        flushedFirstChunkIds.removeAll()
        lastFlushTimeByRequestId.removeAll()
        lock.unlock()

        tasks.forEach { $0.cancel() }
        session.invalidateAndCancel()
        endBackgroundTaskIfNeeded()
    }

    // MARK: - TransportCallback

    public func startRequest(requestId: UInt64, request: UpstreamRequestFfi) {
        guard let url = URL(string: request.url) else {
            cache?.transportOnComplete(requestId: requestId, error: "invalid url: \(request.url)")
            return
        }

        var urlRequest = URLRequest(url: url)
        urlRequest.httpMethod = "GET"
        urlRequest.cachePolicy = .reloadIgnoringLocalCacheData
        urlRequest.timeoutInterval = max(1.0, Double(request.timeoutMs) / 1000.0)

        for (key, value) in request.headers {
            urlRequest.setValue(value, forHTTPHeaderField: key)
        }

        if let suffix = request.rangeSuffix {
            urlRequest.setValue("bytes=-\(suffix)", forHTTPHeaderField: "Range")
        } else if let start = request.rangeStart {
            if let end = request.rangeEnd {
                urlRequest.setValue("bytes=\(start)-\(end)", forHTTPHeaderField: "Range")
            } else {
                urlRequest.setValue("bytes=\(start)-", forHTTPHeaderField: "Range")
            }
        }

        let task = session.dataTask(with: urlRequest)
        lock.lock()
        tasksByRequestId[requestId] = task
        requestIdByTaskId[task.taskIdentifier] = requestId
        followRedirectsByTaskId[task.taskIdentifier] = request.followRedirects
        resumeEpochByRequestId[requestId] = 0
        let activeCount = tasksByRequestId.count
        lock.unlock()

        if activeCount == 1 {
            beginBackgroundTaskIfNeeded()
        }
        if enableDebugLogging {
            let rangeHdr = urlRequest.value(forHTTPHeaderField: "Range") ?? "full"
            logger.debug("startRequest id=\(requestId) range=\(rangeHdr, privacy: .public) url=\(request.url, privacy: .public)")
        }
        task.resume()
    }

    public func cancelRequest(requestId: UInt64) {
        // Keep `requestIdByTaskId` intact until `didCompleteWithError` fires so
        // `transportOnComplete("cancelled")` is guaranteed to be delivered once (P1-6).
        lock.lock()
        let task = tasksByRequestId[requestId]
        pausedRequestIds.remove(requestId)
        pendingChunksByRequestId.removeValue(forKey: requestId)
        flushedFirstChunkIds.remove(requestId)
        lastFlushTimeByRequestId.removeValue(forKey: requestId)
        resumeEpochByRequestId[requestId] = (resumeEpochByRequestId[requestId] ?? 0) &+ 1
        lock.unlock()

        task?.cancel()
    }

    public func resumeRequest(requestId: UInt64) {
        lock.lock()
        // Always bump epoch so a concurrent `didReceive data -> .pause` sees the wakeup (P0-1)
        resumeEpochByRequestId[requestId] = (resumeEpochByRequestId[requestId] ?? 0) &+ 1
        let task = tasksByRequestId[requestId]
        let wasPaused = pausedRequestIds.remove(requestId) != nil
        lock.unlock()

        if wasPaused {
            if enableDebugLogging {
                logger.debug("resumeRequest id=\(requestId)")
            }
            task?.resume()
        }
    }

    // MARK: - Background task keep-alive (iOS)

    private func beginBackgroundTaskIfNeeded() {
        #if canImport(UIKit)
        DispatchQueue.main.async { [weak self] in
            guard let self, self.backgroundTaskId == .invalid else { return }
            self.backgroundTaskId = UIApplication.shared.beginBackgroundTask(withName: "StreamCacheKit.Upstream") { [weak self] in
                self?.cancelAllActiveTasks()
                self?.endBackgroundTaskIfNeeded()
            }
        }
        #endif
    }

    private func endBackgroundTaskIfNeeded() {
        #if canImport(UIKit)
        DispatchQueue.main.async { [weak self] in
            guard let self, self.backgroundTaskId != .invalid else { return }
            UIApplication.shared.endBackgroundTask(self.backgroundTaskId)
            self.backgroundTaskId = .invalid
        }
        #endif
    }

    private func cancelAllActiveTasks() {
        lock.lock()
        let all = Array(tasksByRequestId.values)
        lock.unlock()
        all.forEach { $0.cancel() }
    }
}

// MARK: - URLSessionDataDelegate

extension URLSessionTransport: URLSessionDataDelegate {
    public func urlSession(
        _ session: URLSession,
        task: URLSessionTask,
        willPerformHTTPRedirection response: HTTPURLResponse,
        newRequest request: URLRequest,
        completionHandler: @escaping (URLRequest?) -> Void
    ) {
        lock.lock()
        let follow = followRedirectsByTaskId[task.taskIdentifier] ?? true
        lock.unlock()
        completionHandler(follow ? request : nil)
    }

    public func urlSession(
        _ session: URLSession,
        dataTask: URLSessionDataTask,
        didReceive response: URLResponse,
        completionHandler: @escaping (URLSession.ResponseDisposition) -> Void
    ) {
        lock.lock()
        let requestId = requestIdByTaskId[dataTask.taskIdentifier]
        lock.unlock()

        guard let requestId else {
            completionHandler(.cancel)
            return
        }

        guard let httpResp = response as? HTTPURLResponse else {
            completionHandler(.cancel)
            return
        }

        var headers: [String: String] = [:]
        for (k, v) in httpResp.allHeaderFields {
            headers[String(describing: k).lowercased()] = String(describing: v)
        }

        let finalUrl = httpResp.url?.absoluteString ?? dataTask.originalRequest?.url?.absoluteString ?? ""
        if enableDebugLogging {
            let ct = headers["content-type"] ?? "-"
            let cr = headers["content-range"] ?? "-"
            let cl = headers["content-length"] ?? "-"
            logger.debug("didReceiveResponse id=\(requestId) status=\(httpResp.statusCode) ct=\(ct, privacy: .public) cl=\(cl, privacy: .public) cr=\(cr, privacy: .public)")
        }
        cache?.transportOnResponse(
            requestId: requestId,
            status: UInt16(httpResp.statusCode),
            finalUrl: finalUrl,
            headers: headers
        )
        completionHandler(.allow)
    }

    public func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        let now = CFAbsoluteTimeGetCurrent()
        var chunkToSend: Data?
        var requestId: UInt64?
        var beforeEpoch: UInt64 = 0

        lock.lock()
        if let id = requestIdByTaskId[dataTask.taskIdentifier] {
            requestId = id
            beforeEpoch = resumeEpochByRequestId[id] ?? 0

            if !flushedFirstChunkIds.contains(id) {
                // Always flush the very first chunk immediately for minimal TTFB
                flushedFirstChunkIds.insert(id)
                lastFlushTimeByRequestId[id] = now
                chunkToSend = data
            } else {
                var buf = pendingChunksByRequestId.removeValue(forKey: id) ?? Data()
                buf.append(data)
                let elapsed = now - (lastFlushTimeByRequestId[id] ?? now)
                if buf.count >= Self.coalesceThresholdBytes || elapsed >= Self.coalesceMaxDelaySec {
                    lastFlushTimeByRequestId[id] = now
                    chunkToSend = buf
                } else {
                    pendingChunksByRequestId[id] = buf
                }
            }
        }
        lock.unlock()

        guard let requestId, let chunkToSend, let cache else { return }
        let fc = cache.transportOnChunk(requestId: requestId, data: chunkToSend)
        if fc == .pause {
            lock.lock()
            // Only suspend if no concurrent resumeRequest() bumped the epoch (P0-1)
            let currentEpoch = resumeEpochByRequestId[requestId] ?? 0
            let shouldSuspend = (currentEpoch == beforeEpoch) && (tasksByRequestId[requestId] != nil)
            if shouldSuspend {
                pausedRequestIds.insert(requestId)
            }
            lock.unlock()
            if shouldSuspend {
                if enableDebugLogging {
                    logger.debug("pauseRequest id=\(requestId)")
                }
                dataTask.suspend()
            }
        }
    }

    public func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        var tailChunk: Data?
        lock.lock()
        let requestId = requestIdByTaskId.removeValue(forKey: task.taskIdentifier)
        followRedirectsByTaskId.removeValue(forKey: task.taskIdentifier)
        if let id = requestId {
            tasksByRequestId.removeValue(forKey: id)
            pausedRequestIds.remove(id)
            resumeEpochByRequestId.removeValue(forKey: id)
            flushedFirstChunkIds.remove(id)
            lastFlushTimeByRequestId.removeValue(forKey: id)
            if error == nil {
                tailChunk = pendingChunksByRequestId.removeValue(forKey: id)
            } else {
                pendingChunksByRequestId.removeValue(forKey: id)
            }
        }
        let remaining = tasksByRequestId.count
        lock.unlock()

        if remaining == 0 {
            endBackgroundTaskIfNeeded()
        }

        guard let requestId else { return }
        if let tail = tailChunk, !tail.isEmpty {
            _ = cache?.transportOnChunk(requestId: requestId, data: tail)
        }
        if enableDebugLogging {
            let errDesc = error?.localizedDescription ?? "ok"
            logger.debug("didComplete id=\(requestId) result=\(errDesc, privacy: .public)")
        }
        if let nsErr = error as NSError? {
            if nsErr.domain == NSURLErrorDomain && nsErr.code == NSURLErrorCancelled {
                cache?.transportOnComplete(requestId: requestId, error: "cancelled")
            } else if nsErr.domain == NSURLErrorDomain && nsErr.code == NSURLErrorTimedOut {
                cache?.transportOnComplete(requestId: requestId, error: "timeout")
            } else {
                cache?.transportOnComplete(
                    requestId: requestId,
                    error: "\(nsErr.domain)(\(nsErr.code)): \(nsErr.localizedDescription)"
                )
            }
        } else {
            cache?.transportOnComplete(requestId: requestId, error: nil)
        }
    }
}
