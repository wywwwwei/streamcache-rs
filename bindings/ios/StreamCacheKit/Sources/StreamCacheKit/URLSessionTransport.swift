import Foundation
#if canImport(UIKit)
import UIKit
#endif

/// `URLSession`-backed `TransportCallback` implementation for iOS and macOS.
///
/// Preserves system ATS policies, system HTTP/SOCKS proxies, TLS trust evaluation,
/// HTTP/3 / multipath networking, and iOS background task assertion while keeping
/// all disk I/O and local proxy streaming inside Rust.
public final class URLSessionTransport: NSObject, TransportCallback, @unchecked Sendable {
    private let lock = NSLock()
    private weak var cache: StreamCacheEngine?
    private var session: URLSession!
    private var tasksByRequestId: [UInt64: URLSessionDataTask] = [:]
    private var requestIdByTaskId: [Int: UInt64] = [:]
    private var pausedRequestIds: Set<UInt64> = []

    #if canImport(UIKit)
    private var backgroundTaskId: UIBackgroundTaskIdentifier = .invalid
    #endif

    public init(
        cache: StreamCacheEngine,
        configuration: URLSessionConfiguration = .default
    ) {
        self.cache = cache
        super.init()
        let cfg = configuration.copy() as! URLSessionConfiguration
        cfg.requestCachePolicy = .reloadIgnoringLocalCacheData
        cfg.urlCache = nil
        let queue = OperationQueue()
        queue.name = "com.streamcache.urlsession.delegate"
        queue.maxConcurrentOperationCount = 1
        self.session = URLSession(configuration: cfg, delegate: self, delegateQueue: queue)
    }

    public func invalidate() {
        lock.lock()
        let tasks = Array(tasksByRequestId.values)
        tasksByRequestId.removeAll()
        requestIdByTaskId.removeAll()
        pausedRequestIds.removeAll()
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
        let activeCount = tasksByRequestId.count
        lock.unlock()

        if activeCount == 1 {
            beginBackgroundTaskIfNeeded()
        }
        task.resume()
    }

    public func cancelRequest(requestId: UInt64) {
        lock.lock()
        let task = tasksByRequestId.removeValue(forKey: requestId)
        if let t = task {
            requestIdByTaskId.removeValue(forKey: t.taskIdentifier)
        }
        pausedRequestIds.remove(requestId)
        let remaining = tasksByRequestId.count
        lock.unlock()

        task?.cancel()
        if remaining == 0 {
            endBackgroundTaskIfNeeded()
        }
    }

    public func resumeRequest(requestId: UInt64) {
        lock.lock()
        let task = tasksByRequestId[requestId]
        let wasPaused = pausedRequestIds.remove(requestId) != nil
        lock.unlock()

        if wasPaused {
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
        tasksByRequestId.removeAll()
        requestIdByTaskId.removeAll()
        pausedRequestIds.removeAll()
        lock.unlock()
        all.forEach { $0.cancel() }
    }
}

// MARK: - URLSessionDataDelegate

extension URLSessionTransport: URLSessionDataDelegate {
    public func urlSession(
        _ session: URLSession,
        dataTask: URLSessionDataTask,
        didReceive response: URLResponse,
        completionHandler: @escaping (URLSession.ResponseDisposition) -> Void
    ) {
        lock.lock()
        let requestId = requestIdByTaskId[dataTask.taskIdentifier]
        lock.unlock()

        guard let requestId, let httpResp = response as? HTTPURLResponse else {
            completionHandler(.cancel)
            return
        }

        var headers: [String: String] = [:]
        for (k, v) in httpResp.allHeaderFields {
            headers[String(describing: k).lowercased()] = String(describing: v)
        }

        let finalUrl = httpResp.url?.absoluteString ?? dataTask.originalRequest?.url?.absoluteString ?? ""
        cache?.transportOnResponse(
            requestId: requestId,
            status: UInt16(httpResp.statusCode),
            finalUrl: finalUrl,
            headers: headers
        )
        completionHandler(.allow)
    }

    public func urlSession(_ session: URLSession, dataTask: URLSessionDataTask, didReceive data: Data) {
        lock.lock()
        let requestId = requestIdByTaskId[dataTask.taskIdentifier]
        lock.unlock()

        guard let requestId, let cache else { return }
        let fc = cache.transportOnChunk(requestId: requestId, data: data)
        if fc == .pause {
            lock.lock()
            pausedRequestIds.insert(requestId)
            lock.unlock()
            dataTask.suspend()
        }
    }

    public func urlSession(_ session: URLSession, task: URLSessionTask, didCompleteWithError error: Error?) {
        lock.lock()
        let requestId = requestIdByTaskId.removeValue(forKey: task.taskIdentifier)
        if let id = requestId {
            tasksByRequestId.removeValue(forKey: id)
            pausedRequestIds.remove(id)
        }
        let remaining = tasksByRequestId.count
        lock.unlock()

        if remaining == 0 {
            endBackgroundTaskIfNeeded()
        }

        guard let requestId else { return }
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
