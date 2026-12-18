//
//  ContentView.swift
//  StreamCacheTest
//
//  Three-way media caching comparison harness:
//  1. streamcache-rs (Rust + URLSessionTransport)
//  2. ChangbaDevs/KTVHTTPCache (Legacy ObjC, auto-enabled via `#if canImport(KTVHTTPCache)`)
//  3. Direct AVPlayer (uncached native baseline)
//

import AVFoundation
import AVKit
import Combine
import Foundation
import StreamCacheKit
import SwiftUI
#if canImport(KTVHTTPCache)
import KTVHTTPCache
#endif

// MARK: - Unified Benchmark Engine Protocol

enum EngineKind: String, CaseIterable, Identifiable {
    case rust = "streamcache-rs"
    case legacy = "legacy-ktvhttpcache"
    case direct = "direct-avplayer"

    var id: String { rawValue }

    var displayName: String {
        switch self {
        case .rust: return "Rust (streamcache-rs)"
        case .legacy: return "Legacy (KTVHTTPCache)"
        case .direct: return "原生直连 (AVPlayer)"
        }
    }

    var isAvailable: Bool {
        switch self {
        case .rust, .direct:
            return true
        case .legacy:
            #if canImport(KTVHTTPCache)
            return true
            #else
            return false
            #endif
        }
    }
}

protocol CacheBenchEngine: AnyObject {
    var kind: EngineKind { get }
    func start(debugLogging: Bool) throws
    func stop()
    func proxyURL(for originalURL: URL) throws -> URL
    func resetCache() throws
    func cacheBytes() -> UInt64
    func preloadHLSIfSupported(url: URL) async throws -> Bool
}

extension CacheBenchEngine {
    func preloadHLSIfSupported(url: URL) async throws -> Bool { false }
}

// MARK: - 1. Rust Engine (StreamCacheKit)

final class RustBenchEngine: CacheBenchEngine {
    let kind: EngineKind = .rust
    private let cache = StreamCache.shared

    func start(debugLogging: Bool) throws {
        let level: LogLevelFfi = debugLogging ? .debug : .warn
        try cache.configure(maxCacheBytes: 500 * 1024 * 1024, logLevel: level)
        _ = try cache.startProxy()
    }

    func stop() {
        cache.stopProxy()
    }

    func proxyURL(for originalURL: URL) throws -> URL {
        try cache.proxyURL(withOriginalURL: originalURL)
    }

    func resetCache() throws {
        try cache.deleteAllCache()
    }

    func cacheBytes() -> UInt64 {
        cache.totalCacheBytes()
    }

    func preloadHLSIfSupported(url: URL) async throws -> Bool {
        let handle = try cache.preloadHLS(url: url)
        try await Task.detached(priority: .userInitiated) {
            try handle.wait()
        }.value
        return true
    }
}

// MARK: - 2. Legacy Engine (ChangbaDevs/KTVHTTPCache)

#if canImport(KTVHTTPCache)
final class LegacyKTVBenchEngine: CacheBenchEngine {
    let kind: EngineKind = .legacy

    func start(debugLogging: Bool) throws {
        KTVHTTPCache.logSetConsoleLogEnable(debugLogging)
        KTVHTTPCache.cacheSetMaxCacheLength(500 * 1024 * 1024)
        if !KTVHTTPCache.proxyIsRunning() {
            try KTVHTTPCache.proxyStart()
        }
    }

    func stop() {
        if KTVHTTPCache.proxyIsRunning() {
            KTVHTTPCache.proxyStop()
        }
    }

    func proxyURL(for originalURL: URL) throws -> URL {
        guard let url = KTVHTTPCache.proxyURL(withOriginalURL: originalURL) else {
            throw NSError(
                domain: "LegacyKTVBenchEngine",
                code: -1,
                userInfo: [NSLocalizedDescriptionKey: "KTVHTTPCache.proxyURL returned nil"]
            )
        }
        return url
    }

    func resetCache() throws {
        KTVHTTPCache.cacheDeleteAllCaches()
    }

    func cacheBytes() -> UInt64 {
        UInt64(max(0, KTVHTTPCache.cacheTotalCacheLength()))
    }
}
#endif

// MARK: - 3. Direct Uncached Baseline

final class DirectBenchEngine: CacheBenchEngine {
    let kind: EngineKind = .direct
    func start(debugLogging: Bool) throws {}
    func stop() {}
    func proxyURL(for originalURL: URL) throws -> URL { originalURL }
    func resetCache() throws {}
    func cacheBytes() -> UInt64 { 0 }
}

// MARK: - Benchmark Record (matches scripts/aggregate.py schema)

struct BenchmarkRecord: Codable, Identifiable {
    var id: String { "\(engine)-\(scenario)-\(runIndex)" }
    let engine: String
    let scenario: String
    let runIndex: Int
    let ttfbMs: Double
    let seekLatencyMs: Double
    let peakMemoryBytes: UInt64
    let cacheBytes: UInt64
    let passed: Bool
    let error: String?

    enum CodingKeys: String, CodingKey {
        case engine, scenario, ttfbMs, seekLatencyMs, peakMemoryBytes, cacheBytes, passed, error
        case runIndex
    }
}

func currentPhysFootprintBytes() -> UInt64 {
    var info = task_vm_info_data_t()
    var count = mach_msg_type_number_t(MemoryLayout<task_vm_info_data_t>.size / MemoryLayout<natural_t>.size)
    let kr = withUnsafeMutablePointer(to: &info) { ptr in
        ptr.withMemoryRebound(to: integer_t.self, capacity: Int(count)) { intPtr in
            task_info(mach_task_self_, task_flavor_t(TASK_VM_INFO), intPtr, &count)
        }
    }
    return kr == KERN_SUCCESS ? info.phys_footprint : 0
}

// MARK: - Async AVPlayer Benchmark Harness

@MainActor
final class ComparisonViewModel: ObservableObject {
    @Published var originHost: String = "http://127.0.0.1:9000"
    @Published var selectedEngine: EngineKind = .rust
    @Published var debugLogging: Bool = false
    @Published var rounds: Int = 3
    @Published var player: AVPlayer?
    @Published var statusText: String = "就绪"
    @Published var isBenchmarking: Bool = false
    @Published var records: [BenchmarkRecord] = []
    @Published var lastJsonPath: String?

    private let rustEngine = RustBenchEngine()
    private let directEngine = DirectBenchEngine()
    #if canImport(KTVHTTPCache)
    private let legacyEngine = LegacyKTVBenchEngine()
    #endif

    private var statusObserver: NSKeyValueObservation?

    var availableEngines: [CacheBenchEngine] {
        var list: [CacheBenchEngine] = [rustEngine]
        #if canImport(KTVHTTPCache)
        list.append(legacyEngine)
        #endif
        list.append(directEngine)
        return list
    }

    func engine(for kind: EngineKind) -> CacheBenchEngine? {
        switch kind {
        case .rust: return rustEngine
        case .direct: return directEngine
        case .legacy:
            #if canImport(KTVHTTPCache)
            return legacyEngine
            #else
            return nil
            #endif
        }
    }

    func mp4URL() -> URL {
        URL(string: "\(originHost.trimmingCharacters(in: .whitespacesAndNewlines))/sample_15mb.mp4")!
    }

    func hlsURL() -> URL {
        URL(string: "\(originHost.trimmingCharacters(in: .whitespacesAndNewlines))/hls/master.m3u8")!
    }

    // MARK: Manual Controls

    func manualPlay(url: URL) {
        guard let eng = engine(for: selectedEngine) else {
            statusText = "未接入 KTVHTTPCache（请先按说明 pod install）"
            return
        }
        do {
            stopAllEnginesExcept(selectedEngine)
            try eng.start(debugLogging: debugLogging)
            let playURL = try eng.proxyURL(for: url)
            let item = AVPlayerItem(url: playURL)
            let p = AVPlayer(playerItem: item)
            self.player = p
            p.play()
            let kb = eng.cacheBytes() / 1024
            let memMb = Double(currentPhysFootprintBytes()) / (1024 * 1024)
            statusText = "[\(eng.kind.rawValue)] 播放中 | 缓存: \(kb) KiB | 内存: \(String(format: "%.1f", memMb)) MiB"
        } catch {
            statusText = "播放失败: \(error.localizedDescription)"
        }
    }

    func manualSeek(fraction: Double) {
        guard let p = player, let dur = p.currentItem?.duration, dur.isNumeric, dur.seconds > 0 else { return }
        let target = CMTime(seconds: dur.seconds * fraction, preferredTimescale: 600)
        let t0 = CFAbsoluteTimeGetCurrent()
        p.seek(to: target, toleranceBefore: .zero, toleranceAfter: .zero) { [weak self] ok in
            let ms = (CFAbsoluteTimeGetCurrent() - t0) * 1000.0
            Task { @MainActor in
                self?.statusText = "Seek \(Int(fraction * 100))% \(ok ? "完成" : "取消"): \(String(format: "%.1f", ms)) ms"
            }
        }
    }

    func resetAllCaches() {
        for eng in availableEngines {
            try? eng.resetCache()
        }
        statusText = "已清空全部引擎缓存"
    }

    private func stopAllEnginesExcept(_ keep: EngineKind?) {
        for eng in availableEngines where eng.kind != keep {
            eng.stop()
        }
    }

    // MARK: Automated Benchmark Runner

    func runComparisonBenchmark() {
        guard !isBenchmarking else { return }
        isBenchmarking = true
        records = []
        lastJsonPath = nil

        Task {
            defer {
                isBenchmarking = false
                player?.pause()
                player = nil
                stopAllEnginesExcept(nil)
            }

            let engines = availableEngines
            enum BenchScenarioKind {
                case playback(url: URL, clearBefore: Bool, seekFractions: [Double], preloadHLS: Bool)
                case concurrentSameURL(url: URL, readers: Int, rangeEnd: UInt64)
            }

            let scenarios: [(name: String, kind: BenchScenarioKind)] = [
                ("cold-mp4-15mb", .playback(url: mp4URL(), clearBefore: true, seekFractions: [0.5, 0.9, 0.1], preloadHLS: false)),
                ("warm-mp4-15mb", .playback(url: mp4URL(), clearBefore: false, seekFractions: [0.5, 0.9, 0.1], preloadHLS: false)),
                ("rapid-seek-mp4", .playback(url: mp4URL(), clearBefore: true, seekFractions: [0.15, 0.45, 0.75, 0.25, 0.85, 0.05], preloadHLS: false)),
                ("cold-hls-vod", .playback(url: hlsURL(), clearBefore: true, seekFractions: [0.5, 0.9, 0.1], preloadHLS: false)),
                ("warm-hls-vod", .playback(url: hlsURL(), clearBefore: false, seekFractions: [0.5, 0.9, 0.1], preloadHLS: false)),
                ("preload-hls-vod", .playback(url: hlsURL(), clearBefore: true, seekFractions: [0.5, 0.9, 0.1], preloadHLS: true)),
                ("concurrent-same-url", .concurrentSameURL(url: mp4URL(), readers: 3, rangeEnd: 2 * 1024 * 1024 - 1)),
            ]

            // Run rounds using alternating order (ABBA) to reduce ordering bias
            for round in 1...max(1, rounds) {
                let orderedEngines = (round % 2 == 1) ? engines : engines.reversed()
                for eng in orderedEngines {
                    stopAllEnginesExcept(eng.kind)
                    do {
                        try eng.start(debugLogging: false)
                    } catch {
                        records.append(BenchmarkRecord(
                            engine: eng.kind.rawValue,
                            scenario: "start",
                            runIndex: round,
                            ttfbMs: 0,
                            seekLatencyMs: 0,
                            peakMemoryBytes: currentPhysFootprintBytes(),
                            cacheBytes: 0,
                            passed: false,
                            error: error.localizedDescription
                        ))
                        continue
                    }

                    for sc in scenarios {
                        statusText = "第 \(round)/\(rounds) 轮 | \(eng.kind.rawValue) | \(sc.name)..."
                        let rec: BenchmarkRecord
                        switch sc.kind {
                        case let .playback(url, clearBefore, seekFractions, preloadHLS):
                            rec = await runSingleScenario(
                                engine: eng,
                                scenario: sc.name,
                                originalURL: url,
                                clearCacheBefore: clearBefore,
                                seekFractions: seekFractions,
                                preloadHLSBefore: preloadHLS,
                                runIndex: round
                            )
                        case let .concurrentSameURL(url, readers, rangeEnd):
                            rec = await runConcurrentSameURLScenario(
                                engine: eng,
                                scenario: sc.name,
                                originalURL: url,
                                readers: readers,
                                rangeEnd: rangeEnd,
                                runIndex: round
                            )
                        }
                        records.append(rec)
                        try? await Task.sleep(nanoseconds: 300_000_000)
                    }
                    eng.stop()
                }
            }

            exportJSON()
            statusText = "对比完成！共 \(records.count) 条样本（JSON 已输出到控制台与 Documents）"
        }
    }

    private func runSingleScenario(
        engine: CacheBenchEngine,
        scenario: String,
        originalURL: URL,
        clearCacheBefore: Bool,
        seekFractions: [Double],
        preloadHLSBefore: Bool,
        runIndex: Int
    ) async -> BenchmarkRecord {
        player?.pause()
        player?.replaceCurrentItem(with: nil)
        player = nil

        if clearCacheBefore {
            try? engine.resetCache()
        }

        if preloadHLSBefore {
            _ = try? await engine.preloadHLSIfSupported(url: originalURL)
        }

        var peakMem: UInt64 = currentPhysFootprintBytes()
        let memTask = Task {
            while !Task.isCancelled {
                let m = currentPhysFootprintBytes()
                if m > peakMem { peakMem = m }
                try? await Task.sleep(nanoseconds: 100_000_000) // 10 Hz
            }
        }
        defer { memTask.cancel() }

        do {
            let playURL = try engine.proxyURL(for: originalURL)
            let item = AVPlayerItem(url: playURL)
            let p = AVPlayer(playerItem: item)
            self.player = p

            let t0 = CFAbsoluteTimeGetCurrent()
            p.play()

            // 1. Measure TTFB (time until readyToPlay)
            try await waitForReadyToPlay(item: item, timeoutSeconds: 20)
            let ttfbMs = (CFAbsoluteTimeGetCurrent() - t0) * 1000.0

            // Let playback run briefly
            try? await Task.sleep(nanoseconds: 500_000_000)

            // 2. Measure average Seek latency across configured fractions
            var seekSamples: [Double] = []
            let durSec = item.duration.isNumeric ? item.duration.seconds : 0
            if durSec > 2.0 {
                for frac in seekFractions {
                    let target = CMTime(seconds: durSec * frac, preferredTimescale: 600)
                    let s0 = CFAbsoluteTimeGetCurrent()
                    let ok = await performSeek(player: p, to: target)
                    if ok {
                        seekSamples.append((CFAbsoluteTimeGetCurrent() - s0) * 1000.0)
                    }
                }
            }

            let avgSeekMs = seekSamples.isEmpty
                ? 0.0
                : seekSamples.reduce(0, +) / Double(seekSamples.count)

            p.pause()
            p.replaceCurrentItem(with: nil)
            self.player = nil

            return BenchmarkRecord(
                engine: engine.kind.rawValue,
                scenario: scenario,
                runIndex: runIndex,
                ttfbMs: ttfbMs,
                seekLatencyMs: avgSeekMs,
                peakMemoryBytes: peakMem,
                cacheBytes: engine.cacheBytes(),
                passed: true,
                error: nil
            )
        } catch {
            player?.pause()
            player = nil
            return BenchmarkRecord(
                engine: engine.kind.rawValue,
                scenario: scenario,
                runIndex: runIndex,
                ttfbMs: 0,
                seekLatencyMs: 0,
                peakMemoryBytes: peakMem,
                cacheBytes: engine.cacheBytes(),
                passed: false,
                error: error.localizedDescription
            )
        }
    }

    /// High-differentiation scenario: 3 concurrent readers fetching the exact same
    /// 2 MiB range simultaneously (tests single-flight deduplication vs duplicate upstream traffic).
    private func runConcurrentSameURLScenario(
        engine: CacheBenchEngine,
        scenario: String,
        originalURL: URL,
        readers: Int,
        rangeEnd: UInt64,
        runIndex: Int
    ) async -> BenchmarkRecord {
        player?.pause()
        player?.replaceCurrentItem(with: nil)
        player = nil
        try? engine.resetCache()

        var peakMem: UInt64 = currentPhysFootprintBytes()
        let memTask = Task {
            while !Task.isCancelled {
                let m = currentPhysFootprintBytes()
                if m > peakMem { peakMem = m }
                try? await Task.sleep(nanoseconds: 100_000_000)
            }
        }
        defer { memTask.cancel() }

        do {
            let playURL = try engine.proxyURL(for: originalURL)
            let expectedBytes = Int(rangeEnd + 1)
            let cfg = URLSessionConfiguration.ephemeral
            cfg.requestCachePolicy = .reloadIgnoringLocalCacheData
            cfg.urlCache = nil
            cfg.httpMaximumConnectionsPerHost = max(6, readers * 2)
            let session = URLSession(configuration: cfg)
            defer { session.invalidateAndCancel() }

            let t0 = CFAbsoluteTimeGetCurrent()
            try await withThrowingTaskGroup(of: Int.self) { group in
                for _ in 0..<readers {
                    group.addTask {
                        var req = URLRequest(url: playURL)
                        req.setValue("bytes=0-\(rangeEnd)", forHTTPHeaderField: "Range")
                        let (data, resp) = try await session.data(for: req)
                        guard let http = resp as? HTTPURLResponse, (200...206).contains(http.statusCode) else {
                            throw NSError(domain: "Bench", code: -10, userInfo: [NSLocalizedDescriptionKey: "unexpected status"])
                        }
                        if data.count != expectedBytes {
                            throw NSError(domain: "Bench", code: -11, userInfo: [NSLocalizedDescriptionKey: "short read \(data.count) != \(expectedBytes)"])
                        }
                        return data.count
                    }
                }
                for try await _ in group {}
            }
            let totalMs = (CFAbsoluteTimeGetCurrent() - t0) * 1000.0

            return BenchmarkRecord(
                engine: engine.kind.rawValue,
                scenario: scenario,
                runIndex: runIndex,
                ttfbMs: totalMs,
                seekLatencyMs: 0,
                peakMemoryBytes: peakMem,
                cacheBytes: engine.cacheBytes(),
                passed: true,
                error: nil
            )
        } catch {
            return BenchmarkRecord(
                engine: engine.kind.rawValue,
                scenario: scenario,
                runIndex: runIndex,
                ttfbMs: 0,
                seekLatencyMs: 0,
                peakMemoryBytes: peakMem,
                cacheBytes: engine.cacheBytes(),
                passed: false,
                error: error.localizedDescription
            )
        }
    }

    private func waitForReadyToPlay(item: AVPlayerItem, timeoutSeconds: TimeInterval) async throws {
        if item.status == .readyToPlay { return }
        if item.status == .failed {
            throw item.error ?? NSError(domain: "Bench", code: -1, userInfo: [NSLocalizedDescriptionKey: "AVPlayerItem failed"])
        }

        try await withThrowingTaskGroup(of: Void.self) { group in
            group.addTask { @MainActor in
                try await withCheckedThrowingContinuation { (cont: CheckedContinuation<Void, Error>) in
                    var resumed = false
                    self.statusObserver = item.observe(\.status, options: [.new, .initial]) { observed, _ in
                        guard !resumed else { return }
                        switch observed.status {
                        case .readyToPlay:
                            resumed = true
                            self.statusObserver?.invalidate()
                            cont.resume()
                        case .failed:
                            resumed = true
                            self.statusObserver?.invalidate()
                            cont.resume(throwing: observed.error ?? NSError(domain: "Bench", code: -2))
                        default:
                            break
                        }
                    }
                }
            }
            group.addTask {
                try await Task.sleep(nanoseconds: UInt64(timeoutSeconds * 1_000_000_000))
                throw NSError(domain: "Bench", code: -3, userInfo: [NSLocalizedDescriptionKey: "readyToPlay timeout"])
            }
            try await group.next()
            group.cancelAll()
        }
    }

    private func performSeek(player: AVPlayer, to time: CMTime) async -> Bool {
        await withCheckedContinuation { cont in
            player.seek(to: time, toleranceBefore: .zero, toleranceAfter: .zero) { finished in
                cont.resume(returning: finished)
            }
        }
    }

    private func exportJSON() {
        let encoder = JSONEncoder()
        encoder.outputFormatting = [.prettyPrinted, .sortedKeys]
        guard let data = try? encoder.encode(records),
              let json = String(data: data, encoding: .utf8) else { return }

        print("=== BENCHMARK_JSON_START ===")
        print(json)
        print("=== BENCHMARK_JSON_END ===")

        if let docs = FileManager.default.urls(for: .documentDirectory, in: .userDomainMask).first {
            let fileURL = docs.appendingPathComponent("benchmark_results.json")
            try? data.write(to: fileURL)
            lastJsonPath = fileURL.path
        }
    }
}

// MARK: - SwiftUI View

struct PlayerVerifyView: View {
    @StateObject private var vm = ComparisonViewModel()

    var body: some View {
        NavigationView {
            ScrollView {
                VStack(alignment: .leading, spacing: 14) {
                    // Video preview
                    Group {
                        if let player = vm.player {
                            VideoPlayer(player: player)
                        } else {
                            ZStack {
                                Color.black.opacity(0.85)
                                Text("等待播放 / 跑分").foregroundColor(.gray)
                            }
                        }
                    }
                    .frame(height: 200)
                    .cornerRadius(10)

                    Text(vm.statusText)
                        .font(.caption)
                        .foregroundColor(.secondary)

                    // Origin host & Legacy status
                    VStack(alignment: .leading, spacing: 8) {
                        HStack {
                            Text("源站地址").font(.caption).bold()
                            TextField("http://127.0.0.1:9000", text: $vm.originHost)
                                .textFieldStyle(.roundedBorder)
                                .autocapitalization(.none)
                                .disableAutocorrection(true)
                        }

                        HStack {
                            Label(
                                EngineKind.legacy.isAvailable ? "KTVHTTPCache 已接入" : "KTVHTTPCache 未接入（当前对比 Rust vs Direct）",
                                systemImage: EngineKind.legacy.isAvailable ? "checkmark.circle.fill" : "exclamationmark.triangle.fill"
                            )
                            .font(.caption)
                            .foregroundColor(EngineKind.legacy.isAvailable ? .green : .orange)
                        }
                    }
                    .padding(10)
                    .background(Color(.secondarySystemBackground))
                    .cornerRadius(10)

                    // Manual playback section
                    VStack(alignment: .leading, spacing: 8) {
                        Text("手动验证").font(.headline)
                        Picker("引擎", selection: $vm.selectedEngine) {
                            ForEach(EngineKind.allCases) { kind in
                                Text(kind.displayName).tag(kind)
                            }
                        }
                        .pickerStyle(.segmented)

                        Toggle("开启 Debug 日志（手动模式）", isOn: $vm.debugLogging)
                            .font(.caption)

                        HStack {
                            Button("播放 MP4") { vm.manualPlay(url: vm.mp4URL()) }
                                .buttonStyle(.borderedProminent)
                            Button("播放 HLS") { vm.manualPlay(url: vm.hlsURL()) }
                                .buttonStyle(.borderedProminent)
                            Button("清缓存") { vm.resetAllCaches() }
                                .buttonStyle(.bordered)
                        }

                        HStack {
                            Text("Seek:").font(.caption)
                            ForEach([0.0, 0.5, 0.9, 0.1], id: \.self) { frac in
                                Button("\(Int(frac * 100))%") { vm.manualSeek(fraction: frac) }
                                    .buttonStyle(.bordered)
                                    .font(.caption)
                            }
                        }
                    }
                    .padding(10)
                    .background(Color(.secondarySystemBackground))
                    .cornerRadius(10)

                    // Automated benchmark section
                    VStack(alignment: .leading, spacing: 8) {
                        HStack {
                            Text("自动化三方对比跑分").font(.headline)
                            Spacer()
                            Stepper("轮数: \(vm.rounds)", value: $vm.rounds, in: 1...10)
                                .labelsHidden()
                            Text("\(vm.rounds) 轮").font(.caption)
                        }

                        Button(vm.isBenchmarking ? "跑分进行中..." : "开始一键对比跑分 (ABBA)") {
                            vm.runComparisonBenchmark()
                        }
                        .buttonStyle(.borderedProminent)
                        .tint(.green)
                        .disabled(vm.isBenchmarking)

                        if !vm.records.isEmpty {
                            Divider()
                            ForEach(vm.records) { r in
                                HStack {
                                    VStack(alignment: .leading, spacing: 2) {
                                        Text("\(r.scenario) · \(r.engine) (#\(r.runIndex))")
                                            .font(.caption).bold()
                                        if r.passed {
                                            Text("TTFB: \(String(format: "%.1f", r.ttfbMs))ms | Seek: \(String(format: "%.1f", r.seekLatencyMs))ms | Mem: \(String(format: "%.1f", Double(r.peakMemoryBytes) / 1_048_576))MiB")
                                                .font(.caption2)
                                                .foregroundColor(.secondary)
                                        } else {
                                            Text("FAIL: \(r.error ?? "unknown")")
                                                .font(.caption2)
                                                .foregroundColor(.red)
                                        }
                                    }
                                    Spacer()
                                    Text(r.passed ? "PASS" : "FAIL")
                                        .font(.caption2).bold()
                                        .foregroundColor(r.passed ? .green : .red)
                                }
                                .padding(.vertical, 3)
                            }
                        }
                    }
                    .padding(10)
                    .background(Color(.secondarySystemBackground))
                    .cornerRadius(10)
                }
                .padding()
            }
            .navigationTitle("StreamCache 对比测试")
        }
    }
}
