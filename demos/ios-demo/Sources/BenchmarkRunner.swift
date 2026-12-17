import AVFoundation
import Foundation
import os.signpost

/// Minimal benchmark result record emitted in JSON for `scripts/aggregate.py`.
public struct BenchmarkRecord: Codable {
    public let engine: String
    public let scenario: String
    public let ttfbMs: Double
    public let seekLatencyMs: Double
    public let peakMemoryBytes: UInt64
    public let cacheBytes: UInt64
    public let passed: Bool
    public let error: String?
}

/// Helper to sample current process `phys_footprint` on iOS/macOS.
public func currentPhysFootprintBytes() -> UInt64 {
    var info = task_vm_info_data_t()
    var count = mach_msg_type_number_t(MemoryLayout<task_vm_info_data_t>.size / MemoryLayout<natural_t>.size)
    let kr = withUnsafeMutablePointer(to: &info) { ptr in
        ptr.withMemoryRebound(to: integer_t.self, capacity: Int(count)) { intPtr in
            task_info(mach_task_self_, task_flavor_t(TASK_VM_INFO), intPtr, &count)
        }
    }
    return kr == KERN_SUCCESS ? info.phys_footprint : 0
}
