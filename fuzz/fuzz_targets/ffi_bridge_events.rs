#![no_main]
use std::collections::HashMap;
use std::sync::Arc;
use libfuzzer_sys::fuzz_target;

struct NoopCb;
impl streamcache_uniffi::TransportCallback for NoopCb {
    fn start_request(&self, _id: u64, _req: streamcache_uniffi::UpstreamRequestFfi) {}
    fn cancel_request(&self, _id: u64) {}
    fn resume_request(&self, _id: u64) {}
}

fuzz_target!(|data: &[u8]| {
    let bridge = streamcache_uniffi::FfiTransportBridge::new(Arc::new(NoopCb));
    for chunk in data.chunks(4) {
        if chunk.len() < 2 {
            continue;
        }
        let op = chunk[0] % 3;
        let id = chunk[1] as u64;
        match op {
            0 => bridge.on_response(id, 200, "https://example.com/v.mp4".into(), HashMap::new()),
            1 => {
                let _ = bridge.on_chunk(id, chunk.to_vec());
            }
            _ => bridge.on_complete(id, None),
        }
    }
});
