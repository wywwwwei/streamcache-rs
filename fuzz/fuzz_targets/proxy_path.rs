#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(path) = std::str::from_utf8(data) {
        let _ = streamcache_core::parse_proxy_path(path, "fuzz-session-token");
    }
});
