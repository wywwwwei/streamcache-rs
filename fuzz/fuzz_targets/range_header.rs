#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    if let Ok(s) = std::str::from_utf8(data) {
        let _ = streamcache_core::RangeSpec::parse(s);
        let _ = streamcache_core::ContentRange::parse(s);
    }
});
