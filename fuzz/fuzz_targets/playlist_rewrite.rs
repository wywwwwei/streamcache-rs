#![no_main]
use libfuzzer_sys::fuzz_target;
use url::Url;

fuzz_target!(|data: &[u8]| {
    if let Ok(text) = std::str::from_utf8(data) {
        let base = Url::parse("https://cdn.example.com/hls/master.m3u8").unwrap();
        let _ = streamcache_core::parse_playlist(text, &base);
        let _ = streamcache_core::rewrite_playlist(text, &base, |u| {
            streamcache_core::proxy_url("http://127.0.0.1:8080", "tok", u)
        });
    }
});
