pub mod engine;
pub mod network_stream;
pub mod reader;

pub use engine::{CacheEngine, HlsPlaylistResponse, LoaderHandle};
pub use reader::{DataRequest, PreparedResponse, Reader};

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;

    use bytes::Bytes;
    use parking_lot::Mutex;
    use proptest::prelude::*;
    use streamcache_core::{
        ByteRange, Config, ContentRange, FlowControl, HeaderMap, RangeSpec, RequestedRange,
        StreamCacheError, Transport, TransportError, TransportEvents, TransportTask,
        UpstreamRequest, UpstreamResponseMeta,
    };
    use tempfile::TempDir;
    use tokio::sync::Notify;
    use url::Url;

    use crate::{CacheEngine, DataRequest};

    struct MockTask {
        cancelled: Arc<AtomicBool>,
        paused: Arc<AtomicBool>,
        resume_notify: Arc<Notify>,
    }

    impl TransportTask for MockTask {
        fn cancel(&self) {
            self.cancelled.store(true, Ordering::SeqCst);
            self.resume_notify.notify_waiters();
        }
        fn resume(&self) {
            self.paused.store(false, Ordering::SeqCst);
            self.resume_notify.notify_waiters();
        }
    }

    struct MockTransport {
        resources: Mutex<HashMap<String, (Vec<u8>, String)>>,
        request_count: AtomicUsize,
        chunk_size: usize,
        response_delay_ms: u64,
        ignore_range: bool,
    }

    impl MockTransport {
        fn new(chunk_size: usize) -> Arc<Self> {
            Arc::new(Self {
                resources: Mutex::new(HashMap::new()),
                request_count: AtomicUsize::new(0),
                chunk_size,
                response_delay_ms: 0,
                ignore_range: false,
            })
        }

        fn insert(&self, url: &str, data: Vec<u8>, content_type: &str) {
            self.resources
                .lock()
                .insert(url.to_string(), (data, content_type.to_string()));
        }
    }

    impl Transport for MockTransport {
        fn start(
            &self,
            request: UpstreamRequest,
            events: Arc<dyn TransportEvents>,
        ) -> Result<Box<dyn TransportTask>, TransportError> {
            self.request_count.fetch_add(1, Ordering::SeqCst);
            let entry = self.resources.lock().get(request.url.as_str()).cloned();
            let cancelled = Arc::new(AtomicBool::new(false));
            let paused = Arc::new(AtomicBool::new(false));
            let resume_notify = Arc::new(Notify::new());

            let c_flag = Arc::clone(&cancelled);
            let p_flag = Arc::clone(&paused);
            let r_notify = Arc::clone(&resume_notify);
            let chunk_size = self.chunk_size;
            let delay = self.response_delay_ms;
            let ignore_range = self.ignore_range;

            tokio::spawn(async move {
                if delay > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(delay)).await;
                }
                if c_flag.load(Ordering::SeqCst) {
                    events.on_complete(Err(TransportError::Cancelled));
                    return;
                }

                let Some((data, ct)) = entry else {
                    let mut headers = HeaderMap::new();
                    headers.insert("content-type", "text/plain");
                    events.on_response(UpstreamResponseMeta {
                        status: 404,
                        final_url: request.url,
                        headers,
                        content_length: Some(0),
                        content_range: None,
                    });
                    events.on_complete(Ok(()));
                    return;
                };

                let total = data.len() as u64;
                let (status, slice, content_range) = if !ignore_range {
                    match request.range {
                        Some(spec) => match spec.resolve(total) {
                            Ok(r) => (
                                206,
                                &data[r.start as usize..=r.end as usize],
                                Some(ContentRange {
                                    range: r,
                                    total: Some(total),
                                }),
                            ),
                            Err(_) => {
                                events.on_response(UpstreamResponseMeta {
                                    status: 416,
                                    final_url: request.url,
                                    headers: HeaderMap::new(),
                                    content_length: Some(0),
                                    content_range: None,
                                });
                                events.on_complete(Ok(()));
                                return;
                            }
                        },
                        None => (200, &data[..], None),
                    }
                } else {
                    (200, &data[..], None)
                };

                let mut headers = HeaderMap::new();
                headers.insert("content-type", ct);
                headers.insert("accept-ranges", "bytes");

                events.on_response(UpstreamResponseMeta {
                    status,
                    final_url: request.url,
                    headers,
                    content_length: Some(slice.len() as u64),
                    content_range,
                });

                for chunk in slice.chunks(chunk_size.max(1)) {
                    if c_flag.load(Ordering::SeqCst) {
                        events.on_complete(Err(TransportError::Cancelled));
                        return;
                    }
                    let fc = events.on_chunk(Bytes::copy_from_slice(chunk));
                    if fc == FlowControl::Pause {
                        p_flag.store(true, Ordering::SeqCst);
                        while p_flag.load(Ordering::SeqCst) && !c_flag.load(Ordering::SeqCst) {
                            r_notify.notified().await;
                        }
                    }
                }

                if c_flag.load(Ordering::SeqCst) {
                    events.on_complete(Err(TransportError::Cancelled));
                } else {
                    events.on_complete(Ok(()));
                }
            });

            Ok(Box::new(MockTask {
                cancelled,
                paused,
                resume_notify,
            }))
        }
    }

    #[tokio::test]
    async fn cache_hit_zero_upstream_on_second_read() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(1024);
        let payload: Vec<u8> = (0..10_000).map(|i| (i % 251) as u8).collect();
        let url_str = "https://cdn.example.com/video.mp4";
        transport.insert(url_str, payload.clone(), "video/mp4");

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport.clone())).unwrap();
        let url = Url::parse(url_str).unwrap();

        // First read: fetches from upstream
        let mut r1 = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::Full,
                headers: HeaderMap::new(),
            })
            .unwrap();
        let prep = r1.prepare().await.unwrap();
        assert_eq!(prep.status, 200);
        assert_eq!(prep.total_length, Some(10_000));

        let mut got1 = Vec::new();
        while let Some(c) = r1.next_chunk().await.unwrap() {
            got1.extend_from_slice(&c);
        }
        assert_eq!(got1, payload);
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 1);

        // Second read (sub-range): 100% cache hit, zero upstream requests!
        let mut r2 = engine
            .open_reader(DataRequest {
                url,
                range: RequestedRange::From {
                    start: 1000,
                    end: Some(4999),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        let prep2 = r2.prepare().await.unwrap();
        assert_eq!(prep2.status, 206);
        assert_eq!(prep2.content_length, Some(4000));

        let mut got2 = Vec::new();
        while let Some(c) = r2.next_chunk().await.unwrap() {
            got2.extend_from_slice(&c);
        }
        assert_eq!(got2, &payload[1000..=4999]);
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn slow_consumer_triggers_backpressure_and_completes() {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.stream_buffer_high_water = 64 * 1024; // 2 slots

        let transport = MockTransport::new(32 * 1024);
        let payload: Vec<u8> = (0..512 * 1024).map(|i| (i % 199) as u8).collect();
        let url_str = "https://cdn.example.com/large.mp4";
        transport.insert(url_str, payload.clone(), "video/mp4");

        let engine = CacheEngine::new(cfg, Some(transport.clone())).unwrap();
        let mut reader = engine
            .open_reader(DataRequest {
                url: Url::parse(url_str).unwrap(),
                range: RequestedRange::Full,
                headers: HeaderMap::new(),
            })
            .unwrap();
        reader.prepare().await.unwrap();

        let mut got = Vec::new();
        while let Some(c) = reader.next_chunk().await.unwrap() {
            got.extend_from_slice(&c);
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
        assert_eq!(got, payload);
    }

    #[tokio::test]
    async fn preload_hls_vod_caches_all_segments() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(512);
        let master = "#EXTM3U\n#EXT-X-STREAM-INF:BANDWIDTH=800000\nmedia.m3u8\n";
        let media = "#EXTM3U\n#EXTINF:2.0,\nseg0.ts\n#EXTINF:2.0,\nseg1.ts\n#EXT-X-ENDLIST\n";
        transport.insert(
            "https://cdn.example.com/hls/master.m3u8",
            master.as_bytes().to_vec(),
            "application/vnd.apple.mpegurl",
        );
        transport.insert(
            "https://cdn.example.com/hls/media.m3u8",
            media.as_bytes().to_vec(),
            "application/vnd.apple.mpegurl",
        );
        transport.insert(
            "https://cdn.example.com/hls/seg0.ts",
            vec![0xAA; 2048],
            "video/mp2t",
        );
        transport.insert(
            "https://cdn.example.com/hls/seg1.ts",
            vec![0xBB; 3072],
            "video/mp2t",
        );

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport.clone())).unwrap();
        let handle = engine.preload_hls(
            Url::parse("https://cdn.example.com/hls/master.m3u8").unwrap(),
            HeaderMap::new(),
        );
        handle.wait().await.unwrap();
        assert!((handle.progress() - 1.0).abs() < 1e-6);

        let seg0 = engine
            .cache_item_by_url(&Url::parse("https://cdn.example.com/hls/seg0.ts").unwrap())
            .unwrap();
        assert!(seg0.complete);
        assert_eq!(seg0.cached_len, 2048);

        let seg1 = engine
            .cache_item_by_url(&Url::parse("https://cdn.example.com/hls/seg1.ts").unwrap())
            .unwrap();
        assert!(seg1.complete);
        assert_eq!(seg1.cached_len, 3072);
    }

    #[tokio::test]
    async fn stitch_random_cached_segments_matches_origin() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(128);
        let payload: Vec<u8> = (0..4096).map(|i| ((i * 37) % 256) as u8).collect();
        let url_str = "https://cdn.example.com/stitched.mp4";
        let url = Url::parse(url_str).unwrap();
        transport.insert(url_str, payload.clone(), "video/mp4");

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport.clone())).unwrap();

        // Pre-populate disjoint cached ranges [0..500] and [1500..2500]
        for (s, e) in [(0u64, 499u64), (1500, 2499)] {
            let mut r = engine
                .open_reader(DataRequest {
                    url: url.clone(),
                    range: RequestedRange::From {
                        start: s,
                        end: Some(e),
                    },
                    headers: HeaderMap::new(),
                })
                .unwrap();
            r.prepare().await.unwrap();
            let mut buf = Vec::new();
            while let Some(c) = r.next_chunk().await.unwrap() {
                buf.extend_from_slice(&c);
            }
            assert_eq!(buf, &payload[s as usize..=e as usize]);
        }

        // Now read [200..3000] which must stitch File + Network + File + Network
        let mut r = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::From {
                    start: 200,
                    end: Some(2999),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        r.prepare().await.unwrap();
        let mut out = Vec::new();
        while let Some(c) = r.next_chunk().await.unwrap() {
            out.extend_from_slice(&c);
        }
        assert_eq!(out, &payload[200..=2999]);
        assert!(r.cache_hit_bytes() > 0);
    }

    #[tokio::test]
    async fn unacceptable_content_type_rejected_by_default() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(256);
        let url_str = "https://cdn.example.com/secret.pdf";
        transport.insert(url_str, b"%PDF-1.7".to_vec(), "application/pdf");

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport)).unwrap();
        let mut r = engine
            .open_reader(DataRequest {
                url: Url::parse(url_str).unwrap(),
                range: RequestedRange::Full,
                headers: HeaderMap::new(),
            })
            .unwrap();
        assert!(matches!(
            r.prepare().await,
            Err(StreamCacheError::UnacceptableContentType(_))
        ));
    }

    proptest! {
        #[test]
        fn byte_range_slice_invariants(start in 0u64..1000, len in 1u64..500) {
            let r = ByteRange { start, end: start + len - 1 };
            let spec = RangeSpec::From { start: r.start, end: Some(r.end) };
            let resolved = spec.resolve(2000).unwrap();
            prop_assert_eq!(resolved, r);
        }
    }
}
