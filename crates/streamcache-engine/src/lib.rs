pub mod engine;
pub mod hls;
pub mod preload;
pub mod reader;

pub use engine::CacheEngine;
pub use hls::{HlsPlaylistResponse, HlsService};
pub use preload::LoaderHandle;
pub use reader::{DataRequest, PreparedResponse, Reader};

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use parking_lot::Mutex;
    use proptest::prelude::*;
    use streamcache_core::{
        rewrite_playlist, ByteRange, Config, ContentRange, FlowControl, HeaderMap, RangeSpec,
        RequestedRange, StreamCacheError, Transport, TransportError, TransportEvents,
        TransportTask, UpstreamRequest, UpstreamResponseMeta,
    };
    use tempfile::TempDir;
    use tokio::sync::Notify;
    use url::Url;

    use crate::{CacheEngine, DataRequest};

    struct MockTask {
        cancelled: Arc<AtomicBool>,
        resume_epoch: Arc<AtomicU64>,
        resume_notify: Arc<Notify>,
    }

    impl TransportTask for MockTask {
        fn cancel(&self) {
            self.cancelled.store(true, Ordering::SeqCst);
            self.resume_epoch.fetch_add(1, Ordering::Release);
            self.resume_notify.notify_waiters();
        }
        fn resume(&self) {
            self.resume_epoch.fetch_add(1, Ordering::Release);
            self.resume_notify.notify_one();
        }
    }

    #[derive(Clone)]
    struct MockResource {
        data: Vec<u8>,
        content_type: String,
        final_url: Option<String>,
        ignore_range: bool,
        omit_total_in_cr: bool,
        early_eof_at: Option<usize>,
        chunk_delay_ms: u64,
        drop_without_complete: bool,
    }

    struct MockTransport {
        resources: Mutex<HashMap<String, MockResource>>,
        request_count: AtomicUsize,
        last_accept_encoding: Mutex<Option<String>>,
        chunk_size: usize,
    }

    impl MockTransport {
        fn new(chunk_size: usize) -> Arc<Self> {
            Arc::new(Self {
                resources: Mutex::new(HashMap::new()),
                request_count: AtomicUsize::new(0),
                last_accept_encoding: Mutex::new(None),
                chunk_size,
            })
        }

        fn insert(&self, url: &str, data: Vec<u8>, content_type: &str) {
            self.resources.lock().insert(
                url.to_string(),
                MockResource {
                    data,
                    content_type: content_type.to_string(),
                    final_url: None,
                    ignore_range: false,
                    omit_total_in_cr: false,
                    early_eof_at: None,
                    chunk_delay_ms: 0,
                    drop_without_complete: false,
                },
            );
        }

        fn insert_custom(&self, url: &str, res: MockResource) {
            self.resources.lock().insert(url.to_string(), res);
        }
    }

    impl Transport for MockTransport {
        fn start(
            &self,
            request: UpstreamRequest,
            events: Arc<dyn TransportEvents>,
        ) -> Result<Box<dyn TransportTask>, TransportError> {
            self.request_count.fetch_add(1, Ordering::SeqCst);
            *self.last_accept_encoding.lock() =
                request.headers.get("accept-encoding").map(str::to_string);

            let entry = self.resources.lock().get(request.url.as_str()).cloned();
            let cancelled = Arc::new(AtomicBool::new(false));
            let resume_epoch = Arc::new(AtomicU64::new(0));
            let resume_notify = Arc::new(Notify::new());

            let c_flag = Arc::clone(&cancelled);
            let epoch_ref = Arc::clone(&resume_epoch);
            let r_notify = Arc::clone(&resume_notify);
            let chunk_size = self.chunk_size;

            tokio::spawn(async move {
                let Some(res) = entry else {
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

                let final_url = res
                    .final_url
                    .as_deref()
                    .and_then(|s| Url::parse(s).ok())
                    .unwrap_or_else(|| request.url.clone());

                let total = res.data.len() as u64;
                let (status, slice, content_range) = if !res.ignore_range {
                    match request.range {
                        Some(spec) => match spec.resolve(total) {
                            Ok(r) => (
                                206,
                                &res.data[r.start as usize..=r.end as usize],
                                Some(ContentRange {
                                    range: r,
                                    total: if res.omit_total_in_cr {
                                        None
                                    } else {
                                        Some(total)
                                    },
                                }),
                            ),
                            Err(_) => {
                                let mut h = HeaderMap::new();
                                h.insert("content-range", format!("bytes */{total}"));
                                events.on_response(UpstreamResponseMeta {
                                    status: 416,
                                    final_url,
                                    headers: h,
                                    content_length: Some(0),
                                    content_range: None,
                                });
                                events.on_complete(Ok(()));
                                return;
                            }
                        },
                        None => (200, &res.data[..], None),
                    }
                } else {
                    (200, &res.data[..], None)
                };

                let mut headers = HeaderMap::new();
                headers.insert("content-type", res.content_type);
                headers.insert("accept-ranges", "bytes");

                events.on_response(UpstreamResponseMeta {
                    status,
                    final_url,
                    headers,
                    content_length: Some(slice.len() as u64),
                    content_range,
                });

                if res.drop_without_complete {
                    // Drop `events` without calling on_complete (T-02 / P2-6)
                    drop(events);
                    return;
                }

                let send_slice = match res.early_eof_at {
                    Some(n) => &slice[..n.min(slice.len())],
                    None => slice,
                };

                for chunk in send_slice.chunks(chunk_size.max(1)) {
                    if res.chunk_delay_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(res.chunk_delay_ms)).await;
                    }
                    if c_flag.load(Ordering::SeqCst) {
                        events.on_complete(Err(TransportError::Cancelled));
                        return;
                    }
                    let before_epoch = epoch_ref.load(Ordering::Acquire);
                    if events.on_chunk(Bytes::copy_from_slice(chunk)) == FlowControl::Pause {
                        loop {
                            if c_flag.load(Ordering::SeqCst) {
                                events.on_complete(Err(TransportError::Cancelled));
                                return;
                            }
                            let notified = r_notify.notified();
                            if epoch_ref.load(Ordering::Acquire) != before_epoch {
                                break;
                            }
                            notified.await;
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
                resume_epoch,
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
    async fn slow_consumer_triggers_backpressure_and_completes_without_lost_wakeup() {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.stream_buffer_high_water = 32 * 1024;

        let transport = MockTransport::new(16 * 1024);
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
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(got, payload);
    }

    // T-02 / P2-6: Transport dropping event sink without on_complete fails fast (no busy-loop)
    #[tokio::test]
    async fn dropped_transport_events_returns_error_immediately() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(1024);
        let url_str = "https://cdn.example.com/dropped.mp4";
        transport.insert_custom(
            url_str,
            MockResource {
                data: vec![1u8; 4096],
                content_type: "video/mp4".into(),
                final_url: None,
                ignore_range: false,
                omit_total_in_cr: false,
                early_eof_at: None,
                chunk_delay_ms: 0,
                drop_without_complete: true,
            },
        );

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport)).unwrap();
        let mut reader = engine
            .open_reader(DataRequest {
                url: Url::parse(url_str).unwrap(),
                range: RequestedRange::Full,
                headers: HeaderMap::new(),
            })
            .unwrap();
        reader.prepare().await.unwrap();
        let res = tokio::time::timeout(Duration::from_secs(2), reader.next_chunk())
            .await
            .expect("must not hang or busy-loop");
        assert!(matches!(res, Err(StreamCacheError::Transport(_))));
    }

    // T-09 / P0-3: Early EOF returns LengthMismatch and saves partial prefix
    #[tokio::test]
    async fn early_eof_returns_length_mismatch_and_saves_partial() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(256);
        let url_str = "https://cdn.example.com/trunc.mp4";
        transport.insert_custom(
            url_str,
            MockResource {
                data: vec![0x5A; 1000],
                content_type: "video/mp4".into(),
                final_url: None,
                ignore_range: false,
                omit_total_in_cr: false,
                early_eof_at: Some(500),
                chunk_delay_ms: 0,
                drop_without_complete: false,
            },
        );

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport)).unwrap();
        let url = Url::parse(url_str).unwrap();
        let mut reader = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::Full,
                headers: HeaderMap::new(),
            })
            .unwrap();
        reader.prepare().await.unwrap();

        let mut received = 0usize;
        let mut saw_mismatch = false;
        loop {
            match reader.next_chunk().await {
                Ok(Some(c)) => received += c.len(),
                Ok(None) => break,
                Err(StreamCacheError::LengthMismatch {
                    expected: 1000,
                    actual: 500,
                }) => {
                    saw_mismatch = true;
                    break;
                }
                Err(e) => panic!("unexpected error: {e}"),
            }
        }
        assert!(saw_mismatch);
        assert_eq!(received, 500);
        // Partial prefix is still saved in cache
        let item = engine.cache_item_by_url(&url).unwrap();
        assert_eq!(item.cached_len, 500);
        assert!(!item.complete);
    }

    // T-10 / P0-3: Range 0-100 receiving 200 full 1000 bytes -> RangeNotSupported
    #[tokio::test]
    async fn range_zero_receiving_200_full_rejected_as_range_not_supported() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(256);
        let url_str = "https://cdn.example.com/norange.mp4";
        transport.insert_custom(
            url_str,
            MockResource {
                data: vec![1u8; 1000],
                content_type: "video/mp4".into(),
                final_url: None,
                ignore_range: true,
                omit_total_in_cr: false,
                early_eof_at: None,
                chunk_delay_ms: 0,
                drop_without_complete: false,
            },
        );

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport)).unwrap();
        let mut reader = engine
            .open_reader(DataRequest {
                url: Url::parse(url_str).unwrap(),
                range: RequestedRange::From {
                    start: 0,
                    end: Some(100),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        assert_eq!(
            reader.prepare().await.unwrap_err(),
            StreamCacheError::RangeNotSupported
        );
    }

    // T-11 / P0-4: Unknown total + cached prefix (206 bytes 0-99/*) followed by open-ended Range
    #[tokio::test]
    async fn unknown_total_with_cached_prefix_does_not_wait_response_twice() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(64);
        let payload: Vec<u8> = (0..500).map(|i| (i % 251) as u8).collect();
        let url_str = "https://cdn.example.com/unknown_total.mp4";
        transport.insert_custom(
            url_str,
            MockResource {
                data: payload.clone(),
                content_type: "video/mp4".into(),
                final_url: None,
                ignore_range: false,
                omit_total_in_cr: true,
                early_eof_at: None,
                chunk_delay_ms: 0,
                drop_without_complete: false,
            },
        );

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport)).unwrap();
        let url = Url::parse(url_str).unwrap();

        // Step 1: Cache bytes 0..99 with unknown total (`bytes 0-99/*`)
        let mut r1 = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::From {
                    start: 0,
                    end: Some(99),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        r1.prepare().await.unwrap();
        while r1.next_chunk().await.unwrap().is_some() {}
        assert_eq!(engine.cache_item_by_url(&url).unwrap().total_len, None);

        // Step 2: Request open-ended `bytes=0-` (plan = [File 0..99, Network OpenEnded(100)])
        let mut r2 = engine
            .open_reader(DataRequest {
                url,
                range: RequestedRange::From {
                    start: 0,
                    end: None,
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        r2.prepare().await.unwrap();
        let mut out = Vec::new();
        while let Some(c) = r2.next_chunk().await.unwrap() {
            out.extend_from_slice(&c);
        }
        assert_eq!(out, payload);
    }

    // T-13 / P0-5: Upstream always receives `accept-encoding: identity` even if client sends gzip
    #[tokio::test]
    async fn client_gzip_accept_encoding_overridden_with_identity() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(256);
        let url_str = "https://cdn.example.com/enc.mp4";
        transport.insert(url_str, vec![9u8; 512], "video/mp4");

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport.clone())).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert("accept-encoding", "gzip, br");

        let mut r = engine
            .open_reader(DataRequest {
                url: Url::parse(url_str).unwrap(),
                range: RequestedRange::Full,
                headers,
            })
            .unwrap();
        r.prepare().await.unwrap();
        while r.next_chunk().await.unwrap().is_some() {}

        assert_eq!(
            transport.last_accept_encoding.lock().as_deref(),
            Some("identity")
        );
    }

    // T-14 / P0-6: Idle timeout fires on stalled body, while slow steady stream succeeds
    #[tokio::test]
    async fn idle_timeout_kills_stalled_body() {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.idle_timeout_ms = 50;
        let transport = MockTransport::new(100);
        let url_str = "https://cdn.example.com/stalled.mp4";
        transport.insert_custom(
            url_str,
            MockResource {
                data: vec![1u8; 500],
                content_type: "video/mp4".into(),
                final_url: None,
                ignore_range: false,
                omit_total_in_cr: false,
                early_eof_at: None,
                chunk_delay_ms: 200,
                drop_without_complete: false,
            },
        );

        let engine = CacheEngine::new(cfg, Some(transport)).unwrap();
        let mut r = engine
            .open_reader(DataRequest {
                url: Url::parse(url_str).unwrap(),
                range: RequestedRange::Full,
                headers: HeaderMap::new(),
            })
            .unwrap();
        r.prepare().await.unwrap();
        assert_eq!(
            r.next_chunk().await.unwrap_err(),
            StreamCacheError::UpstreamTimeout
        );
    }

    // T-16 / P1-1: Redirected HLS playlist preserves `final_url` on cache hit
    #[tokio::test]
    async fn redirected_hls_playlist_preserves_final_url_on_cache_hit() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(512);
        let media = "#EXTM3U\n#EXTINF:2.0,\nseg0.ts\n#EXT-X-ENDLIST\n";
        let old_url = "https://cdn.example.com/old/index.m3u8";
        let new_url = "https://cdn.example.com/new/dir/index.m3u8";

        transport.insert_custom(
            old_url,
            MockResource {
                data: media.as_bytes().to_vec(),
                content_type: "application/vnd.apple.mpegurl".into(),
                final_url: Some(new_url.into()),
                ignore_range: false,
                omit_total_in_cr: false,
                early_eof_at: None,
                chunk_delay_ms: 0,
                drop_without_complete: false,
            },
        );

        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport.clone())).unwrap();
        let parsed_old = Url::parse(old_url).unwrap();

        let resp1 = engine
            .fetch_hls_playlist(parsed_old.clone(), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(resp1.final_url.as_str(), new_url);
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 1);

        // Second call hits cache and MUST still return `new_url` as `final_url`!
        let resp2 = engine
            .fetch_hls_playlist(parsed_old, HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(resp2.final_url.as_str(), new_url);
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 1);
    }

    // T-17 / P1-5: Multiple URI="..." attributes on a single HLS tag line are all rewritten
    #[test]
    fn hls_rewrite_replaces_multiple_uri_attributes_on_same_line() {
        let base = Url::parse("https://cdn.example.com/hls/master.m3u8").unwrap();
        let line = "#EXT-X-TEST:URI=\"a.ts\",BACKUP-URI=\"b.ts\"\n";
        let out = rewrite_playlist(line, &base, |u| Ok(format!("PROXY({})", u.as_str()))).unwrap();
        assert!(out.contains("URI=\"PROXY(https://cdn.example.com/hls/a.ts)\""));
        assert!(out.contains("BACKUP-URI=\"PROXY(https://cdn.example.com/hls/b.ts)\""));
    }

    // T-18 / P1-5: Master HLS preload includes #EXT-X-MEDIA auxiliary audio playlist
    #[tokio::test]
    async fn preload_hls_vod_caches_master_auxiliary_audio_and_segments() {
        let dir = TempDir::new().unwrap();
        let transport = MockTransport::new(512);
        let master = "#EXTM3U\n\
#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"en\",URI=\"audio.m3u8\"\n\
#EXT-X-STREAM-INF:BANDWIDTH=800000\n\
video.m3u8\n";
        let video = "#EXTM3U\n#EXTINF:2.0,\nseg0.ts\n#EXT-X-ENDLIST\n";
        let audio = "#EXTM3U\n#EXTINF:2.0,\naudio0.aac\n#EXT-X-ENDLIST\n";

        transport.insert(
            "https://cdn.example.com/hls/master.m3u8",
            master.as_bytes().to_vec(),
            "application/vnd.apple.mpegurl",
        );
        transport.insert(
            "https://cdn.example.com/hls/video.m3u8",
            video.as_bytes().to_vec(),
            "application/vnd.apple.mpegurl",
        );
        transport.insert(
            "https://cdn.example.com/hls/audio.m3u8",
            audio.as_bytes().to_vec(),
            "application/vnd.apple.mpegurl",
        );
        transport.insert(
            "https://cdn.example.com/hls/seg0.ts",
            vec![0xAA; 2048],
            "video/mp2t",
        );
        transport.insert(
            "https://cdn.example.com/hls/audio0.aac",
            vec![0xCC; 1024],
            "audio/aac",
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
        let aud0 = engine
            .cache_item_by_url(&Url::parse("https://cdn.example.com/hls/audio0.aac").unwrap())
            .unwrap();
        assert!(aud0.complete);
        assert_eq!(aud0.cached_len, 1024);
    }

    // T-19 / P1-5: Live playlist TTL expires after configured window
    #[tokio::test]
    async fn live_playlist_cache_respects_ttl() {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.hls.cache_live_playlists = true;
        cfg.hls.live_playlist_ttl_ms = 50;

        let transport = MockTransport::new(512);
        let live = "#EXTM3U\n#EXTINF:2.0,\nseg0.ts\n";
        let url_str = "https://cdn.example.com/live.m3u8";
        transport.insert(
            url_str,
            live.as_bytes().to_vec(),
            "application/vnd.apple.mpegurl",
        );

        let engine = CacheEngine::new(cfg, Some(transport.clone())).unwrap();
        let url = Url::parse(url_str).unwrap();

        engine
            .fetch_hls_playlist(url.clone(), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 1);

        // Immediate second call hits TTL cache
        engine
            .fetch_hls_playlist(url.clone(), HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 1);

        // After TTL expires, fetches fresh from upstream
        tokio::time::sleep(Duration::from_millis(65)).await;
        engine
            .fetch_hls_playlist(url, HeaderMap::new())
            .await
            .unwrap();
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 2);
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

        let mut r = engine
            .open_reader(DataRequest {
                url,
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

    #[tokio::test]
    async fn reader_drop_cancels_prefetch_and_allows_delete_all() {
        let tmp = TempDir::new().unwrap();
        let transport = MockTransport::new(64);
        let payload = vec![0xABu8; 4096];
        let url_str = "https://cdn.example.com/slow_prefetch.mp4";
        let url = Url::parse(url_str).unwrap();

        // Seed first 256 bytes quickly (disable range widening for exact 256B seed)
        transport.insert(url_str, payload.clone(), "video/mp4");
        let mut cfg = Config::new(tmp.path().to_path_buf());
        cfg.min_fetch_window_bytes = 0;
        let engine = CacheEngine::new(cfg, Some(transport.clone())).unwrap();
        let mut seed = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::From {
                    start: 0,
                    end: Some(255),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        seed.prepare().await.unwrap();
        while seed.next_chunk().await.unwrap().is_some() {}
        drop(seed);
        assert_eq!(engine.store().total_cache_bytes(), 256);

        // Replace resource with slow-chunking variant so prefetch stays in-flight
        transport.insert_custom(
            url_str,
            MockResource {
                data: payload,
                content_type: "video/mp4".into(),
                final_url: None,
                ignore_range: false,
                omit_total_in_cr: false,
                early_eof_at: None,
                chunk_delay_ms: 50,
                drop_without_complete: false,
            },
        );

        // Open full range -> plans [File(0..=255), Network(256..=4095)]
        let mut reader = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::Full,
                headers: HeaderMap::new(),
            })
            .unwrap();
        reader.prepare().await.unwrap();
        // Reading first chunk from File triggers background prefetch of Network(256..=4095)
        let first = reader.next_chunk().await.unwrap().unwrap();
        assert_eq!(first.len(), 256);
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 2);

        // Drop reader before advancing to Network(256..=4095); PrefetchGuard must cancel it
        drop(reader);

        // Give the cancelled tokio task a brief moment to drop WorkingGuard
        tokio::time::sleep(std::time::Duration::from_millis(80)).await;

        // delete_all_caches must cleanly remove the unit (no leaked WorkingGuard)
        engine.delete_all_caches().unwrap();
        assert_eq!(engine.store().total_cache_bytes(), 0);
    }

    #[tokio::test]
    async fn min_fetch_window_widens_probe_and_coalesces_adjacent_seek() {
        let tmp = TempDir::new().unwrap();
        let transport = MockTransport::new(16 * 1024);
        let payload: Vec<u8> = (0..(1024 * 1024)).map(|i| (i % 251) as u8).collect();
        let url_str = "https://cdn.example.com/probe_widen.mp4";
        let url = Url::parse(url_str).unwrap();
        transport.insert(url_str, payload.clone(), "video/mp4");

        let cfg = Config::new(tmp.path().to_path_buf());
        assert_eq!(cfg.min_fetch_window_bytes, 512 * 1024);
        let engine = CacheEngine::new(cfg, Some(transport.clone())).unwrap();

        // 1. AVPlayer-style bytes=0-1 probe must return exact 2 bytes & Content-Range 0-1/1048576
        let mut probe = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::From {
                    start: 0,
                    end: Some(1),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        let prep = probe.prepare().await.unwrap();
        assert_eq!(prep.status, 206);
        assert_eq!(prep.content_length, Some(2));
        assert_eq!(
            prep.content_range.unwrap().range,
            ByteRange { start: 0, end: 1 }
        );
        let mut got = Vec::new();
        while let Some(chunk) = probe.next_chunk().await.unwrap() {
            got.extend_from_slice(&chunk);
        }
        assert_eq!(got, &payload[0..=1]);
        drop(probe);

        // 2. Immediately request adjacent 64 KiB range inside the 512 KiB widened window:
        //    must coalesce or hit cache with ZERO additional upstream requests!
        let mut next_req = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::From {
                    start: 65536,
                    end: Some(131071),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        next_req.prepare().await.unwrap();
        let mut got2 = Vec::new();
        while let Some(chunk) = next_req.next_chunk().await.unwrap() {
            got2.extend_from_slice(&chunk);
        }
        assert_eq!(got2, &payload[65536..=131071]);
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn coalesced_reader_reads_in_progress_lease_before_tail_completes() {
        let tmp = TempDir::new().unwrap();
        // 32 KiB chunks with 25ms delay -> 512 KiB takes ~400ms total,
        // while first 64 KiB (2 chunks) arrives in ~50ms!
        let transport = MockTransport::new(32 * 1024);
        let payload: Vec<u8> = (0..(1024 * 1024)).map(|i| ((i * 7) % 251) as u8).collect();
        let url_str = "https://cdn.example.com/in_progress_lease.mp4";
        let url = Url::parse(url_str).unwrap();
        transport.insert_custom(
            url_str,
            MockResource {
                data: payload.clone(),
                content_type: "video/mp4".into(),
                final_url: None,
                ignore_range: false,
                omit_total_in_cr: false,
                early_eof_at: None,
                chunk_delay_ms: 25,
                drop_without_complete: false,
            },
        );

        let cfg = Config::new(tmp.path().to_path_buf());
        let engine = CacheEngine::new(cfg, Some(transport.clone())).unwrap();

        // 1. First reader requests bytes=0-32767 (widened to 0..=524287)
        let mut r1 = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::From {
                    start: 0,
                    end: Some(32767),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        r1.prepare().await.unwrap();
        let mut got1 = Vec::new();
        while let Some(c) = r1.next_chunk().await.unwrap() {
            got1.extend_from_slice(&c);
        }
        assert_eq!(got1, &payload[0..=32767]);
        drop(r1);

        // 2. Second reader requests bytes=32768-65535 immediately while 512 KiB tail is still downloading
        let t0 = std::time::Instant::now();
        let mut r2 = engine
            .open_reader(DataRequest {
                url: url.clone(),
                range: RequestedRange::From {
                    start: 32768,
                    end: Some(65535),
                },
                headers: HeaderMap::new(),
            })
            .unwrap();
        r2.prepare().await.unwrap();
        let mut got2 = Vec::new();
        while let Some(c) = r2.next_chunk().await.unwrap() {
            got2.extend_from_slice(&c);
        }
        let elapsed_ms = t0.elapsed().as_millis();
        assert_eq!(got2, &payload[32768..=65535]);
        assert_eq!(transport.request_count.load(Ordering::SeqCst), 1);
        // Must finish in ~25-100ms, NOT ~375ms waiting for the entire 512 KiB tail!
        assert!(
            elapsed_ms < 220,
            "coalesced reader waited too long ({elapsed_ms}ms) instead of reading in-progress lease"
        );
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
