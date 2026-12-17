use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use parking_lot::{Mutex, RwLock};
use streamcache_cache::CacheStore;
use streamcache_core::{
    parse_playlist, ByteRange, CacheItem, Config, HeaderMap, HlsPlaylistKind, RequestedRange,
    StreamCacheError, Transport, UpstreamRequest,
};
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::network_stream::NetworkStream;
use crate::reader::{DataRequest, Reader};

/// Fetched HLS playlist body and classification.
#[derive(Debug, Clone)]
pub struct HlsPlaylistResponse {
    pub content: String,
    pub content_type: String,
    pub final_url: Url,
    pub kind: HlsPlaylistKind,
}

/// Handle for monitoring or cancelling an in-flight preload task.
#[derive(Clone)]
pub struct LoaderHandle {
    cancel: CancellationToken,
    progress_bits: Arc<AtomicU64>,
    result: Arc<Mutex<Option<Result<(), StreamCacheError>>>>,
    done: Arc<tokio::sync::Notify>,
}

impl LoaderHandle {
    pub(crate) fn new() -> Self {
        Self {
            cancel: CancellationToken::new(),
            progress_bits: Arc::new(AtomicU64::new(0.0f64.to_bits())),
            result: Arc::new(Mutex::new(None)),
            done: Arc::new(tokio::sync::Notify::new()),
        }
    }

    pub(crate) fn set_progress(&self, p: f64) {
        let clamped = p.clamp(0.0, 1.0);
        self.progress_bits
            .store(clamped.to_bits(), Ordering::Relaxed);
    }

    pub(crate) fn finish(&self, res: Result<(), StreamCacheError>) {
        if res.is_ok() {
            self.set_progress(1.0);
        }
        *self.result.lock() = Some(res);
        self.done.notify_waiters();
    }

    /// Monotonic progress in `[0.0, 1.0]`.
    pub fn progress(&self) -> f64 {
        f64::from_bits(self.progress_bits.load(Ordering::Relaxed))
    }

    /// Cancel the preload task and all child segment downloads.
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    pub fn is_finished(&self) -> bool {
        self.result.lock().is_some()
    }

    /// Wait asynchronously until the preload finishes or is cancelled.
    pub async fn wait(&self) -> Result<(), StreamCacheError> {
        loop {
            if let Some(res) = self.result.lock().clone() {
                return res;
            }
            self.done.notified().await;
        }
    }
}

/// Core cache orchestrator combining `CacheStore`, `Transport`, `Reader`,
/// HLS playlist fetching/caching, and progressive/HLS preloading.
pub struct CacheEngine {
    config: Arc<Config>,
    store: Arc<CacheStore>,
    transport: RwLock<Option<Arc<dyn Transport>>>,
}

impl CacheEngine {
    pub fn new(
        config: Config,
        transport: Option<Arc<dyn Transport>>,
    ) -> Result<Arc<Self>, StreamCacheError> {
        let store = CacheStore::open(&config)?;
        Ok(Arc::new(Self {
            config: Arc::new(config),
            store,
            transport: RwLock::new(transport),
        }))
    }

    pub fn set_transport(&self, transport: Option<Arc<dyn Transport>>) {
        *self.transport.write() = transport;
    }

    pub fn transport(&self) -> Option<Arc<dyn Transport>> {
        self.transport.read().clone()
    }

    pub fn config(&self) -> &Arc<Config> {
        &self.config
    }

    pub fn store(&self) -> &Arc<CacheStore> {
        &self.store
    }

    /// Open a streaming `Reader` for `request`.
    pub fn open_reader(self: &Arc<Self>, request: DataRequest) -> Result<Reader, StreamCacheError> {
        Reader::new(
            Arc::clone(&self.config),
            Arc::clone(&self.store),
            self.transport(),
            request,
        )
    }

    /// Fetch an HLS playlist (serving from cache for VOD when enabled, or
    /// fetching fresh from upstream for live playlists).
    pub async fn fetch_hls_playlist(
        self: &Arc<Self>,
        url: Url,
        headers: HeaderMap,
    ) -> Result<HlsPlaylistResponse, StreamCacheError> {
        let (canonical, key) = self.config.cache_key_for_url(&url);

        // 1. Check VOD playlist cache hit
        if self.config.hls.cache_vod_playlists {
            if let Some(snap) = self.store.snapshot(&key) {
                if let Some(total) = snap.total_length {
                    if total > 0
                        && (total as usize) <= self.config.hls.max_playlist_bytes
                        && snap.range_set.covers(ByteRange {
                            start: 0,
                            end: total - 1,
                        })
                    {
                        if let Ok(bytes) = self
                            .store
                            .read_range(
                                key.clone(),
                                ByteRange {
                                    start: 0,
                                    end: total - 1,
                                },
                            )
                            .await
                        {
                            if let Ok(content) = String::from_utf8(bytes.to_vec()) {
                                let parsed = parse_playlist(&content, &url)?;
                                if parsed.kind != HlsPlaylistKind::LiveMedia
                                    || self.config.hls.cache_live_playlists
                                {
                                    let ct = snap
                                        .headers
                                        .get("content-type")
                                        .unwrap_or("application/vnd.apple.mpegurl")
                                        .to_string();
                                    return Ok(HlsPlaylistResponse {
                                        content,
                                        content_type: ct,
                                        final_url: url,
                                        kind: parsed.kind,
                                    });
                                }
                            }
                        }
                    }
                }
            }
        }

        // 2. Fetch full playlist from upstream
        let transport = self
            .transport()
            .ok_or_else(|| StreamCacheError::Transport("no transport configured".into()))?;

        let mut upstream_headers = headers;
        for (k, v) in &self.config.extra_request_headers {
            upstream_headers.insert(k.clone(), v.clone());
        }

        let req = UpstreamRequest {
            url: url.clone(),
            headers: upstream_headers,
            range: None,
            timeout_ms: self.config.download_timeout_ms,
            follow_redirects: true,
        };

        let mut stream = NetworkStream::start(transport.as_ref(), req, 16)?;
        let meta = stream
            .wait_response(self.config.download_timeout_ms)
            .await?;

        if meta.status != 200 {
            return Err(StreamCacheError::UpstreamStatus(meta.status));
        }

        let ct = meta
            .content_type()
            .unwrap_or("application/vnd.apple.mpegurl")
            .to_string();
        if !self.config.is_content_type_acceptable(Some(&ct)) {
            return Err(StreamCacheError::UnacceptableContentType(ct));
        }

        let max_bytes = self.config.hls.max_playlist_bytes;
        let mut buf = BytesMut::new();
        while let Some(chunk) = stream.next_chunk().await? {
            if buf.len() + chunk.len() > max_bytes {
                stream.cancel();
                return Err(StreamCacheError::HlsParse(format!(
                    "playlist exceeds max_playlist_bytes ({max_bytes})"
                )));
            }
            buf.extend_from_slice(&chunk);
        }

        let raw_bytes = buf.freeze();
        let content = String::from_utf8(raw_bytes.to_vec())
            .map_err(|e| StreamCacheError::HlsParse(format!("playlist is not valid UTF-8: {e}")))?;
        let parsed = parse_playlist(&content, &meta.final_url)?;

        let should_cache = match parsed.kind {
            HlsPlaylistKind::Master | HlsPlaylistKind::VodMedia => {
                self.config.hls.cache_vod_playlists
            }
            HlsPlaylistKind::LiveMedia => self.config.hls.cache_live_playlists,
        };

        if should_cache && !raw_bytes.is_empty() {
            let _guard = self.store.acquire_working(&key, &canonical);
            let _ = self.store.update_response_meta(
                &key,
                Some(raw_bytes.len() as u64),
                Some(&meta.final_url),
                &meta.headers,
            );
            if let Ok(mut writer) =
                self.store
                    .create_segment_writer(&key, 0, Some(raw_bytes.len() as u64))
            {
                if writer
                    .write_chunk(Bytes::from(raw_bytes.to_vec()))
                    .await
                    .is_ok()
                {
                    let _ = writer.finalize(true);
                }
            }
        }

        Ok(HlsPlaylistResponse {
            content,
            content_type: ct,
            final_url: meta.final_url,
            kind: parsed.kind,
        })
    }

    /// Preload a progressive resource (or specific byte range) into cache.
    pub fn preload(self: &Arc<Self>, request: DataRequest) -> LoaderHandle {
        let handle = LoaderHandle::new();
        let engine = Arc::clone(self);
        let h = handle.clone();

        tokio::spawn(async move {
            let res = engine.run_preload(request, &h).await;
            h.finish(res);
        });

        handle
    }

    async fn run_preload(
        self: &Arc<Self>,
        request: DataRequest,
        handle: &LoaderHandle,
    ) -> Result<(), StreamCacheError> {
        let mut reader = self.open_reader(request)?;
        let reader_cancel = reader.cancel_token();
        let handle_cancel = handle.cancel.clone();

        let forward_cancel = tokio::spawn(async move {
            handle_cancel.cancelled().await;
            reader_cancel.cancel();
        });

        let prep = reader.prepare().await?;
        let expected = prep.content_length.or(prep.total_length);

        let mut last_reported = 0.0f64;
        while let Some(_chunk) = reader.next_chunk().await? {
            if let Some(total) = expected {
                if total > 0 {
                    let p = (reader.bytes_read() as f64 / total as f64).min(1.0);
                    if p - last_reported >= 0.01 {
                        handle.set_progress(p);
                        last_reported = p;
                    }
                }
            }
        }

        forward_cancel.abort();
        Ok(())
    }

    /// Preload a VOD HLS playlist and its segments with bounded concurrency.
    pub fn preload_hls(self: &Arc<Self>, url: Url, headers: HeaderMap) -> LoaderHandle {
        let handle = LoaderHandle::new();
        let engine = Arc::clone(self);
        let h = handle.clone();

        tokio::spawn(async move {
            let res = engine.run_preload_hls(url, headers, &h).await;
            h.finish(res);
        });

        handle
    }

    async fn run_preload_hls(
        self: &Arc<Self>,
        url: Url,
        headers: HeaderMap,
        handle: &LoaderHandle,
    ) -> Result<(), StreamCacheError> {
        if handle.cancel.is_cancelled() {
            return Err(StreamCacheError::UpstreamCancelled);
        }

        let playlist = self.fetch_hls_playlist(url, headers.clone()).await?;
        let parsed = parse_playlist(&playlist.content, &playlist.final_url)?;

        if parsed.kind == HlsPlaylistKind::LiveMedia {
            return Err(StreamCacheError::HlsParse(
                "live HLS playlists are not eligible for VOD preload".into(),
            ));
        }

        // Collect media segments (if master, fetch selected child playlist(s) first)
        let mut segment_urls: Vec<Url> = Vec::new();
        if parsed.kind == HlsPlaylistKind::Master {
            let targets: Vec<Url> = if self.config.hls.preload_all_renditions {
                parsed.uris
            } else {
                parsed.uris.into_iter().take(1).collect()
            };
            for child_url in targets {
                if handle.cancel.is_cancelled() {
                    return Err(StreamCacheError::UpstreamCancelled);
                }
                let child = self.fetch_hls_playlist(child_url, headers.clone()).await?;
                let child_parsed = parse_playlist(&child.content, &child.final_url)?;
                segment_urls.extend(child_parsed.auxiliary_uris);
                segment_urls.extend(child_parsed.uris);
            }
        } else {
            segment_urls.extend(parsed.auxiliary_uris);
            segment_urls.extend(parsed.uris);
        }

        let total_segments = segment_urls.len();
        if total_segments == 0 {
            return Ok(());
        }

        let concurrency = self.config.hls.preload_concurrency.max(1) as usize;
        let sem = Arc::new(Semaphore::new(concurrency));
        let completed = Arc::new(AtomicU64::new(0));
        let continue_on_error = self.config.hls.continue_on_error;
        let mut tasks = Vec::with_capacity(total_segments);

        for seg_url in segment_urls {
            let permit = tokio::select! {
                _ = handle.cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
                p = Arc::clone(&sem).acquire_owned() => p.map_err(|_| StreamCacheError::UpstreamCancelled)?,
            };

            let engine = Arc::clone(self);
            let seg_headers = headers.clone();
            let h = handle.clone();
            let done_counter = Arc::clone(&completed);

            tasks.push(tokio::spawn(async move {
                let _permit = permit;
                let req = DataRequest {
                    url: seg_url,
                    range: RequestedRange::Full,
                    headers: seg_headers,
                };
                let res = engine.run_preload_single_segment(req, &h.cancel).await;
                let n = done_counter.fetch_add(1, Ordering::Relaxed) + 1;
                h.set_progress(n as f64 / total_segments as f64);
                res
            }));
        }

        let mut first_err: Option<StreamCacheError> = None;
        for t in tasks {
            match t.await {
                Ok(Ok(())) => {}
                Ok(Err(e)) => {
                    if !continue_on_error {
                        handle.cancel.cancel();
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                }
                Err(e) => {
                    if !continue_on_error && first_err.is_none() {
                        first_err = Some(StreamCacheError::Internal(format!("join error: {e}")));
                    }
                }
            }
        }

        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(())
    }

    async fn run_preload_single_segment(
        self: &Arc<Self>,
        request: DataRequest,
        cancel: &CancellationToken,
    ) -> Result<(), StreamCacheError> {
        let mut reader = self.open_reader(request)?;
        let reader_cancel = reader.cancel_token();
        let c = cancel.clone();
        let fwd = tokio::spawn(async move {
            c.cancelled().await;
            reader_cancel.cancel();
        });

        reader.prepare().await?;
        while let Some(_chunk) = reader.next_chunk().await? {}
        fwd.abort();
        Ok(())
    }

    pub fn cache_item_by_url(&self, url: &Url) -> Option<CacheItem> {
        let (_, key) = self.config.cache_key_for_url(url);
        self.store.cache_item(&key)
    }

    pub fn delete_cache_by_url(&self, url: &Url) -> Result<(), StreamCacheError> {
        let (_, key) = self.config.cache_key_for_url(url);
        self.store.delete_url(&key)
    }

    pub fn flush_metadata(&self) -> Result<(), StreamCacheError> {
        self.store.flush_all()
    }

    pub fn on_background(&self) -> Result<(), StreamCacheError> {
        self.store.flush_all()
    }

    pub fn on_foreground(&self) {
        // Hook for future resume/stats logic
    }
}
