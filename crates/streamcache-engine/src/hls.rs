use std::sync::Arc;

use bytes::BytesMut;
use streamcache_cache::CacheStore;
use streamcache_core::{
    now_ms, parse_playlist, ByteRange, Config, HeaderMap, HlsPlaylistKind, NetworkRange,
    StreamCacheError, Transport,
};
use streamcache_downloader::{DownloadCoordinator, JobSpec, JobSubscription};
use tokio_util::sync::CancellationToken;
use url::Url;

/// Fetched HLS playlist body and classification.
#[derive(Debug, Clone)]
pub struct HlsPlaylistResponse {
    pub content: String,
    pub content_type: String,
    pub final_url: Url,
    pub kind: HlsPlaylistKind,
}

/// Dedicated HLS orchestration service handling playlist fetching, redirected
/// `final_url` preservation (P1-1), live playlist TTL (P1-5), and single-flight
/// downloads via `DownloadCoordinator`.
pub struct HlsService {
    config: Arc<Config>,
    store: Arc<CacheStore>,
    coordinator: Arc<DownloadCoordinator>,
}

impl HlsService {
    pub fn new(
        config: Arc<Config>,
        store: Arc<CacheStore>,
        coordinator: Arc<DownloadCoordinator>,
    ) -> Self {
        Self {
            config,
            store,
            coordinator,
        }
    }

    pub async fn fetch_playlist(
        &self,
        transport: Option<Arc<dyn Transport>>,
        url: Url,
        headers: HeaderMap,
        cancel: CancellationToken,
    ) -> Result<HlsPlaylistResponse, StreamCacheError> {
        let (canonical, key) = self.config.cache_key_for_url(&url);

        // 1. Check cache hit (using stored `final_url` for relative URI resolution — P1-1!)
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
                            let resolved_base =
                                snap.final_url.clone().unwrap_or_else(|| url.clone());
                            let parsed = parse_playlist(&content, &resolved_base)?;
                            let cache_valid = match parsed.kind {
                                HlsPlaylistKind::Master | HlsPlaylistKind::VodMedia => {
                                    self.config.hls.cache_vod_playlists
                                }
                                HlsPlaylistKind::LiveMedia => {
                                    self.config.hls.cache_live_playlists
                                        && now_ms().saturating_sub(snap.updated_at_ms)
                                            < self.config.hls.live_playlist_ttl_ms
                                }
                            };
                            if cache_valid {
                                let ct = snap
                                    .headers
                                    .get("content-type")
                                    .unwrap_or("application/vnd.apple.mpegurl")
                                    .to_string();
                                return Ok(HlsPlaylistResponse {
                                    content,
                                    content_type: ct,
                                    final_url: resolved_base,
                                    kind: parsed.kind,
                                });
                            }
                        }
                    }
                }
            }
        }

        // 2. Fetch full playlist via DownloadCoordinator (no direct Transport call)
        let transport = transport
            .ok_or_else(|| StreamCacheError::Transport("no transport configured".into()))?;

        let spec = JobSpec {
            cache_key: key.clone(),
            canonical_url: canonical.clone(),
            request_url: url.clone(),
            range: NetworkRange::Full,
            headers,
            // Persist decision happens after classifying VOD vs Live
            persist: false,
        };

        let sub = self
            .coordinator
            .submit(transport, spec, cancel.clone())
            .await?;
        let (validated, final_url, mut rx) = match sub {
            JobSubscription::Live {
                validated,
                final_url,
                rx,
                ..
            } => (validated, final_url, rx),
            JobSubscription::WaitCached {
                validated,
                final_url,
                mut done_rx,
                cache_key,
                range,
                ..
            } => {
                loop {
                    if let Some(res) = done_rx.borrow().clone() {
                        res?;
                        break;
                    }
                    if done_rx.changed().await.is_err() {
                        break;
                    }
                }
                let bytes = self.store.read_range(cache_key, range).await?;
                let content = String::from_utf8(bytes.to_vec()).map_err(|e| {
                    StreamCacheError::HlsParse(format!("playlist is not valid UTF-8: {e}"))
                })?;
                let parsed = parse_playlist(&content, &final_url)?;
                let ct = validated
                    .content_type
                    .unwrap_or_else(|| "application/vnd.apple.mpegurl".to_string());
                return Ok(HlsPlaylistResponse {
                    content,
                    content_type: ct,
                    final_url,
                    kind: parsed.kind,
                });
            }
        };

        if validated.status != 200 {
            return Err(StreamCacheError::UpstreamStatus(validated.status));
        }

        let max_bytes = self.config.hls.max_playlist_bytes;
        let mut buf = BytesMut::new();
        while let Some(item) = tokio::select! {
            _ = cancel.cancelled() => return Err(StreamCacheError::UpstreamCancelled),
            chunk = rx.recv() => chunk,
        } {
            let chunk = item?;
            if buf.len() + chunk.len() > max_bytes {
                return Err(StreamCacheError::HlsParse(format!(
                    "playlist exceeds max_playlist_bytes ({max_bytes})"
                )));
            }
            buf.extend_from_slice(&chunk);
        }

        let raw_bytes = buf.freeze();
        let content = String::from_utf8(raw_bytes.to_vec())
            .map_err(|e| StreamCacheError::HlsParse(format!("playlist is not valid UTF-8: {e}")))?;
        let parsed = parse_playlist(&content, &final_url)?;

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
                Some(&final_url),
                &validated.headers,
            );
            if let Ok(mut lease) =
                self.store
                    .begin_write_lease(&key, 0, Some(raw_bytes.len() as u64))
            {
                if lease.write_chunk(raw_bytes.clone()).await.is_ok() {
                    let _ = lease.commit(true);
                }
            }
        }

        let ct = validated
            .content_type
            .unwrap_or_else(|| "application/vnd.apple.mpegurl".to_string());

        Ok(HlsPlaylistResponse {
            content,
            content_type: ct,
            final_url,
            kind: parsed.kind,
        })
    }
}
