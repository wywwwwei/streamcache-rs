use std::path::PathBuf;
use std::sync::Arc;

use parking_lot::RwLock;
use streamcache_cache::CacheStore;
use streamcache_core::{now_ms, CacheItem, Config, HeaderMap, StreamCacheError, Transport};
use streamcache_downloader::DownloadCoordinator;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::hls::{HlsPlaylistResponse, HlsService};
use crate::preload::{run_hls_preload, run_progressive_preload, LoaderHandle};
use crate::reader::{DataRequest, Reader};

/// Core cache orchestrator combining `CacheStore`, `DownloadCoordinator`,
/// `Reader`, `HlsService`, and structured `Preloader`.
pub struct CacheEngine {
    config: Arc<Config>,
    store: Arc<CacheStore>,
    coordinator: Arc<DownloadCoordinator>,
    hls: HlsService,
    transport: RwLock<Option<Arc<dyn Transport>>>,
}

impl CacheEngine {
    pub fn new(
        config: Config,
        transport: Option<Arc<dyn Transport>>,
    ) -> Result<Arc<Self>, StreamCacheError> {
        let config = Arc::new(config);
        let store = CacheStore::open(&config)?;
        let coordinator = DownloadCoordinator::new(Arc::clone(&config), Arc::clone(&store));
        let hls = HlsService::new(
            Arc::clone(&config),
            Arc::clone(&store),
            Arc::clone(&coordinator),
        );
        Ok(Arc::new(Self {
            config,
            store,
            coordinator,
            hls,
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

    pub fn coordinator(&self) -> &Arc<DownloadCoordinator> {
        &self.coordinator
    }

    /// Open a streaming `Reader` for `request`.
    pub fn open_reader(self: &Arc<Self>, request: DataRequest) -> Result<Reader, StreamCacheError> {
        Reader::new(
            Arc::clone(&self.config),
            Arc::clone(&self.store),
            Arc::clone(&self.coordinator),
            self.transport(),
            request,
        )
    }

    /// Fetch an HLS playlist (serving from cache with `final_url` & live TTL support).
    pub async fn fetch_hls_playlist(
        self: &Arc<Self>,
        url: Url,
        headers: HeaderMap,
    ) -> Result<HlsPlaylistResponse, StreamCacheError> {
        self.hls
            .fetch_playlist(self.transport(), url, headers, CancellationToken::new())
            .await
    }

    /// Cancellable variant of `fetch_hls_playlist`.
    pub async fn fetch_hls_playlist_cancellable(
        self: &Arc<Self>,
        url: Url,
        headers: HeaderMap,
        cancel: CancellationToken,
    ) -> Result<HlsPlaylistResponse, StreamCacheError> {
        self.hls
            .fetch_playlist(self.transport(), url, headers, cancel)
            .await
    }

    /// Preload a progressive resource (or specific byte range) into cache.
    pub fn preload(self: &Arc<Self>, request: DataRequest) -> LoaderHandle {
        let handle = LoaderHandle::new();
        let engine = Arc::clone(self);
        let h = handle.clone();

        tokio::spawn(async move {
            let res = run_progressive_preload(engine, request, &h).await;
            h.finish(res);
        });

        handle
    }

    /// Preload a VOD HLS playlist (including master auxiliary renditions) with bounded concurrency.
    pub fn preload_hls(self: &Arc<Self>, url: Url, headers: HeaderMap) -> LoaderHandle {
        let handle = LoaderHandle::new();
        let engine = Arc::clone(self);
        let h = handle.clone();

        tokio::spawn(async move {
            let res = run_hls_preload(engine, url, headers, &h).await;
            h.finish(res);
        });

        handle
    }

    /// Assemble a completed multi-segment cached URL into a single contiguous `complete.data` file.
    pub fn assemble_complete_file(&self, url: &Url) -> Result<Option<PathBuf>, StreamCacheError> {
        let (_, key) = self.config.cache_key_for_url(url);
        self.store.assemble_complete_file(&key)
    }

    pub fn cache_item_by_url(&self, url: &Url) -> Option<CacheItem> {
        let (_, key) = self.config.cache_key_for_url(url);
        self.store.cache_item(&key)
    }

    /// Speculatively prefetch uncached HLS media segments via single-flight coordinator.
    pub fn prefetch_hls_segments(&self, urls: &[Url], headers: &HeaderMap) {
        let Some(transport) = self.transport.read().clone() else {
            return;
        };
        for url in urls {
            let (canonical, key) = self.config.cache_key_for_url(url);
            if let Some(snap) = self.store.snapshot(&key) {
                if let Some(total) = snap.total_length {
                    if total == 0
                        || snap.range_set.covers(streamcache_core::ByteRange {
                            start: 0,
                            end: total - 1,
                        })
                    {
                        continue;
                    }
                }
            }
            let spec = streamcache_downloader::JobSpec {
                cache_key: key,
                canonical_url: canonical,
                request_url: url.clone(),
                range: streamcache_core::NetworkRange::Full,
                headers: headers.clone(),
                persist: true,
            };
            self.coordinator
                .prefetch_detached(Arc::clone(&transport), spec);
        }
    }

    pub fn delete_cache_by_url(&self, url: &Url) -> Result<(), StreamCacheError> {
        let (_, key) = self.config.cache_key_for_url(url);
        let cancelled = self.coordinator.cancel_background_jobs_for(&key);
        if cancelled > 0 && can_block_briefly() {
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
            while self.store.is_unit_working(&key) && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        self.store.delete_url(&key)
    }

    pub fn delete_all_caches(&self) -> Result<(), StreamCacheError> {
        let cancelled = self.coordinator.cancel_background_jobs();
        if cancelled > 0 && can_block_briefly() {
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
            while self.store.active_working_units() > 0 && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(1));
            }
        }
        self.store.delete_all()
    }

    pub async fn delete_all_caches_async(&self) -> Result<(), StreamCacheError> {
        let cancelled = self.coordinator.cancel_background_jobs();
        if cancelled > 0 {
            let deadline = std::time::Instant::now() + std::time::Duration::from_millis(100);
            while self.store.active_working_units() > 0 && std::time::Instant::now() < deadline {
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        }
        self.store.delete_all()
    }

    pub fn flush_metadata(&self) -> Result<(), StreamCacheError> {
        self.store.flush_all()
    }

    pub fn flush_due_metadata(&self) -> Result<(), StreamCacheError> {
        self.store.flush_due(now_ms(), false)
    }

    pub fn on_background(&self) -> Result<(), StreamCacheError> {
        self.store.flush_all()
    }

    pub fn on_foreground(&self) {
        let _ = self.store.flush_due(now_ms(), false);
    }
}

/// Returns `false` only when called directly on a single-threaded Tokio runtime
/// where `std::thread::sleep` would starve the cancelled background task itself.
fn can_block_briefly() -> bool {
    match tokio::runtime::Handle::try_current() {
        Ok(h) => h.runtime_flavor() != tokio::runtime::RuntimeFlavor::CurrentThread,
        Err(_) => true,
    }
}
