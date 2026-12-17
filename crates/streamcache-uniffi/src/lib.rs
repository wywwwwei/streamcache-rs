use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use streamcache_core::{
    BindHost, CacheItem, Config, ContentRange, FlowControl, HeaderMap, ProxyInfo, RangeSpec,
    RequestedRange, StreamCacheError, Transport, TransportError, TransportEvents, TransportTask,
    UpstreamRequest, UpstreamResponseMeta,
};
use streamcache_engine::{CacheEngine, DataRequest, LoaderHandle};
use streamcache_proxy::ProxyServer;
use tokio::runtime::Runtime;
use url::Url;

uniffi::setup_scaffolding!();

/// Error type exposed over UniFFI.
#[derive(Debug, thiserror::Error, uniffi::Error)]
pub enum StreamCacheFfiError {
    #[error("[{code}] {message}")]
    Error { code: String, message: String },
}

impl From<StreamCacheError> for StreamCacheFfiError {
    fn from(err: StreamCacheError) -> Self {
        Self::Error {
            code: err.code().to_string(),
            message: err.to_string(),
        }
    }
}

fn guard_ffi<T, F>(f: F) -> Result<T, StreamCacheFfiError>
where
    F: FnOnce() -> Result<T, StreamCacheFfiError>,
{
    match catch_unwind(AssertUnwindSafe(f)) {
        Ok(res) => res,
        Err(_) => Err(StreamCacheFfiError::Error {
            code: "PANIC".to_string(),
            message: "internal panic caught at FFI boundary".to_string(),
        }),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum FlowControlFfi {
    Continue,
    Pause,
}

impl From<FlowControl> for FlowControlFfi {
    fn from(fc: FlowControl) -> Self {
        match fc {
            FlowControl::Continue => Self::Continue,
            FlowControl::Pause => Self::Pause,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum BindHostFfi {
    Localhost,
    Lan,
}

impl From<BindHostFfi> for BindHost {
    fn from(b: BindHostFfi) -> Self {
        match b {
            BindHostFfi::Localhost => BindHost::Localhost,
            BindHostFfi::Lan => BindHost::Lan,
        }
    }
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct StreamCacheConfig {
    pub cache_dir: String,
    pub bind_host: BindHostFfi,
    pub port: u16,
    pub max_cache_bytes: u64,
    pub download_timeout_ms: u64,
    pub passthrough_unaccepted: bool,
    pub cache_vod_playlists: bool,
    pub cache_live_playlists: bool,
    pub hls_preload_concurrency: u8,
    pub session_token: Option<String>,
    pub extra_request_headers: HashMap<String, String>,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct ProxyInfoFfi {
    pub bind_addr: String,
    pub base_url: String,
    pub session_token: String,
}

impl From<ProxyInfo> for ProxyInfoFfi {
    fn from(p: ProxyInfo) -> Self {
        Self {
            bind_addr: p.bind_addr,
            base_url: p.base_url,
            session_token: p.session_token,
        }
    }
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct ByteSpan {
    pub start: u64,
    pub end: u64,
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct CacheItemFfi {
    pub key: String,
    pub original_url: String,
    pub total_len: Option<u64>,
    pub cached_len: u64,
    pub valid_ranges: Vec<ByteSpan>,
    pub complete: bool,
    pub complete_file_path: Option<String>,
}

impl From<CacheItem> for CacheItemFfi {
    fn from(c: CacheItem) -> Self {
        Self {
            key: c.key,
            original_url: c.original_url,
            total_len: c.total_len,
            cached_len: c.cached_len,
            valid_ranges: c
                .valid_ranges
                .into_iter()
                .map(|(start, end)| ByteSpan { start, end })
                .collect(),
            complete: c.complete,
            complete_file_path: c
                .complete_file_path
                .map(|p| p.to_string_lossy().into_owned()),
        }
    }
}

#[derive(Debug, Clone, uniffi::Record)]
pub struct UpstreamRequestFfi {
    pub url: String,
    pub headers: HashMap<String, String>,
    pub range_start: Option<u64>,
    pub range_end: Option<u64>,
    pub range_suffix: Option<u64>,
    pub timeout_ms: u64,
}

/// Callback interface implemented by Swift (`URLSession`) or Kotlin (`OkHttp`).
#[uniffi::export(callback_interface)]
pub trait TransportCallback: Send + Sync {
    fn start_request(&self, request_id: u64, request: UpstreamRequestFfi);
    fn cancel_request(&self, request_id: u64);
    fn resume_request(&self, request_id: u64);
}

/// Bridges `streamcache_core::Transport` calls to a foreign `TransportCallback` and
/// routes incoming response/chunk/complete events back by `request_id`.
pub struct FfiTransportBridge {
    callback: Arc<dyn TransportCallback>,
    next_id: AtomicU64,
    active: Mutex<HashMap<u64, Arc<dyn TransportEvents>>>,
}

impl FfiTransportBridge {
    pub fn new(callback: Arc<dyn TransportCallback>) -> Arc<Self> {
        Arc::new(Self {
            callback,
            next_id: AtomicU64::new(1),
            active: Mutex::new(HashMap::new()),
        })
    }

    pub fn on_response(
        &self,
        request_id: u64,
        status: u16,
        final_url: String,
        headers: HashMap<String, String>,
    ) {
        let events = self.active.lock().get(&request_id).cloned();
        let Some(events) = events else {
            return;
        };
        let Ok(parsed_url) = Url::parse(&final_url) else {
            events.on_complete(Err(TransportError::InvalidResponse(format!(
                "invalid final_url: {final_url}"
            ))));
            self.active.lock().remove(&request_id);
            return;
        };

        let mut hmap = HeaderMap::new();
        for (k, v) in headers {
            hmap.insert(k, v);
        }
        let content_length = hmap
            .get("content-length")
            .and_then(|s| s.trim().parse::<u64>().ok());
        let content_range = hmap
            .get("content-range")
            .and_then(|s| ContentRange::parse(s).ok());

        events.on_response(UpstreamResponseMeta {
            status,
            final_url: parsed_url,
            headers: hmap,
            content_length,
            content_range,
        });
    }

    pub fn on_chunk(&self, request_id: u64, data: Vec<u8>) -> FlowControl {
        let events = self.active.lock().get(&request_id).cloned();
        let Some(events) = events else {
            return FlowControl::Pause;
        };
        events.on_chunk(Bytes::from(data))
    }

    pub fn on_complete(&self, request_id: u64, error: Option<String>) {
        let events = self.active.lock().remove(&request_id);
        let Some(events) = events else {
            return;
        };
        let res = match error {
            None => Ok(()),
            Some(msg) if msg.eq_ignore_ascii_case("cancelled") => Err(TransportError::Cancelled),
            Some(msg) if msg.eq_ignore_ascii_case("timeout") => Err(TransportError::Timeout),
            Some(msg) => Err(TransportError::Io(msg)),
        };
        events.on_complete(res);
    }
}

struct FfiTransportTask {
    request_id: u64,
    callback: Arc<dyn TransportCallback>,
}

impl TransportTask for FfiTransportTask {
    fn cancel(&self) {
        self.callback.cancel_request(self.request_id);
    }

    fn resume(&self) {
        self.callback.resume_request(self.request_id);
    }
}

impl Transport for FfiTransportBridge {
    fn start(
        &self,
        request: UpstreamRequest,
        events: Arc<dyn TransportEvents>,
    ) -> Result<Box<dyn TransportTask>, TransportError> {
        let request_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        self.active.lock().insert(request_id, events);

        let (range_start, range_end, range_suffix) = match request.range {
            Some(RangeSpec::From { start, end }) => (Some(start), end, None),
            Some(RangeSpec::Suffix(n)) => (None, None, Some(n)),
            None => (None, None, None),
        };

        let mut headers = HashMap::new();
        for (k, v) in request.headers.iter() {
            headers.insert(k.to_string(), v.to_string());
        }

        let ffi_req = UpstreamRequestFfi {
            url: request.url.to_string(),
            headers,
            range_start,
            range_end,
            range_suffix,
            timeout_ms: request.timeout_ms,
        };

        self.callback.start_request(request_id, ffi_req);
        Ok(Box::new(FfiTransportTask {
            request_id,
            callback: Arc::clone(&self.callback),
        }))
    }
}

/// UniFFI handle to an in-flight preload task.
#[derive(uniffi::Object)]
pub struct LoaderHandleFfi {
    inner: LoaderHandle,
    rt: Arc<Runtime>,
}

#[uniffi::export]
impl LoaderHandleFfi {
    pub fn progress(&self) -> f64 {
        self.inner.progress()
    }

    pub fn cancel(&self) {
        self.inner.cancel();
    }

    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }

    pub fn wait(&self) -> Result<(), StreamCacheFfiError> {
        guard_ffi(|| self.rt.block_on(self.inner.wait()).map_err(Into::into))
    }
}

/// Top-level facade exposed to Swift and Kotlin.
#[derive(uniffi::Object)]
pub struct StreamCacheEngine {
    rt: Arc<Runtime>,
    engine: Arc<CacheEngine>,
    proxy: Mutex<Option<ProxyServer>>,
    bridge: Mutex<Option<Arc<FfiTransportBridge>>>,
}

#[uniffi::export]
impl StreamCacheEngine {
    #[uniffi::constructor]
    pub fn new(config: StreamCacheConfig) -> Result<Arc<Self>, StreamCacheFfiError> {
        guard_ffi(|| {
            let rt = Arc::new(
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_name("streamcache-worker")
                    .build()
                    .map_err(|e| StreamCacheError::Internal(format!("tokio runtime: {e}")))?,
            );

            let mut core_cfg = Config::new(config.cache_dir);
            core_cfg.bind_host = config.bind_host.into();
            core_cfg.port = config.port;
            core_cfg.max_cache_bytes = config.max_cache_bytes;
            core_cfg.download_timeout_ms = config.download_timeout_ms;
            core_cfg.passthrough_unaccepted = config.passthrough_unaccepted;
            core_cfg.hls.cache_vod_playlists = config.cache_vod_playlists;
            core_cfg.hls.cache_live_playlists = config.cache_live_playlists;
            core_cfg.hls.preload_concurrency = config.hls_preload_concurrency;
            core_cfg.session_token = config.session_token;
            core_cfg.extra_request_headers = config.extra_request_headers.into_iter().collect();

            let engine = CacheEngine::new(core_cfg, None)?;
            Ok(Arc::new(Self {
                rt,
                engine,
                proxy: Mutex::new(None),
                bridge: Mutex::new(None),
            }))
        })
    }

    pub fn set_transport(&self, transport: Option<Box<dyn TransportCallback>>) {
        let mut guard = self.bridge.lock();
        match transport {
            Some(cb) => {
                let b = FfiTransportBridge::new(Arc::from(cb));
                self.engine.set_transport(Some(b.clone()));
                *guard = Some(b);
            }
            None => {
                self.engine.set_transport(None);
                *guard = None;
            }
        }
    }

    pub fn start_proxy(&self) -> Result<ProxyInfoFfi, StreamCacheFfiError> {
        guard_ffi(|| {
            let mut guard = self.proxy.lock();
            if let Some(ref srv) = *guard {
                if srv.is_running() {
                    return Ok(srv.info().clone().into());
                }
            }
            let srv = self
                .rt
                .block_on(ProxyServer::start(Arc::clone(&self.engine)))?;
            let info: ProxyInfoFfi = srv.info().clone().into();
            *guard = Some(srv);
            Ok(info)
        })
    }

    pub fn stop_proxy(&self) {
        if let Some(srv) = self.proxy.lock().take() {
            srv.stop();
        }
    }

    pub fn is_running(&self) -> bool {
        self.proxy
            .lock()
            .as_ref()
            .map(|s| s.is_running())
            .unwrap_or(false)
    }

    pub fn proxy_url(&self, original_url: String) -> Result<String, StreamCacheFfiError> {
        guard_ffi(|| {
            let parsed = Url::parse(&original_url)
                .map_err(|e| StreamCacheError::MalformedUrl(e.to_string()))?;
            let guard = self.proxy.lock();
            let srv = guard
                .as_ref()
                .ok_or_else(|| StreamCacheError::Internal("proxy server is not running".into()))?;
            srv.proxy_url(&parsed).map_err(Into::into)
        })
    }

    pub fn preload(
        &self,
        url: String,
        headers: HashMap<String, String>,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Result<Arc<LoaderHandleFfi>, StreamCacheFfiError> {
        guard_ffi(|| {
            let parsed =
                Url::parse(&url).map_err(|e| StreamCacheError::MalformedUrl(e.to_string()))?;
            let range = match (start, end) {
                (None, None) => RequestedRange::Full,
                (Some(s), e) => RequestedRange::From { start: s, end: e },
                (None, Some(e)) => RequestedRange::From {
                    start: 0,
                    end: Some(e),
                },
            };
            let req = DataRequest {
                url: parsed,
                range,
                headers: HeaderMap::from_pairs(headers.into_iter().collect()),
            };
            let handle = self.rt.block_on(async { self.engine.preload(req) });
            Ok(Arc::new(LoaderHandleFfi {
                inner: handle,
                rt: Arc::clone(&self.rt),
            }))
        })
    }

    pub fn preload_hls(
        &self,
        url: String,
        headers: HashMap<String, String>,
    ) -> Result<Arc<LoaderHandleFfi>, StreamCacheFfiError> {
        guard_ffi(|| {
            let parsed =
                Url::parse(&url).map_err(|e| StreamCacheError::MalformedUrl(e.to_string()))?;
            let hmap = HeaderMap::from_pairs(headers.into_iter().collect());
            let handle = self
                .rt
                .block_on(async { self.engine.preload_hls(parsed, hmap) });
            Ok(Arc::new(LoaderHandleFfi {
                inner: handle,
                rt: Arc::clone(&self.rt),
            }))
        })
    }

    pub fn cache_item(&self, url: String) -> Result<Option<CacheItemFfi>, StreamCacheFfiError> {
        guard_ffi(|| {
            let parsed =
                Url::parse(&url).map_err(|e| StreamCacheError::MalformedUrl(e.to_string()))?;
            Ok(self.engine.cache_item_by_url(&parsed).map(Into::into))
        })
    }

    pub fn all_cache_items(&self) -> Vec<CacheItemFfi> {
        self.engine
            .store()
            .all_items()
            .into_iter()
            .map(Into::into)
            .collect()
    }

    pub fn total_cache_bytes(&self) -> u64 {
        self.engine.store().total_cache_bytes()
    }

    pub fn set_max_cache_bytes(&self, bytes: u64) -> Result<(), StreamCacheFfiError> {
        guard_ffi(|| {
            self.engine
                .store()
                .set_max_cache_bytes(bytes)
                .map_err(Into::into)
        })
    }

    pub fn delete_cache(&self, url: String) -> Result<(), StreamCacheFfiError> {
        guard_ffi(|| {
            let parsed =
                Url::parse(&url).map_err(|e| StreamCacheError::MalformedUrl(e.to_string()))?;
            self.engine.delete_cache_by_url(&parsed).map_err(Into::into)
        })
    }

    pub fn delete_all_caches(&self) -> Result<(), StreamCacheFfiError> {
        guard_ffi(|| self.engine.store().delete_all().map_err(Into::into))
    }

    pub fn flush_metadata(&self) -> Result<(), StreamCacheFfiError> {
        guard_ffi(|| self.engine.flush_metadata().map_err(Into::into))
    }

    pub fn on_foreground(&self) {
        self.engine.on_foreground();
    }

    pub fn on_background(&self) -> Result<(), StreamCacheFfiError> {
        guard_ffi(|| self.engine.on_background().map_err(Into::into))
    }

    pub fn transport_on_response(
        &self,
        request_id: u64,
        status: u16,
        final_url: String,
        headers: HashMap<String, String>,
    ) {
        let bridge = self.bridge.lock().clone();
        if let Some(b) = bridge {
            b.on_response(request_id, status, final_url, headers);
        }
    }

    pub fn transport_on_chunk(&self, request_id: u64, data: Vec<u8>) -> FlowControlFfi {
        let bridge = self.bridge.lock().clone();
        match bridge {
            Some(b) => b.on_chunk(request_id, data).into(),
            None => FlowControlFfi::Pause,
        }
    }

    pub fn transport_on_complete(&self, request_id: u64, error: Option<String>) {
        let bridge = self.bridge.lock().clone();
        if let Some(b) = bridge {
            b.on_complete(request_id, error);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    struct NoopTransport;
    impl TransportCallback for NoopTransport {
        fn start_request(&self, _request_id: u64, _request: UpstreamRequestFfi) {}
        fn cancel_request(&self, _request_id: u64) {}
        fn resume_request(&self, _request_id: u64) {}
    }

    #[test]
    fn ffi_lifecycle_and_out_of_order_events_do_not_panic() {
        let dir = TempDir::new().unwrap();
        let cache = StreamCacheEngine::new(StreamCacheConfig {
            cache_dir: dir.path().to_string_lossy().into_owned(),
            bind_host: BindHostFfi::Localhost,
            port: 0,
            max_cache_bytes: 10 * 1024 * 1024,
            download_timeout_ms: 5_000,
            passthrough_unaccepted: false,
            cache_vod_playlists: true,
            cache_live_playlists: false,
            hls_preload_concurrency: 2,
            session_token: None,
            extra_request_headers: HashMap::new(),
        })
        .unwrap();

        cache.set_transport(Some(Box::new(NoopTransport)));

        // Out-of-order / unknown request_id events must not panic
        cache.transport_on_response(999, 200, "https://example.com/a.mp4".into(), HashMap::new());
        assert_eq!(
            cache.transport_on_chunk(999, vec![1, 2, 3]),
            FlowControlFfi::Pause
        );
        cache.transport_on_complete(999, Some("cancelled".into()));

        let info = cache.start_proxy().unwrap();
        assert!(cache.is_running());
        assert!(info.base_url.starts_with("http://127.0.0.1:"));

        let proxied = cache
            .proxy_url("https://example.com/video.mp4".into())
            .unwrap();
        assert!(proxied.contains("/v1/"));
        assert!(proxied.ends_with("/video.mp4"));

        cache.stop_proxy();
        assert!(!cache.is_running());
    }
}
