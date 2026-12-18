use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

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
use tracing_subscriber::prelude::*;
use tracing_subscriber::{reload, EnvFilter};
use url::Url;

uniffi::setup_scaffolding!();

static LOG_RELOAD_HANDLE: OnceLock<reload::Handle<EnvFilter, tracing_subscriber::Registry>> =
    OnceLock::new();

/// Runtime log verbosity for Rust internals (usable in `--release` mobile builds).
#[derive(Debug, Clone, Copy, PartialEq, Eq, uniffi::Enum)]
pub enum LogLevelFfi {
    Off,
    Error,
    Warn,
    Info,
    Debug,
    Trace,
}

impl From<LogLevelFfi> for EnvFilter {
    fn from(level: LogLevelFfi) -> Self {
        match level {
            LogLevelFfi::Off => EnvFilter::new("off"),
            LogLevelFfi::Error => EnvFilter::new("error"),
            LogLevelFfi::Warn => EnvFilter::new("warn"),
            LogLevelFfi::Info => EnvFilter::new("info"),
            // Keep UniFFI's per-chunk FFI call trace at INFO so DEBUG logs stay readable
            LogLevelFfi::Debug => EnvFilter::new("debug,streamcache_uniffi=info"),
            LogLevelFfi::Trace => EnvFilter::new("trace"),
        }
    }
}

fn apply_log_level(level: LogLevelFfi) {
    let filter: EnvFilter = level.into();
    if let Some(handle) = LOG_RELOAD_HANDLE.get() {
        let _ = handle.reload(filter);
        return;
    }
    let (layer, handle) = reload::Layer::new(filter);
    let fmt_layer = tracing_subscriber::fmt::layer()
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .with_target(true)
        .compact();
    if tracing_subscriber::registry()
        .with(layer)
        .with(fmt_layer)
        .try_init()
        .is_ok()
    {
        let _ = LOG_RELOAD_HANDLE.set(handle);
    }
}

/// Update Rust tracing log verbosity at runtime.
#[uniffi::export]
pub fn set_streamcache_log_level(level: LogLevelFfi) {
    guard_ffi_infallible((), || apply_log_level(level));
}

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

fn guard_ffi_infallible<T, F>(default: T, f: F) -> T
where
    F: FnOnce() -> T,
{
    catch_unwind(AssertUnwindSafe(f)).unwrap_or(default)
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
    pub advertise_host: Option<String>,
    pub port: u16,
    pub max_cache_bytes: u64,
    pub download_timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub follow_redirects: bool,
    pub allow_missing_content_type: bool,
    pub passthrough_unaccepted: bool,
    pub cache_vod_playlists: bool,
    pub cache_live_playlists: bool,
    pub live_playlist_ttl_ms: u64,
    pub hls_preload_concurrency: u8,
    pub session_token: Option<String>,
    pub extra_request_headers: HashMap<String, String>,
    pub log_level: LogLevelFfi,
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
    pub idle_timeout_ms: u64,
    pub follow_redirects: bool,
}

/// Callback interface implemented by Swift (`URLSession`) or Kotlin (`OkHttp`).
#[uniffi::export(callback_interface)]
pub trait TransportCallback: Send + Sync {
    fn start_request(&self, request_id: u64, request: UpstreamRequestFfi);
    fn cancel_request(&self, request_id: u64);
    fn resume_request(&self, request_id: u64);
}

/// Bridges `streamcache_core::Transport` calls to a foreign `TransportCallback`
/// with idempotent cancellation & cleanup of `active` entries (P1-6).
pub struct FfiTransportBridge {
    callback: Arc<dyn TransportCallback>,
    next_id: AtomicU64,
    active: Arc<Mutex<HashMap<u64, Arc<dyn TransportEvents>>>>,
}

impl FfiTransportBridge {
    pub fn new(callback: Arc<dyn TransportCallback>) -> Arc<Self> {
        Arc::new(Self {
            callback,
            next_id: AtomicU64::new(1),
            active: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn active_count(&self) -> usize {
        self.active.lock().len()
    }

    /// Cancel and drain all active requests (called on `set_transport` replacement or `close`).
    pub fn cancel_all(&self) {
        let drained: Vec<(u64, Arc<dyn TransportEvents>)> = self.active.lock().drain().collect();
        for (id, events) in drained {
            self.callback.cancel_request(id);
            events.on_complete(Err(TransportError::Cancelled));
        }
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
            if let Some(ev) = self.active.lock().remove(&request_id) {
                ev.on_complete(Err(TransportError::InvalidResponse(format!(
                    "invalid final_url: {final_url}"
                ))));
            }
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
        // Unknown / already-cancelled request_id returns Continue so stale callbacks never stall (P1-6)
        let Some(events) = events else {
            return FlowControl::Continue;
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
    active: Arc<Mutex<HashMap<u64, Arc<dyn TransportEvents>>>>,
}

impl TransportTask for FfiTransportTask {
    fn cancel(&self) {
        // Idempotently remove from active and guarantee terminal Cancelled event (P1-6)
        let removed = self.active.lock().remove(&self.request_id);
        self.callback.cancel_request(self.request_id);
        if let Some(events) = removed {
            events.on_complete(Err(TransportError::Cancelled));
        }
    }

    fn resume(&self) {
        if self.active.lock().contains_key(&self.request_id) {
            self.callback.resume_request(self.request_id);
        }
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
            idle_timeout_ms: request.idle_timeout_ms,
            follow_redirects: request.follow_redirects,
        };

        self.callback.start_request(request_id, ffi_req);
        Ok(Box::new(FfiTransportTask {
            request_id,
            callback: Arc::clone(&self.callback),
            active: Arc::clone(&self.active),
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
        guard_ffi_infallible(0.0, || self.inner.progress())
    }

    pub fn cancel(&self) {
        guard_ffi_infallible((), || self.inner.cancel());
    }

    pub fn is_finished(&self) -> bool {
        guard_ffi_infallible(true, || self.inner.is_finished())
    }

    /// Blocking wait for preload completion. Do NOT call on the UI/main thread
    /// or inside a Tokio worker thread; prefer polling `is_finished()` / `progress()`
    /// from a background queue.
    pub fn wait(&self) -> Result<(), StreamCacheFfiError> {
        guard_ffi(|| {
            if tokio::runtime::Handle::try_current().is_ok() {
                return Err(StreamCacheFfiError::Error {
                    code: "INVALID_THREAD".into(),
                    message:
                        "LoaderHandleFfi::wait() cannot be called from an async runtime thread"
                            .into(),
                });
            }
            self.rt.block_on(self.inner.wait()).map_err(Into::into)
        })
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
            apply_log_level(config.log_level);
            let rt = Arc::new(
                tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .thread_name("streamcache-worker")
                    .build()
                    .map_err(|e| StreamCacheError::Internal(format!("tokio runtime: {e}")))?,
            );

            let mut core_cfg = Config::new(config.cache_dir);
            core_cfg.bind_host = config.bind_host.into();
            core_cfg.advertise_host = config.advertise_host;
            core_cfg.port = config.port;
            core_cfg.max_cache_bytes = config.max_cache_bytes;
            core_cfg.download_timeout_ms = config.download_timeout_ms;
            core_cfg.idle_timeout_ms = config.idle_timeout_ms.max(1_000);
            core_cfg.follow_redirects = config.follow_redirects;
            core_cfg.allow_missing_content_type = config.allow_missing_content_type;
            core_cfg.passthrough_unaccepted = config.passthrough_unaccepted;
            core_cfg.hls.cache_vod_playlists = config.cache_vod_playlists;
            core_cfg.hls.cache_live_playlists = config.cache_live_playlists;
            core_cfg.hls.live_playlist_ttl_ms = config.live_playlist_ttl_ms;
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
        guard_ffi_infallible((), || {
            let mut guard = self.bridge.lock();
            // Cancel and clean up any active requests on previous bridge (P1-6)
            if let Some(old) = guard.take() {
                old.cancel_all();
            }
            match transport {
                Some(cb) => {
                    let b = FfiTransportBridge::new(Arc::from(cb));
                    self.engine.set_transport(Some(b.clone()));
                    *guard = Some(b);
                }
                None => {
                    self.engine.set_transport(None);
                }
            }
        });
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
        guard_ffi_infallible((), || {
            if let Some(srv) = self.proxy.lock().take() {
                srv.stop();
            }
        });
    }

    /// Explicit lifecycle teardown: stops proxy, cancels in-flight transport tasks,
    /// and flushes all dirty metadata to disk.
    pub fn close(&self) -> Result<(), StreamCacheFfiError> {
        guard_ffi(|| {
            if let Some(srv) = self.proxy.lock().take() {
                srv.stop();
            }
            if let Some(old) = self.bridge.lock().take() {
                old.cancel_all();
            }
            self.engine.set_transport(None);
            self.engine.flush_metadata().map_err(Into::into)
        })
    }

    pub fn is_running(&self) -> bool {
        guard_ffi_infallible(false, || {
            self.proxy
                .lock()
                .as_ref()
                .map(|s| s.is_running())
                .unwrap_or(false)
        })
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
            let _enter = self.rt.enter();
            let handle = self.engine.preload(req);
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
            let _enter = self.rt.enter();
            let handle = self.engine.preload_hls(parsed, hmap);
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
        guard_ffi_infallible(Vec::new(), || {
            self.engine
                .store()
                .all_items()
                .into_iter()
                .map(Into::into)
                .collect()
        })
    }

    pub fn total_cache_bytes(&self) -> u64 {
        guard_ffi_infallible(0, || self.engine.store().total_cache_bytes())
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
        guard_ffi_infallible((), || self.engine.on_foreground());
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
        guard_ffi_infallible((), || {
            let bridge = self.bridge.lock().clone();
            if let Some(b) = bridge {
                b.on_response(request_id, status, final_url, headers);
            }
        });
    }

    pub fn transport_on_chunk(&self, request_id: u64, data: Vec<u8>) -> FlowControlFfi {
        guard_ffi_infallible(FlowControlFfi::Continue, || {
            let bridge = self.bridge.lock().clone();
            match bridge {
                Some(b) => b.on_chunk(request_id, data).into(),
                None => FlowControlFfi::Continue,
            }
        })
    }

    pub fn transport_on_complete(&self, request_id: u64, error: Option<String>) {
        guard_ffi_infallible((), || {
            let bridge = self.bridge.lock().clone();
            if let Some(b) = bridge {
                b.on_complete(request_id, error);
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicBool;
    use tempfile::TempDir;

    struct NoopTransport;
    impl TransportCallback for NoopTransport {
        fn start_request(&self, _request_id: u64, _request: UpstreamRequestFfi) {}
        fn cancel_request(&self, _request_id: u64) {}
        fn resume_request(&self, _request_id: u64) {}
    }

    struct RecordingEvents {
        completed: AtomicBool,
    }
    impl TransportEvents for RecordingEvents {
        fn on_response(&self, _meta: UpstreamResponseMeta) {}
        fn on_chunk(&self, _chunk: Bytes) -> FlowControl {
            FlowControl::Continue
        }
        fn on_complete(&self, _result: Result<(), TransportError>) {
            self.completed.store(true, Ordering::SeqCst);
        }
    }

    #[test]
    fn ffi_lifecycle_cancel_cleans_active_and_unknown_chunk_returns_continue() {
        let dir = TempDir::new().unwrap();
        let cache = StreamCacheEngine::new(StreamCacheConfig {
            cache_dir: dir.path().to_string_lossy().into_owned(),
            bind_host: BindHostFfi::Localhost,
            advertise_host: None,
            port: 0,
            max_cache_bytes: 10 * 1024 * 1024,
            download_timeout_ms: 5_000,
            idle_timeout_ms: 5_000,
            follow_redirects: true,
            allow_missing_content_type: false,
            passthrough_unaccepted: false,
            cache_vod_playlists: true,
            cache_live_playlists: false,
            live_playlist_ttl_ms: 2_000,
            hls_preload_concurrency: 2,
            session_token: None,
            extra_request_headers: HashMap::new(),
            log_level: LogLevelFfi::Warn,
        })
        .unwrap();

        cache.set_transport(Some(Box::new(NoopTransport)));

        // Out-of-order / unknown request_id events must not panic and on_chunk returns Continue
        cache.transport_on_response(999, 200, "https://example.com/a.mp4".into(), HashMap::new());
        assert_eq!(
            cache.transport_on_chunk(999, vec![1, 2, 3]),
            FlowControlFfi::Continue
        );
        cache.transport_on_complete(999, Some("cancelled".into()));

        // Bridge task cancel cleans active table immediately even without external on_complete
        let bridge = FfiTransportBridge::new(Arc::new(NoopTransport));
        let ev = Arc::new(RecordingEvents {
            completed: AtomicBool::new(false),
        });
        let task = bridge
            .start(
                UpstreamRequest {
                    url: Url::parse("https://example.com/a.mp4").unwrap(),
                    headers: HeaderMap::new(),
                    range: None,
                    timeout_ms: 5_000,
                    idle_timeout_ms: 5_000,
                    follow_redirects: true,
                },
                ev.clone(),
            )
            .unwrap();
        assert_eq!(bridge.active_count(), 1);
        task.cancel();
        assert_eq!(bridge.active_count(), 0);
        assert!(ev.completed.load(Ordering::SeqCst));

        let info = cache.start_proxy().unwrap();
        assert!(cache.is_running());
        assert!(info.base_url.starts_with("http://127.0.0.1:"));

        let proxied = cache
            .proxy_url("https://example.com/video.mp4".into())
            .unwrap();
        assert!(proxied.contains("/v1/"));
        assert!(proxied.ends_with("/video.mp4"));

        cache.close().unwrap();
        assert!(!cache.is_running());
    }
}
