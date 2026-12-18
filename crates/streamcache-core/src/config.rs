use std::path::PathBuf;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use url::Url;

/// Current on-disk metadata schema version.
pub const UNIT_META_SCHEMA_VERSION: u32 = 1;

/// Whitelisted upstream response headers persisted per cache unit.
pub const STORED_RESPONSE_HEADERS: &[&str] = &["accept-ranges", "content-type", "server"];

/// Whitelisted client request headers forwarded upstream.
/// Note: `accept-encoding` is intentionally excluded (we request `identity`
/// so byte-range caching always operates on uncompressed representations).
pub const FORWARDED_REQUEST_HEADERS: &[&str] =
    &["user-agent", "accept", "accept-language", "if-range"];

/// On-disk metadata for a cached URL unit.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UnitMeta {
    pub schema_version: u32,
    pub key: String,
    pub original_url: String,
    #[serde(default)]
    pub final_url: Option<String>,
    pub total_length: Option<u64>,
    #[serde(default)]
    pub headers: Vec<(String, String)>,
    #[serde(default)]
    pub items: Vec<SegmentItem>,
    #[serde(default)]
    pub complete_file: Option<String>,
    pub created_at_ms: u64,
    pub updated_at_ms: u64,
}

/// Metadata for a single sparse cached segment file (`<offset>.seg`).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SegmentItem {
    pub offset: u64,
    #[serde(default)]
    pub file_offset: u64,
    pub file: String,
    pub len: u64,
    pub expected_len: u64,
    pub created_at_ms: u64,
    pub complete: bool,
}

/// Read-only summary of a cached URL returned by cache query APIs.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CacheItem {
    pub key: String,
    pub original_url: String,
    pub total_len: Option<u64>,
    pub cached_len: u64,
    pub valid_ranges: Vec<(u64, u64)>,
    pub complete: bool,
    pub complete_file_path: Option<PathBuf>,
}

/// Running proxy server metadata.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProxyInfo {
    pub bind_addr: String,
    pub base_url: String,
    pub session_token: String,
}

/// Bind address mode for the local HTTP proxy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BindHost {
    /// `127.0.0.1` (default, safest for local playback).
    Localhost,
    /// `0.0.0.0` (for AirPlay / LAN devices; requires session token & iOS local network permission).
    Lan,
}

impl BindHost {
    pub fn ip_str(&self) -> &'static str {
        match self {
            Self::Localhost => "127.0.0.1",
            Self::Lan => "0.0.0.0",
        }
    }
}

/// Content-Type acceptance rule (case-insensitive).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentTypeRule {
    Prefix(String),
    Exact(String),
}

impl ContentTypeRule {
    pub fn matches(&self, content_type: &str) -> bool {
        // Strip parameters like `; charset=utf-8`
        let mime = content_type
            .split(';')
            .next()
            .unwrap_or(content_type)
            .trim()
            .to_ascii_lowercase();
        match self {
            Self::Prefix(p) => mime.starts_with(&p.to_ascii_lowercase()),
            Self::Exact(e) => mime == e.to_ascii_lowercase(),
        }
    }
}

/// HLS-specific caching and preloading configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlsConfig {
    pub cache_vod_playlists: bool,
    pub cache_live_playlists: bool,
    pub live_playlist_ttl_ms: u64,
    pub preload_concurrency: u8,
    pub preload_all_renditions: bool,
    pub continue_on_error: bool,
    pub max_playlist_bytes: usize,
    /// Number of initial VOD media segments to speculatively prefetch when a
    /// media playlist is served (0 disables predictive HLS prefetch).
    pub prefetch_segments: u8,
}

impl Default for HlsConfig {
    fn default() -> Self {
        Self {
            cache_vod_playlists: true,
            cache_live_playlists: false,
            live_playlist_ttl_ms: 2_000,
            preload_concurrency: 2,
            preload_all_renditions: false,
            continue_on_error: false,
            max_playlist_bytes: 8 * 1024 * 1024, // 8 MiB
            prefetch_segments: 2,
        }
    }
}

/// Optional URL normalizer used before computing cache keys.
pub trait UrlMapper: Send + Sync {
    fn canonicalize(&self, url: &Url) -> Url;
}

/// Default identity URL mapper.
#[derive(Debug, Default)]
pub struct IdentityUrlMapper;

impl UrlMapper for IdentityUrlMapper {
    fn canonicalize(&self, url: &Url) -> Url {
        url.clone()
    }
}

/// Global configuration for `streamcache-rs`.
#[derive(Clone)]
pub struct Config {
    pub bind_host: BindHost,
    pub advertise_host: Option<String>,
    pub port: u16,
    pub cache_dir: PathBuf,
    pub max_cache_bytes: u64,
    pub acceptable_content_types: Vec<ContentTypeRule>,
    pub allow_missing_content_type: bool,
    pub passthrough_unaccepted: bool,
    pub download_timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub follow_redirects: bool,
    pub metadata_flush_debounce_ms: u64,
    pub max_prefetch_network_sources: u8,
    /// Minimum upstream fetch window for small closed Range requests (e.g. AVPlayer
    /// `bytes=0-1` probe or 64 KiB seek probes). Widens upstream fetches up to this
    /// size while still returning the exact requested bytes to the client.
    /// Set to `0` to disable range widening.
    pub min_fetch_window_bytes: u64,
    /// In-memory LRU hot-block cache budget for frequently read small blocks &
    /// playlists (0 disables the in-memory layer).
    pub memory_cache_bytes: usize,
    pub stream_buffer_high_water: usize,
    pub hls: HlsConfig,
    pub extra_request_headers: Vec<(String, String)>,
    pub session_token: Option<String>,
    pub url_mapper: Option<Arc<dyn UrlMapper>>,
    pub fsync_metadata: bool,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Config")
            .field("bind_host", &self.bind_host)
            .field("advertise_host", &self.advertise_host)
            .field("port", &self.port)
            .field("cache_dir", &self.cache_dir)
            .field("max_cache_bytes", &self.max_cache_bytes)
            .field(
                "allow_missing_content_type",
                &self.allow_missing_content_type,
            )
            .field("passthrough_unaccepted", &self.passthrough_unaccepted)
            .field("download_timeout_ms", &self.download_timeout_ms)
            .field("idle_timeout_ms", &self.idle_timeout_ms)
            .field("follow_redirects", &self.follow_redirects)
            .field(
                "metadata_flush_debounce_ms",
                &self.metadata_flush_debounce_ms,
            )
            .field(
                "max_prefetch_network_sources",
                &self.max_prefetch_network_sources,
            )
            .field("min_fetch_window_bytes", &self.min_fetch_window_bytes)
            .field("memory_cache_bytes", &self.memory_cache_bytes)
            .field("stream_buffer_high_water", &self.stream_buffer_high_water)
            .field("hls", &self.hls)
            .field("fsync_metadata", &self.fsync_metadata)
            .finish()
    }
}

impl Config {
    pub fn default_acceptable_content_types() -> Vec<ContentTypeRule> {
        vec![
            ContentTypeRule::Prefix("video/".into()),
            ContentTypeRule::Prefix("audio/".into()),
            ContentTypeRule::Prefix("text/".into()),
            ContentTypeRule::Exact("application/x-mpegurl".into()),
            ContentTypeRule::Exact("vnd.apple.mpegurl".into()),
            ContentTypeRule::Exact("application/vnd.apple.mpegurl".into()),
            ContentTypeRule::Exact("application/mp4".into()),
            ContentTypeRule::Exact("application/octet-stream".into()),
            ContentTypeRule::Exact("binary/octet-stream".into()),
        ]
    }

    pub fn new(cache_dir: impl Into<PathBuf>) -> Self {
        Self {
            bind_host: BindHost::Localhost,
            advertise_host: None,
            port: 0,
            cache_dir: cache_dir.into(),
            max_cache_bytes: 500 * 1024 * 1024,
            acceptable_content_types: Self::default_acceptable_content_types(),
            allow_missing_content_type: false,
            passthrough_unaccepted: false,
            download_timeout_ms: 30_000,
            idle_timeout_ms: 30_000,
            follow_redirects: true,
            metadata_flush_debounce_ms: 3_000,
            max_prefetch_network_sources: 1,
            min_fetch_window_bytes: 512 * 1024,
            memory_cache_bytes: 8 * 1024 * 1024,
            stream_buffer_high_water: 2 * 1024 * 1024,
            hls: HlsConfig::default(),
            extra_request_headers: Vec::new(),
            session_token: None,
            url_mapper: None,
            fsync_metadata: false,
        }
    }

    /// Check whether a `Content-Type` header is allowed to be cached.
    pub fn is_content_type_acceptable(&self, content_type: Option<&str>) -> bool {
        let Some(ct) = content_type else {
            return self.allow_missing_content_type;
        };
        if self.acceptable_content_types.is_empty() {
            return true;
        }
        self.acceptable_content_types.iter().any(|r| r.matches(ct))
    }

    /// Compute canonical URL (stripping fragment + optional `UrlMapper`) and lowercase hex SHA-256 key.
    pub fn cache_key_for_url(&self, url: &Url) -> (Url, String) {
        let mut stripped = url.clone();
        stripped.set_fragment(None);
        let mapped = match &self.url_mapper {
            Some(mapper) => {
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    mapper.canonicalize(&stripped)
                }));
                match res {
                    Ok(mut u) => {
                        u.set_fragment(None);
                        u
                    }
                    Err(_) => {
                        tracing::warn!("url_mapper panicked; falling back to original URL");
                        stripped
                    }
                }
            }
            None => stripped,
        };
        let key = url_key(&mapped);
        (mapped, key)
    }
}

/// Compute lowercase hex SHA-256 cache key for a URL (ignoring fragment).
pub fn url_key(url: &Url) -> String {
    let mut normalized = url.clone();
    normalized.set_fragment(None);
    let mut hasher = Sha256::new();
    hasher.update(normalized.as_str().as_bytes());
    hex::encode(hasher.finalize())
}

/// Current Unix timestamp in milliseconds.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
