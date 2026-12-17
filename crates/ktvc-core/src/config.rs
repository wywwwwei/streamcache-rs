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
pub const FORWARDED_REQUEST_HEADERS: &[&str] = &[
    "user-agent",
    "accept",
    "accept-encoding",
    "accept-language",
    "if-range",
];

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
    pub preload_concurrency: u8,
    pub preload_all_renditions: bool,
    pub continue_on_error: bool,
    pub max_playlist_bytes: usize,
}

impl Default for HlsConfig {
    fn default() -> Self {
        Self {
            cache_vod_playlists: true,
            cache_live_playlists: false,
            preload_concurrency: 2,
            preload_all_renditions: false,
            continue_on_error: false,
            max_playlist_bytes: 8 * 1024 * 1024, // 8 MiB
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

/// Global configuration for `ktvhttpcache-rs`.
#[derive(Clone)]
pub struct Config {
    pub bind_host: BindHost,
    pub port: u16,
    pub cache_dir: PathBuf,
    pub max_cache_bytes: u64,
    pub acceptable_content_types: Vec<ContentTypeRule>,
    pub passthrough_unaccepted: bool,
    pub download_timeout_ms: u64,
    pub metadata_flush_debounce_ms: u64,
    pub max_prefetch_network_sources: u8,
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
            .field("port", &self.port)
            .field("cache_dir", &self.cache_dir)
            .field("max_cache_bytes", &self.max_cache_bytes)
            .field("passthrough_unaccepted", &self.passthrough_unaccepted)
            .field("download_timeout_ms", &self.download_timeout_ms)
            .field("hls", &self.hls)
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
            port: 0,
            cache_dir: cache_dir.into(),
            max_cache_bytes: 500 * 1024 * 1024,
            acceptable_content_types: Self::default_acceptable_content_types(),
            passthrough_unaccepted: false,
            download_timeout_ms: 30_000,
            metadata_flush_debounce_ms: 3_000,
            max_prefetch_network_sources: 1,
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
            return true;
        };
        if self.acceptable_content_types.is_empty() {
            return true;
        }
        self.acceptable_content_types.iter().any(|r| r.matches(ct))
    }

    /// Compute canonical URL (via optional `UrlMapper`) and lowercase hex SHA-256 key.
    pub fn cache_key_for_url(&self, url: &Url) -> (Url, String) {
        let mapped = match &self.url_mapper {
            Some(mapper) => {
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    mapper.canonicalize(url)
                }));
                match res {
                    Ok(u) => u,
                    Err(_) => {
                        tracing::warn!("url_mapper panicked; falling back to original URL");
                        url.clone()
                    }
                }
            }
            None => url.clone(),
        };
        let key = url_key(&mapped);
        (mapped, key)
    }
}

/// Compute lowercase hex SHA-256 cache key for a URL.
pub fn url_key(url: &Url) -> String {
    let mut hasher = Sha256::new();
    hasher.update(url.as_str().as_bytes());
    hex::encode(hasher.finalize())
}

/// Current Unix timestamp in milliseconds.
pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}
