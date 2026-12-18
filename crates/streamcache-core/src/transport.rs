use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use url::Url;

use crate::error::TransportError;
use crate::range::{ContentRange, RangeSpec};

/// Lightweight HTTP header list (case-insensitive lookups) that avoids pulling
/// `http`/`hyper` into `streamcache-core`, `streamcache-cache`, or `streamcache-engine`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeaderMap(pub Vec<(String, String)>);

impl HeaderMap {
    pub fn new() -> Self {
        Self(Vec::new())
    }

    pub fn from_pairs(pairs: Vec<(String, String)>) -> Self {
        Self(pairs)
    }

    pub fn insert(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        let value = value.into();
        if let Some((_, existing)) = self
            .0
            .iter_mut()
            .find(|(k, _)| k.eq_ignore_ascii_case(&name))
        {
            *existing = value;
        } else {
            self.0.push((name, value));
        }
    }

    pub fn get(&self, name: &str) -> Option<&str> {
        self.0
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }

    pub fn remove(&mut self, name: &str) {
        self.0.retain(|(k, _)| !k.eq_ignore_ascii_case(name));
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &str)> {
        self.0.iter().map(|(k, v)| (k.as_str(), v.as_str()))
    }

    pub fn into_vec(self) -> Vec<(String, String)> {
        self.0
    }
}

/// Timeout and redirect options passed to `Transport::start`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransportOptions {
    pub connect_timeout_ms: u64,
    pub header_timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub follow_redirects: bool,
}

impl Default for TransportOptions {
    fn default() -> Self {
        Self {
            connect_timeout_ms: 10_000,
            header_timeout_ms: 30_000,
            idle_timeout_ms: 30_000,
            follow_redirects: true,
        }
    }
}

/// Request issued by the cache engine to the platform `Transport`.
#[derive(Debug, Clone)]
pub struct UpstreamRequest {
    pub url: Url,
    pub headers: HeaderMap,
    pub range: Option<RangeSpec>,
    pub timeout_ms: u64,
    pub idle_timeout_ms: u64,
    pub follow_redirects: bool,
}

/// Response metadata delivered once before any chunks arrive.
#[derive(Debug, Clone)]
pub struct UpstreamResponseMeta {
    pub status: u16,
    pub final_url: Url,
    pub headers: HeaderMap,
    pub content_length: Option<u64>,
    pub content_range: Option<ContentRange>,
}

impl UpstreamResponseMeta {
    /// Extract `content-type` header if present.
    pub fn content_type(&self) -> Option<&str> {
        self.headers.get("content-type")
    }
}

/// Backpressure directive returned from `TransportEvents::on_chunk`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlowControl {
    Continue,
    Pause,
}

/// Pluggable upstream network transport (Swift `URLSession`, Kotlin `OkHttp`,
/// Rust `reqwest`, or in-memory mock for tests).
pub trait Transport: Send + Sync {
    fn start(
        &self,
        request: UpstreamRequest,
        events: Arc<dyn TransportEvents>,
    ) -> Result<Box<dyn TransportTask>, TransportError>;
}

/// Streaming callbacks pushed from the `Transport` into the engine.
pub trait TransportEvents: Send + Sync {
    /// Called exactly once with upstream response headers, before `on_chunk`.
    fn on_response(&self, meta: UpstreamResponseMeta);
    /// Called 0..N times with upstream payload chunks. Returning `Pause` asks
    /// the transport to suspend reading until `TransportTask::resume()` is called.
    fn on_chunk(&self, chunk: Bytes) -> FlowControl;
    /// Called exactly once when the upstream stream finishes or fails.
    fn on_complete(&self, result: Result<(), TransportError>);
}

/// Control handle for an in-flight upstream transport task.
pub trait TransportTask: Send + Sync {
    fn cancel(&self);
    fn resume(&self);
}
