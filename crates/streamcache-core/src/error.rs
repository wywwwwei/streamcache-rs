use thiserror::Error;

/// Error returned when parsing or normalizing HTTP byte ranges.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum RangeError {
    #[error("malformed range header")]
    Malformed,
    #[error("multiple byte ranges are not supported")]
    MultipleRangesUnsupported,
    #[error("range not satisfiable for total length {total}")]
    Unsatisfiable { total: u64 },
}

/// Transport-layer failure reported by platform or HTTP adapters.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum TransportError {
    #[error("connect error: {0}")]
    Connect(String),
    #[error("request timed out")]
    Timeout,
    #[error("tls error: {0}")]
    Tls(String),
    #[error("unexpected upstream HTTP status {0}")]
    HttpStatus(u16),
    #[error("request cancelled")]
    Cancelled,
    #[error("invalid upstream response: {0}")]
    InvalidResponse(String),
    #[error("transport I/O error: {0}")]
    Io(String),
}

/// Unified error model across all streamcache-rs crates and FFI boundary.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum StreamCacheError {
    #[error("malformed URL: {0}")]
    MalformedUrl(String),
    #[error("invalid proxy route: {0}")]
    InvalidRoute(String),
    #[error("forbidden: {0}")]
    Forbidden(String),
    #[error("malformed range header")]
    RangeMalformed,
    #[error("range unsatisfiable (total={total})")]
    RangeUnsatisfiable { total: u64 },
    #[error("unacceptable content type: {0}")]
    UnacceptableContentType(String),
    #[error("upstream returned status {0}")]
    UpstreamStatus(u16),
    #[error("upstream request timed out")]
    UpstreamTimeout,
    #[error("upstream request cancelled")]
    UpstreamCancelled,
    #[error("upstream does not support range requests")]
    RangeNotSupported,
    #[error("invalid upstream response: {0}")]
    InvalidResponse(String),
    #[error("transport error: {0}")]
    Transport(String),
    #[error("content length mismatch: expected {expected}, actual {actual}")]
    LengthMismatch { expected: u64, actual: u64 },
    #[error("cache capacity exceeded")]
    CacheFull,
    #[error("disk I/O error: {0}")]
    DiskIo(String),
    #[error("corrupt cache data: {0}")]
    CorruptCache(String),
    #[error("HLS playlist error: {0}")]
    HlsParse(String),
    #[error("resource is currently busy")]
    Busy,
    #[error("internal error: {0}")]
    Internal(String),
}

impl StreamCacheError {
    /// Stable machine-readable error code for FFI and diagnostics.
    pub fn code(&self) -> &'static str {
        match self {
            Self::MalformedUrl(_) => "MALFORMED_URL",
            Self::InvalidRoute(_) => "INVALID_ROUTE",
            Self::Forbidden(_) => "FORBIDDEN",
            Self::RangeMalformed => "RANGE_MALFORMED",
            Self::RangeUnsatisfiable { .. } => "RANGE_UNSATISFIABLE",
            Self::UnacceptableContentType(_) => "UNACCEPTABLE_CONTENT_TYPE",
            Self::UpstreamStatus(_) => "UPSTREAM_STATUS",
            Self::UpstreamTimeout => "UPSTREAM_TIMEOUT",
            Self::UpstreamCancelled => "UPSTREAM_CANCELLED",
            Self::RangeNotSupported => "RANGE_NOT_SUPPORTED",
            Self::InvalidResponse(_) => "INVALID_RESPONSE",
            Self::Transport(_) => "TRANSPORT",
            Self::LengthMismatch { .. } => "LENGTH_MISMATCH",
            Self::CacheFull => "CACHE_FULL",
            Self::DiskIo(_) => "DISK_IO",
            Self::CorruptCache(_) => "CORRUPT_CACHE",
            Self::HlsParse(_) => "HLS_PARSE",
            Self::Busy => "BUSY",
            Self::Internal(_) => "INTERNAL",
        }
    }
}

impl From<RangeError> for StreamCacheError {
    fn from(err: RangeError) -> Self {
        match err {
            RangeError::Malformed | RangeError::MultipleRangesUnsupported => Self::RangeMalformed,
            RangeError::Unsatisfiable { total } => Self::RangeUnsatisfiable { total },
        }
    }
}

impl From<TransportError> for StreamCacheError {
    fn from(err: TransportError) -> Self {
        match err {
            TransportError::Timeout => Self::UpstreamTimeout,
            TransportError::Cancelled => Self::UpstreamCancelled,
            TransportError::HttpStatus(code) => Self::UpstreamStatus(code),
            other => Self::Transport(other.to_string()),
        }
    }
}

impl From<std::io::Error> for StreamCacheError {
    fn from(err: std::io::Error) -> Self {
        Self::DiskIo(err.to_string())
    }
}
