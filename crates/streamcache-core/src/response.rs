use crate::config::Config;
use crate::error::StreamCacheError;
use crate::planner::NetworkRange;
use crate::range::{ByteRange, ContentRange};
use crate::transport::{HeaderMap, UpstreamResponseMeta};

/// Policy governing upstream HTTP response validation.
#[derive(Debug, Clone)]
pub struct ResponsePolicy {
    pub allow_missing_content_type: bool,
    pub passthrough_unaccepted: bool,
    pub reject_encoded_cache: bool,
}

impl ResponsePolicy {
    pub fn from_config(config: &Config) -> Self {
        Self {
            allow_missing_content_type: config.allow_missing_content_type,
            passthrough_unaccepted: config.passthrough_unaccepted,
            reject_encoded_cache: true,
        }
    }
}

/// Validated upstream response metadata normalized for caching and delivery.
#[derive(Debug, Clone)]
pub struct ValidatedResponse {
    pub status: u16,
    pub total_length: Option<u64>,
    pub content_range: Option<ContentRange>,
    /// Start offset in the resource where the upstream body stream begins.
    pub stream_offset: u64,
    /// Expected number of bytes in the upstream body stream, if known.
    pub stream_len: Option<u64>,
    /// If upstream ignored a Range request and returned 200 for the full resource,
    /// `deliver_range` is the slice the downstream client actually requested (if any).
    pub deliver_range: Option<ByteRange>,
    pub content_type: Option<String>,
    pub headers: HeaderMap,
    pub passthrough: bool,
    pub cacheable: bool,
}

/// Pure, unified upstream response validator shared by all network sources.
pub fn validate_response(
    meta: &UpstreamResponseMeta,
    planned: &NetworkRange,
    config: &Config,
    policy: &ResponsePolicy,
) -> Result<ValidatedResponse, StreamCacheError> {
    // 1. Handle HTTP 416 explicitly
    if meta.status == 416 {
        let total = meta
            .headers
            .get("content-range")
            .and_then(parse_unsatisfiable_total)
            .unwrap_or(0);
        return Err(StreamCacheError::RangeUnsatisfiable { total });
    }

    if meta.status != 200 && meta.status != 206 {
        return Err(StreamCacheError::UpstreamStatus(meta.status));
    }

    // 2. Content-Type whitelist check
    let ct = meta.content_type().map(str::to_string);
    let ct_ok = match ct.as_deref() {
        Some(v) => config.is_content_type_acceptable(Some(v)),
        None => policy.allow_missing_content_type,
    };

    if !ct_ok {
        if policy.passthrough_unaccepted {
            let total = derive_total_length(meta);
            return Ok(ValidatedResponse {
                status: meta.status,
                total_length: total,
                content_range: meta.content_range,
                stream_offset: meta.content_range.map(|cr| cr.range.start).unwrap_or(0),
                stream_len: meta
                    .content_range
                    .map(|cr| cr.range.len())
                    .or(meta.content_length),
                deliver_range: None,
                content_type: ct,
                headers: meta.headers.clone(),
                passthrough: true,
                cacheable: false,
            });
        }
        return Err(StreamCacheError::UnacceptableContentType(
            ct.unwrap_or_else(|| "missing".into()),
        ));
    }

    // 3. Content-Encoding check (P0-5: never cache compressed representation under raw byte ranges)
    let is_encoded = meta
        .headers
        .get("content-encoding")
        .map(|v| {
            let trimmed = v.trim();
            !trimmed.is_empty() && !trimmed.eq_ignore_ascii_case("identity")
        })
        .unwrap_or(false);

    if is_encoded && policy.reject_encoded_cache {
        if matches!(planned, NetworkRange::Full) {
            // Allow uncached passthrough for full encoded response if needed, or reject caching.
            return Ok(ValidatedResponse {
                status: meta.status,
                total_length: derive_total_length(meta),
                content_range: meta.content_range,
                stream_offset: 0,
                stream_len: meta.content_length,
                deliver_range: None,
                content_type: ct,
                headers: meta.headers.clone(),
                passthrough: true,
                cacheable: false,
            });
        }
        return Err(StreamCacheError::InvalidResponse(
            "upstream returned compressed Content-Encoding for byte-range request".into(),
        ));
    }

    // 4. Validate 206 Content-Range presence and consistency
    if meta.status == 206 {
        let cr = meta.content_range.ok_or_else(|| {
            StreamCacheError::InvalidResponse("206 Partial Content missing Content-Range".into())
        })?;

        if let Some(cl) = meta.content_length {
            if cl != cr.range.len() {
                return Err(StreamCacheError::LengthMismatch {
                    expected: cr.range.len(),
                    actual: cl,
                });
            }
        }

        // Verify returned Content-Range matches planned request
        match *planned {
            NetworkRange::Closed(want) => {
                // Upstream may clamp end to total-1, but start must match and end must not exceed want.end
                if cr.range.start != want.start || cr.range.end > want.end {
                    return Err(StreamCacheError::InvalidResponse(format!(
                        "206 Content-Range {}-{} does not match requested {}-{}",
                        cr.range.start, cr.range.end, want.start, want.end
                    )));
                }
            }
            NetworkRange::OpenEnded { start } => {
                if cr.range.start != start {
                    return Err(StreamCacheError::InvalidResponse(format!(
                        "206 Content-Range start {} != requested start {}",
                        cr.range.start, start
                    )));
                }
            }
            NetworkRange::Suffix(_) | NetworkRange::Full => {}
        }

        return Ok(ValidatedResponse {
            status: 206,
            total_length: cr.total,
            content_range: Some(cr),
            stream_offset: cr.range.start,
            stream_len: Some(cr.range.len()),
            deliver_range: Some(cr.range),
            content_type: ct,
            headers: meta.headers.clone(),
            passthrough: false,
            cacheable: true,
        });
    }

    // 5. Status == 200 OK
    match *planned {
        NetworkRange::Full => Ok(ValidatedResponse {
            status: 200,
            total_length: meta.content_length,
            content_range: None,
            stream_offset: 0,
            stream_len: meta.content_length,
            deliver_range: meta.content_length.and_then(|t| {
                if t > 0 {
                    Some(ByteRange {
                        start: 0,
                        end: t - 1,
                    })
                } else {
                    None
                }
            }),
            content_type: ct,
            headers: meta.headers.clone(),
            passthrough: false,
            cacheable: true,
        }),
        // Any Range request receiving 200 OK means upstream ignored Range
        NetworkRange::Closed(want) => {
            if want.start == 0 {
                // If total == want.len(), 200 covers exact range; otherwise upstream ignored Range
                if let Some(total) = meta.content_length {
                    if total == want.len() {
                        return Ok(ValidatedResponse {
                            status: 200,
                            total_length: Some(total),
                            content_range: None,
                            stream_offset: 0,
                            stream_len: Some(total),
                            deliver_range: Some(want),
                            content_type: ct,
                            headers: meta.headers.clone(),
                            passthrough: false,
                            cacheable: true,
                        });
                    }
                }
            }
            Err(StreamCacheError::RangeNotSupported)
        }
        NetworkRange::OpenEnded { start } => {
            if start == 0 {
                Ok(ValidatedResponse {
                    status: 200,
                    total_length: meta.content_length,
                    content_range: None,
                    stream_offset: 0,
                    stream_len: meta.content_length,
                    deliver_range: meta.content_length.and_then(|t| {
                        if t > 0 {
                            Some(ByteRange {
                                start: 0,
                                end: t - 1,
                            })
                        } else {
                            None
                        }
                    }),
                    content_type: ct,
                    headers: meta.headers.clone(),
                    passthrough: false,
                    cacheable: true,
                })
            } else {
                Err(StreamCacheError::RangeNotSupported)
            }
        }
        NetworkRange::Suffix(_) => Err(StreamCacheError::RangeNotSupported),
    }
}

fn derive_total_length(meta: &UpstreamResponseMeta) -> Option<u64> {
    if let Some(cr) = meta.content_range {
        if let Some(t) = cr.total {
            return Some(t);
        }
    }
    if meta.status == 200 {
        return meta.content_length;
    }
    None
}

fn parse_unsatisfiable_total(header: &str) -> Option<u64> {
    let trimmed = header.trim();
    let idx = trimmed.find("*/")?;
    trimmed[idx + 2..].trim().parse::<u64>().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use url::Url;

    fn make_meta(
        status: u16,
        ct: Option<&str>,
        cl: Option<u64>,
        cr: Option<ContentRange>,
    ) -> UpstreamResponseMeta {
        let mut headers = HeaderMap::new();
        if let Some(c) = ct {
            headers.insert("content-type", c);
        }
        UpstreamResponseMeta {
            status,
            final_url: Url::parse("https://cdn.example.com/v.mp4").unwrap(),
            headers,
            content_length: cl,
            content_range: cr,
        }
    }

    #[test]
    fn rejects_200_ignoring_closed_range_at_zero() {
        let cfg = Config::new("/tmp/test");
        let pol = ResponsePolicy::from_config(&cfg);
        let meta = make_meta(200, Some("video/mp4"), Some(1000), None);
        let planned = NetworkRange::Closed(ByteRange { start: 0, end: 100 });
        assert_eq!(
            validate_response(&meta, &planned, &cfg, &pol).unwrap_err(),
            StreamCacheError::RangeNotSupported
        );
    }

    #[test]
    fn rejects_206_without_content_range_or_mismatched_start() {
        let cfg = Config::new("/tmp/test");
        let pol = ResponsePolicy::from_config(&cfg);
        let planned = NetworkRange::Closed(ByteRange {
            start: 100,
            end: 199,
        });

        let no_cr = make_meta(206, Some("video/mp4"), Some(100), None);
        assert!(matches!(
            validate_response(&no_cr, &planned, &cfg, &pol),
            Err(StreamCacheError::InvalidResponse(_))
        ));

        let wrong_cr = make_meta(
            206,
            Some("video/mp4"),
            Some(100),
            Some(ContentRange {
                range: ByteRange { start: 0, end: 99 },
                total: Some(1000),
            }),
        );
        assert!(matches!(
            validate_response(&wrong_cr, &planned, &cfg, &pol),
            Err(StreamCacheError::InvalidResponse(_))
        ));
    }

    #[test]
    fn maps_upstream_416_to_range_unsatisfiable() {
        let cfg = Config::new("/tmp/test");
        let pol = ResponsePolicy::from_config(&cfg);
        let mut meta = make_meta(416, None, Some(0), None);
        meta.headers.insert("content-range", "bytes */500");
        assert_eq!(
            validate_response(&meta, &NetworkRange::OpenEnded { start: 600 }, &cfg, &pol)
                .unwrap_err(),
            StreamCacheError::RangeUnsatisfiable { total: 500 }
        );
    }

    #[test]
    fn rejects_gzip_for_range_request() {
        let cfg = Config::new("/tmp/test");
        let pol = ResponsePolicy::from_config(&cfg);
        let mut meta = make_meta(
            206,
            Some("video/mp4"),
            Some(100),
            Some(ContentRange {
                range: ByteRange { start: 0, end: 99 },
                total: Some(1000),
            }),
        );
        meta.headers.insert("content-encoding", "gzip");
        assert!(matches!(
            validate_response(
                &meta,
                &NetworkRange::Closed(ByteRange { start: 0, end: 99 }),
                &cfg,
                &pol
            ),
            Err(StreamCacheError::InvalidResponse(_))
        ));
    }
}
