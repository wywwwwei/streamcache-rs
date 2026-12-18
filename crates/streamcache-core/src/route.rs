use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use percent_encoding::percent_decode_str;
use url::Url;

use crate::error::StreamCacheError;

/// Health-check route (returns 204 without requiring a session token).
pub const PING_PATH: &str = "/__sc_ping__";

/// Maximum length of the trailing filename segment in proxy URLs.
const MAX_FILENAME_LEN: usize = 64;

/// Decoded target from a valid `/v1/<token>/<b64>/<filename>` proxy path.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProxyTarget {
    pub original_url: Url,
    pub filename: String,
}

/// Generate a local proxy URL for `original_url`:
/// `http://<host>:<port>/v1/<session_token>/<base64url_no_pad(original_url)>/<filename>`
pub fn proxy_url(base: &str, token: &str, original_url: &Url) -> Result<String, StreamCacheError> {
    if !matches!(original_url.scheme(), "http" | "https") {
        return Err(StreamCacheError::MalformedUrl(format!(
            "unsupported scheme: {}",
            original_url.scheme()
        )));
    }
    let encoded = URL_SAFE_NO_PAD.encode(original_url.as_str().as_bytes());
    let filename = sanitize_filename(original_url);
    let base_trimmed = base.trim_end_matches('/');
    Ok(format!("{base_trimmed}/v1/{token}/{encoded}/{filename}"))
}

/// Parse and validate a request path against `expected_token`.
/// Rejects empty path segments (e.g. `/v1//token/...`) and compares tokens in constant time.
pub fn parse_proxy_path(path: &str, expected_token: &str) -> Result<ProxyTarget, StreamCacheError> {
    let path_only = path.split('?').next().unwrap_or(path);
    let stripped = path_only
        .strip_prefix('/')
        .ok_or_else(|| StreamCacheError::InvalidRoute("path must start with /".into()))?;
    let parts: Vec<&str> = stripped.split('/').collect();
    if parts.len() != 4 || parts.iter().any(|s| s.is_empty()) {
        return Err(StreamCacheError::InvalidRoute(
            "expected /v1/<token>/<b64>/<filename>".into(),
        ));
    }

    let version = parts[0];
    if version != "v1" {
        return Err(StreamCacheError::InvalidRoute(format!(
            "unknown route prefix: {version}"
        )));
    }

    let token = parts[1];
    if !constant_time_eq(token.as_bytes(), expected_token.as_bytes()) {
        return Err(StreamCacheError::Forbidden("invalid session token".into()));
    }

    let b64 = parts[2];
    let filename = parts[3];

    // Limit base64 input size to prevent excessive allocation on malicious paths.
    if b64.len() > 16 * 1024 {
        return Err(StreamCacheError::MalformedUrl(
            "encoded URL too long".into(),
        ));
    }

    let raw = URL_SAFE_NO_PAD
        .decode(b64.as_bytes())
        .map_err(|e| StreamCacheError::MalformedUrl(format!("invalid base64url: {e}")))?;
    let url_str = String::from_utf8(raw)
        .map_err(|e| StreamCacheError::MalformedUrl(format!("non-UTF8 URL: {e}")))?;
    let original_url = Url::parse(&url_str)
        .map_err(|e| StreamCacheError::MalformedUrl(format!("invalid URL: {e}")))?;

    if !matches!(original_url.scheme(), "http" | "https") {
        return Err(StreamCacheError::MalformedUrl(format!(
            "disallowed URL scheme: {}",
            original_url.scheme()
        )));
    }

    Ok(ProxyTarget {
        original_url,
        filename: filename.to_string(),
    })
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// Extract and sanitize the last path segment of `url`, preserving its file
/// extension (important for AVPlayer / ExoPlayer format sniffing).
pub fn sanitize_filename(url: &Url) -> String {
    let last_seg = url
        .path_segments()
        .and_then(|mut segs| segs.rfind(|s| !s.is_empty()))
        .unwrap_or("");

    let decoded = percent_decode_str(last_seg).decode_utf8_lossy();
    let cleaned: String = decoded
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
        .collect();

    // Prevent path traversal segments like `.` or `..`
    let cleaned = cleaned.trim_matches('.');
    if cleaned.is_empty() {
        return "resource".to_string();
    }

    if cleaned.len() <= MAX_FILENAME_LEN {
        return cleaned.to_string();
    }

    // Truncate stem while preserving extension when possible.
    if let Some((stem, ext)) = cleaned.rsplit_once('.') {
        if !ext.is_empty() && ext.len() < MAX_FILENAME_LEN - 1 {
            let max_stem = MAX_FILENAME_LEN - ext.len() - 1;
            let truncated_stem: String = stem.chars().take(max_stem).collect();
            if !truncated_stem.is_empty() {
                return format!("{truncated_stem}.{ext}");
            }
        }
    }

    cleaned.chars().take(MAX_FILENAME_LEN).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_complex_urls() {
        let cases = [
            ("https://example.com/video.mp4", "video.mp4"),
            (
                "https://example.com/a/b/master.m3u8?token=1&foo=bar#frag",
                "master.m3u8",
            ),
            (
                "https://example.com/path/with%20space/my%20clip.ts",
                "myclip.ts",
            ),
            ("https://example.com/no-ext-path/", "no-ext-path"),
            ("https://example.com/", "resource"),
            ("https://example.com/../../..", "resource"),
        ];

        for (raw, expected_name) in cases {
            let u = Url::parse(raw).unwrap();
            let proxied = proxy_url("http://127.0.0.1:8080", "tok123", &u).unwrap();
            let parsed_proxy = Url::parse(&proxied).unwrap();
            let target = parse_proxy_path(parsed_proxy.path(), "tok123").unwrap();
            assert_eq!(target.original_url, u);
            assert_eq!(target.filename, expected_name);
        }
    }

    #[test]
    fn filename_truncation_preserves_extension() {
        let long_name = format!("https://example.com/{}.m3u8", "a".repeat(100));
        let u = Url::parse(&long_name).unwrap();
        let name = sanitize_filename(&u);
        assert!(name.len() <= MAX_FILENAME_LEN);
        assert!(name.ends_with(".m3u8"));
    }

    #[test]
    fn route_security_errors() {
        let u = Url::parse("https://example.com/v.mp4").unwrap();
        let p = proxy_url("http://127.0.0.1:8080", "secret", &u).unwrap();
        let path = Url::parse(&p).unwrap().path().to_string();

        assert!(matches!(
            parse_proxy_path(&path, "wrong"),
            Err(StreamCacheError::Forbidden(_))
        ));
        assert!(matches!(
            parse_proxy_path("/v2/secret/abc/v.mp4", "secret"),
            Err(StreamCacheError::InvalidRoute(_))
        ));
        assert!(matches!(
            parse_proxy_path("/v1/secret/!!!/v.mp4", "secret"),
            Err(StreamCacheError::MalformedUrl(_))
        ));
        assert!(matches!(
            proxy_url(
                "http://127.0.0.1:8080",
                "secret",
                &Url::parse("file:///etc/passwd").unwrap()
            ),
            Err(StreamCacheError::MalformedUrl(_))
        ));
    }
}
