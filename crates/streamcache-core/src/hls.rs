use url::Url;

use crate::error::StreamCacheError;

/// Whether a playlist is a master (multivariant), VOD media, or live media playlist.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HlsPlaylistKind {
    Master,
    VodMedia,
    LiveMedia,
}

/// Parsed HLS playlist summary for preloading and caching decisions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedPlaylist {
    pub kind: HlsPlaylistKind,
    /// Absolute URLs of child playlists (for Master) or media segments (for Media).
    pub uris: Vec<Url>,
    /// Auxiliary URIs referenced via `URI="..."` (e.g., `#EXT-X-MAP`, `#EXT-X-MEDIA`).
    pub auxiliary_uris: Vec<Url>,
}

/// Check if a URL path ends with `.m3u8` or `.m3u` (case-insensitive).
pub fn is_hls_url(url: &Url) -> bool {
    let path = url.path().to_ascii_lowercase();
    path.ends_with(".m3u8") || path.ends_with(".m3u")
}

/// Check if a `Content-Type` header indicates an HLS playlist.
pub fn is_hls_content_type(content_type: Option<&str>) -> bool {
    let Some(ct) = content_type else {
        return false;
    };
    let mime = ct
        .split(';')
        .next()
        .unwrap_or(ct)
        .trim()
        .to_ascii_lowercase();
    matches!(
        mime.as_str(),
        "application/vnd.apple.mpegurl" | "application/x-mpegurl" | "vnd.apple.mpegurl"
    )
}

/// Parse an HLS playlist to classify Master / VOD / Live and extract absolute URIs.
pub fn parse_playlist(
    content: &str,
    playlist_url: &Url,
) -> Result<ParsedPlaylist, StreamCacheError> {
    let stripped = content.strip_prefix('\u{feff}').unwrap_or(content);
    let mut is_master = false;
    let mut has_endlist = false;
    let mut uris = Vec::new();
    let mut auxiliary_uris = Vec::new();

    for raw_line in stripped.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if line.starts_with('#') {
            if line.starts_with("#EXT-X-STREAM-INF:") {
                is_master = true;
            } else if line.starts_with("#EXT-X-ENDLIST") {
                has_endlist = true;
            }
            for attr_uri in extract_all_uri_attributes(line) {
                if let Some(abs) = resolve_http_url(playlist_url, attr_uri) {
                    auxiliary_uris.push(abs);
                }
            }
        } else if let Some(abs) = resolve_http_url(playlist_url, line) {
            uris.push(abs);
        }
    }

    let kind = if is_master {
        HlsPlaylistKind::Master
    } else if has_endlist {
        HlsPlaylistKind::VodMedia
    } else {
        HlsPlaylistKind::LiveMedia
    };

    Ok(ParsedPlaylist {
        kind,
        uris,
        auxiliary_uris,
    })
}

/// Rewrite all HTTP(S) segment, rendition, and `URI="..."` attribute references
/// in an HLS playlist to absolute local proxy URLs.
///
/// Preserves line endings (CRLF vs LF), strips UTF-8 BOM, and leaves non-HTTP(S)
/// or unparseable URIs untouched with a warning.
pub fn rewrite_playlist<F>(
    content: &str,
    playlist_url: &Url,
    proxy_url_fn: F,
) -> Result<String, StreamCacheError>
where
    F: Fn(&Url) -> Result<String, StreamCacheError>,
{
    let stripped = content.strip_prefix('\u{feff}').unwrap_or(content);
    let line_ending = if stripped.contains("\r\n") {
        "\r\n"
    } else {
        "\n"
    };
    let trailing_newline = stripped.ends_with('\n');

    let mut out_lines = Vec::new();
    for raw_line in stripped.lines() {
        let line = raw_line.trim_end_matches('\r');
        let trimmed = line.trim();

        if trimmed.is_empty() {
            out_lines.push(line.to_string());
            continue;
        }

        if trimmed.starts_with('#') {
            let rewritten = rewrite_tag_uri_attribute(line, playlist_url, &proxy_url_fn);
            out_lines.push(rewritten);
            continue;
        }

        match resolve_http_url(playlist_url, trimmed) {
            Some(abs) => match proxy_url_fn(&abs) {
                Ok(proxied) => out_lines.push(proxied),
                Err(e) => {
                    tracing::warn!(uri = %trimmed, error = %e, "failed to proxy HLS URI; keeping original");
                    out_lines.push(line.to_string());
                }
            },
            None => {
                tracing::warn!(uri = %trimmed, "skipping non-http(s) or invalid HLS URI");
                out_lines.push(line.to_string());
            }
        }
    }

    let mut result = out_lines.join(line_ending);
    if trailing_newline {
        result.push_str(line_ending);
    }
    Ok(result)
}

fn resolve_http_url(base: &Url, reference: &str) -> Option<Url> {
    let resolved = base.join(reference).ok()?;
    if matches!(resolved.scheme(), "http" | "https") {
        Some(resolved)
    } else {
        None
    }
}

fn extract_all_uri_attributes(line: &str) -> Vec<&str> {
    let marker = "URI=\"";
    let mut out = Vec::new();
    let mut rest = line;
    while let Some(idx) = rest.find(marker) {
        let after = &rest[idx + marker.len()..];
        let Some(end) = after.find('"') else {
            break;
        };
        out.push(&after[..end]);
        rest = &after[end + 1..];
    }
    out
}

fn rewrite_tag_uri_attribute<F>(line: &str, playlist_url: &Url, proxy_url_fn: &F) -> String
where
    F: Fn(&Url) -> Result<String, StreamCacheError>,
{
    let marker = "URI=\"";
    let mut out = String::with_capacity(line.len());
    let mut rest = line;

    while let Some(idx) = rest.find(marker) {
        let value_start = idx + marker.len();
        out.push_str(&rest[..value_start]);
        let after = &rest[value_start..];
        let Some(rel_end) = after.find('"') else {
            out.push_str(after);
            return out;
        };
        let raw_uri = &after[..rel_end];
        match resolve_http_url(playlist_url, raw_uri) {
            Some(abs) => match proxy_url_fn(&abs) {
                Ok(proxied) => out.push_str(&proxied),
                Err(e) => {
                    tracing::warn!(uri = %raw_uri, error = %e, "failed to proxy HLS attribute URI");
                    out.push_str(raw_uri);
                }
            },
            None => {
                tracing::warn!(uri = %raw_uri, "skipping non-http(s) or invalid HLS attribute URI");
                out.push_str(raw_uri);
            }
        }
        out.push('"');
        rest = &after[rel_end + 1..];
    }
    out.push_str(rest);
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::route::{parse_proxy_path, proxy_url};

    #[test]
    fn rewrite_master_and_media_playlists() {
        let base = Url::parse("https://cdn.example.com/hls/v1/master.m3u8").unwrap();
        let playlist = "\u{feff}#EXTM3U\r\n\
#EXT-X-MEDIA:TYPE=AUDIO,GROUP-ID=\"a\",NAME=\"en\",URI=\"audio/en.m3u8?k=1\"\r\n\
#EXT-X-MAP:URI=\"//media.example.com/init.mp4\"\r\n\
#EXT-X-KEY:METHOD=AES-128,URI=\"https://keys.example.com/k.key\"\r\n\
#EXT-X-STREAM-INF:BANDWIDTH=1280000\r\n\
720p/index.m3u8\r\n\
file:///etc/passwd\r\n";

        let parsed = parse_playlist(playlist, &base).unwrap();
        assert_eq!(parsed.kind, HlsPlaylistKind::Master);
        assert_eq!(parsed.uris.len(), 1);
        assert_eq!(
            parsed.uris[0].as_str(),
            "https://cdn.example.com/hls/v1/720p/index.m3u8"
        );
        assert_eq!(parsed.auxiliary_uris.len(), 3);

        let rewritten = rewrite_playlist(playlist, &base, |u| {
            proxy_url("http://127.0.0.1:9000", "tok", u)
        })
        .unwrap();

        assert!(!rewritten.starts_with('\u{feff}'));
        assert!(rewritten.contains("\r\n"));
        // Non-http(s) scheme must NOT be proxied
        assert!(rewritten.contains("file:///etc/passwd"));

        // Verify proxied URI decodes back to absolute URL
        for line in rewritten.lines() {
            if line.starts_with("http://127.0.0.1:9000/v1/") {
                let u = Url::parse(line).unwrap();
                let target = parse_proxy_path(u.path(), "tok").unwrap();
                assert_eq!(
                    target.original_url.as_str(),
                    "https://cdn.example.com/hls/v1/720p/index.m3u8"
                );
            }
        }
    }

    #[test]
    fn detect_vod_vs_live() {
        let base = Url::parse("https://cdn.example.com/index.m3u8").unwrap();
        let vod = "#EXTM3U\n#EXTINF:2.0,\nseg0.ts\n#EXT-X-ENDLIST\n";
        let live = "#EXTM3U\n#EXTINF:2.0,\nseg0.ts\n";

        assert_eq!(
            parse_playlist(vod, &base).unwrap().kind,
            HlsPlaylistKind::VodMedia
        );
        assert_eq!(
            parse_playlist(live, &base).unwrap().kind,
            HlsPlaylistKind::LiveMedia
        );
    }
}
