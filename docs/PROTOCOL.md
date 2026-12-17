# Local Proxy Protocol & On-Disk Cache Specification

## 1. Proxy URL Format

```text
http://<host>:<port>/v1/<session_token>/<base64url_no_pad(original_url)>/<sanitized_filename>
```

- `session_token`: 128-bit random hex string generated per `ProxyServer::start` (or configured explicitly). Mismatched tokens receive `403 Forbidden`.
- `base64url_no_pad(original_url)`: RFC 4648 URL-safe Base64 without padding. Only `http://` and `https://` schemes are accepted.
- `sanitized_filename`: Last path segment of `original_url` filtered to `[A-Za-z0-9._-]`, truncated to at most 64 characters while preserving the extension (e.g., `.mp4`, `.m3u8`, `.ts`) so `AVPlayer` and `ExoPlayer` can infer container formats. Defaults to `resource`.
- Health check: `GET /__ktv_ping__` returns `204 No Content` without requiring a token.
- All other paths return `404 Not Found`. Non-`GET`/`HEAD` methods return `405 Method Not Allowed`.

## 2. On-Disk Cache Layout

```text
<cache_dir>/
├─ units/
│  ├─ <sha256(canonical_url)>.json      # Atomic UnitMeta (schema_version = 1)
│  ├─ <sha256(canonical_url)>/
│  │  ├─ <offset>.seg                   # Sparse segment files written via pwrite
│  │  └─ complete.data                  # Optional assembled contiguous file
│  └─ .corrupt/<key>-<ts>/              # Quarantined corrupt units
└─ tmp/                                 # Cleaned on CacheStore::open()
```

## 3. Backpressure Contract

1. `TransportEvents::on_chunk(chunk)` is non-blocking and returns `FlowControl::Continue` or `FlowControl::Pause`.
2. When `Pause` is returned:
   - iOS `URLSessionTransport` calls `dataTask.suspend()`.
   - Android `OkHttpTransport` parks its `ResponseBody.source()` read loop on a condition variable.
3. When the downstream player drains the bounded reader channel below the resume threshold, the engine calls `TransportTask::resume()`.
4. If the player disconnects mid-stream, `Reader::drop()` cancels the upstream task and finalizes already-written bytes as a reusable partial segment (`complete = false`).
