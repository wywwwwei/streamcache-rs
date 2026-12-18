use std::net::UdpSocket;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use bytes::Bytes;
use http::{header, HeaderName, HeaderValue, Method, Request, Response, StatusCode};
use http_body::{Body, Frame};
use http_body_util::{combinators::BoxBody, BodyExt, Empty, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use rand::RngCore;
use streamcache_core::{
    is_hls_content_type, is_hls_url, parse_proxy_path, proxy_url, rewrite_playlist, BindHost,
    HeaderMap, ProxyInfo, RangeSpec, RequestedRange, StreamCacheError, PING_PATH,
};
use streamcache_engine::{CacheEngine, DataRequest, Reader};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use url::Url;

const HOP_BY_HOP_HEADERS: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
    "content-range",
    "content-length",
];

type ProxyBody = BoxBody<Bytes, std::io::Error>;

/// Local HTTP/1.1 proxy server backed by `tokio` + `hyper 1.x`.
pub struct ProxyServer {
    info: ProxyInfo,
    cancel: CancellationToken,
    running: Arc<AtomicBool>,
}

impl ProxyServer {
    /// Start the local proxy server on `engine.config().bind_host` and `port`.
    /// When `port == 0`, the OS assigns an ephemeral port returned in `ProxyInfo`.
    pub async fn start(engine: Arc<CacheEngine>) -> Result<Self, StreamCacheError> {
        let cfg = engine.config();
        let bind_ip = cfg.bind_host.ip_str();
        let listener = TcpListener::bind((bind_ip, cfg.port)).await?;
        let local_addr = listener.local_addr()?;

        // P1-2: Never advertise `0.0.0.0` in LAN mode; use configured advertise_host or detected LAN IP.
        let host_for_url = match cfg.bind_host {
            BindHost::Localhost => "127.0.0.1".to_string(),
            BindHost::Lan => cfg
                .advertise_host
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(detect_lan_ip),
        };
        let session_token = cfg
            .session_token
            .clone()
            .unwrap_or_else(generate_session_token);
        let base_url = format!("http://{}:{}", host_for_url, local_addr.port());

        let info = ProxyInfo {
            bind_addr: local_addr.to_string(),
            base_url,
            session_token,
        };

        let cancel = CancellationToken::new();
        let running = Arc::new(AtomicBool::new(true));
        let req_counter = Arc::new(AtomicU64::new(1));

        let loop_cancel = cancel.clone();
        let loop_running = Arc::clone(&running);
        let loop_info = info.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = loop_cancel.cancelled() => {
                        break;
                    }
                    accepted = listener.accept() => {
                        let Ok((stream, _peer)) = accepted else {
                            continue;
                        };
                        let io = TokioIo::new(stream);
                        let eng = Arc::clone(&engine);
                        let inf = loop_info.clone();
                        let counter = Arc::clone(&req_counter);
                        let conn_cancel = loop_cancel.child_token();

                        tokio::spawn(async move {
                            let svc_cancel = conn_cancel.clone();
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let eng = Arc::clone(&eng);
                                let inf = inf.clone();
                                let req_id = counter.fetch_add(1, Ordering::Relaxed);
                                let req_cancel = svc_cancel.child_token();
                                async move {
                                    Ok::<_, std::convert::Infallible>(
                                        handle_request(req_id, req, eng, inf, req_cancel).await,
                                    )
                                }
                            });

                            let conn = http1::Builder::new().serve_connection(io, svc);
                            tokio::select! {
                                _ = conn_cancel.cancelled() => {
                                    tracing::debug!("proxy connection cancelled on server stop");
                                }
                                res = conn => {
                                    if let Err(e) = res {
                                        tracing::debug!(error = %e, "proxy connection closed");
                                    }
                                }
                            }
                        });
                    }
                }
            }
            loop_running.store(false, Ordering::Release);
        });

        Ok(Self {
            info,
            cancel,
            running,
        })
    }

    pub fn info(&self) -> &ProxyInfo {
        &self.info
    }

    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Acquire)
    }

    /// Gracefully stop the accept loop and cancel all in-flight connections & body tasks (P1-2).
    pub fn stop(&self) {
        self.cancel.cancel();
        self.running.store(false, Ordering::Release);
    }

    /// Generate a local proxy URL for `original_url`.
    pub fn proxy_url(&self, original_url: &Url) -> Result<String, StreamCacheError> {
        proxy_url(&self.info.base_url, &self.info.session_token, original_url)
    }
}

impl Drop for ProxyServer {
    fn drop(&mut self) {
        self.stop();
    }
}

fn detect_lan_ip() -> String {
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("8.8.8.8:80").is_ok() {
            if let Ok(local) = sock.local_addr() {
                if !local.ip().is_unspecified() {
                    return local.ip().to_string();
                }
            }
        }
    }
    "127.0.0.1".to_string()
}

fn generate_session_token() -> String {
    let mut buf = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut buf);
    let mut out = String::with_capacity(32);
    for b in buf {
        out.push_str(&format!("{b:02x}"));
    }
    out
}

async fn handle_request(
    req_id: u64,
    req: Request<Incoming>,
    engine: Arc<CacheEngine>,
    info: ProxyInfo,
    server_cancel: CancellationToken,
) -> Response<ProxyBody> {
    let started = Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if method != Method::GET && method != Method::HEAD {
        return method_not_allowed_response();
    }

    if path == PING_PATH {
        return empty_response(StatusCode::NO_CONTENT);
    }

    let target = match parse_proxy_path(&path, &info.session_token) {
        Ok(t) => t,
        Err(StreamCacheError::Forbidden(_)) => return empty_response(StatusCode::FORBIDDEN),
        Err(StreamCacheError::MalformedUrl(_)) => return empty_response(StatusCode::BAD_REQUEST),
        Err(_) => return empty_response(StatusCode::NOT_FOUND),
    };

    // Extract client headers
    let mut client_headers = HeaderMap::new();
    for (name, val) in req.headers() {
        if let Ok(s) = val.to_str() {
            client_headers.insert(name.as_str().to_string(), s.to_string());
        }
    }

    // Parse optional Range header
    let requested_range = if let Some(range_val) = req.headers().get(header::RANGE) {
        let Ok(range_str) = range_val.to_str() else {
            return unsatisfiable_response(None);
        };
        match RangeSpec::parse(range_str) {
            Ok(spec) => RequestedRange::from_spec(Some(spec)),
            Err(_) => {
                let total = engine
                    .cache_item_by_url(&target.original_url)
                    .and_then(|c| c.total_len);
                return unsatisfiable_response(total);
            }
        }
    } else {
        RequestedRange::Full
    };

    // HLS detection by URL suffix OR cached Content-Type (P1-5)
    let (_, cache_key) = engine.config().cache_key_for_url(&target.original_url);
    let cached_snap = engine.store().snapshot(&cache_key);
    let cached_is_hls = cached_snap
        .as_ref()
        .is_some_and(|s| is_hls_content_type(s.headers.get("content-type")));

    tracing::debug!(
        request_id = req_id,
        method = %method,
        url = %target.original_url,
        range = ?requested_range,
        cached_is_hls = cached_is_hls,
        "proxy request received"
    );

    if is_hls_url(&target.original_url) || cached_is_hls {
        return handle_hls_request(
            req_id,
            method,
            target.original_url,
            client_headers,
            engine,
            info,
            server_cancel,
            started,
        )
        .await;
    }

    // HEAD on cached metadata avoids unnecessary upstream download (P2-7)
    if method == Method::HEAD {
        if let Some(snap) = cached_snap {
            if let Some(total) = snap.total_length {
                let mut builder = Response::builder()
                    .status(StatusCode::OK)
                    .header(header::ACCEPT_RANGES, "bytes")
                    .header(header::CONTENT_LENGTH, total.to_string());
                for (k, v) in snap.headers.iter() {
                    let lower = k.to_ascii_lowercase();
                    if HOP_BY_HOP_HEADERS.contains(&lower.as_str()) {
                        continue;
                    }
                    if let (Ok(hn), Ok(hv)) = (
                        HeaderName::from_bytes(k.as_bytes()),
                        HeaderValue::from_str(v),
                    ) {
                        builder = builder.header(hn, hv);
                    }
                }
                return builder
                    .body(empty_body())
                    .unwrap_or_else(|_| empty_response(StatusCode::INTERNAL_SERVER_ERROR));
            }
        }
    }

    let data_req = DataRequest {
        url: target.original_url.clone(),
        range: requested_range,
        headers: client_headers.clone(),
    };

    let mut reader = match engine.open_reader(data_req) {
        Ok(r) => r,
        Err(e) => return map_error_response(&e),
    };

    let prep = match tokio::select! {
        _ = server_cancel.cancelled() => Err(StreamCacheError::UpstreamCancelled),
        res = reader.prepare() => res,
    } {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(
                request_id = req_id,
                url = %target.original_url,
                error = %e,
                duration_ms = started.elapsed().as_millis() as u64,
                "proxy prepare failed"
            );
            return map_error_response(&e);
        }
    };

    // Extensionless HLS playlist detected via upstream Content-Type (P1-5)
    if is_hls_content_type(prep.content_type.as_deref()) {
        drop(reader);
        return handle_hls_request(
            req_id,
            method,
            target.original_url,
            client_headers,
            engine,
            info,
            server_cancel,
            started,
        )
        .await;
    }

    let status = StatusCode::from_u16(prep.status).unwrap_or(StatusCode::OK);
    let mut builder = Response::builder().status(status);
    builder = builder.header(header::ACCEPT_RANGES, "bytes");

    for (k, v) in prep.headers.iter() {
        let lower = k.to_ascii_lowercase();
        if HOP_BY_HOP_HEADERS.contains(&lower.as_str()) {
            continue;
        }
        if let (Ok(hn), Ok(hv)) = (
            HeaderName::from_bytes(k.as_bytes()),
            HeaderValue::from_str(v),
        ) {
            builder = builder.header(hn, hv);
        }
    }

    if let Some(cr) = prep.content_range {
        builder = builder.header(header::CONTENT_RANGE, cr.to_header_value());
    }
    if let Some(cl) = prep.content_length {
        builder = builder.header(header::CONTENT_LENGTH, cl.to_string());
    }

    if method == Method::HEAD {
        tracing::info!(
            request_id = req_id,
            url = %target.original_url,
            status = status.as_u16(),
            duration_ms = started.elapsed().as_millis() as u64,
            "proxy HEAD complete"
        );
        return builder
            .body(empty_body())
            .unwrap_or_else(|_| empty_response(StatusCode::INTERNAL_SERVER_ERROR));
    }

    let body = ReaderStreamBody::spawn(
        reader,
        server_cancel,
        req_id,
        target.original_url,
        status.as_u16(),
        started,
    );
    builder
        .body(body.boxed())
        .unwrap_or_else(|_| empty_response(StatusCode::INTERNAL_SERVER_ERROR))
}

#[allow(clippy::too_many_arguments)]
async fn handle_hls_request(
    req_id: u64,
    method: Method,
    url: Url,
    headers: HeaderMap,
    engine: Arc<CacheEngine>,
    info: ProxyInfo,
    server_cancel: CancellationToken,
    started: Instant,
) -> Response<ProxyBody> {
    let playlist = match engine
        .fetch_hls_playlist_cancellable(url.clone(), headers.clone(), server_cancel.clone())
        .await
    {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(request_id = req_id, url = %url, error = %e, "HLS fetch failed");
            return map_error_response(&e);
        }
    };

    // Speculatively prefetch first VOD segments (or first variant playlist for Master)
    // so AVPlayer hits in-flight single-flight or already-cached segments immediately.
    if method == Method::GET && engine.config().hls.prefetch_segments > 0 {
        if let Ok(parsed) = streamcache_core::parse_playlist(&playlist.content, &playlist.final_url)
        {
            match parsed.kind {
                streamcache_core::HlsPlaylistKind::VodMedia => {
                    let count = engine.config().hls.prefetch_segments as usize;
                    let mut targets: Vec<Url> = parsed.auxiliary_uris.into_iter().take(2).collect();
                    targets.extend(parsed.uris.into_iter().take(count));
                    if !targets.is_empty() {
                        engine.prefetch_hls_segments(&targets, &headers);
                    }
                }
                streamcache_core::HlsPlaylistKind::Master => {
                    if let Some(first_variant) = parsed.uris.into_iter().next() {
                        let eng = Arc::clone(&engine);
                        let hdrs = headers.clone();
                        let cancel = server_cancel.clone();
                        tokio::spawn(async move {
                            if let Ok(vp) = eng
                                .fetch_hls_playlist_cancellable(first_variant, hdrs.clone(), cancel)
                                .await
                            {
                                if let Ok(vparsed) =
                                    streamcache_core::parse_playlist(&vp.content, &vp.final_url)
                                {
                                    if vparsed.kind == streamcache_core::HlsPlaylistKind::VodMedia {
                                        let count = eng.config().hls.prefetch_segments as usize;
                                        let mut targets: Vec<Url> =
                                            vparsed.auxiliary_uris.into_iter().take(2).collect();
                                        targets.extend(vparsed.uris.into_iter().take(count));
                                        if !targets.is_empty() {
                                            eng.prefetch_hls_segments(&targets, &hdrs);
                                        }
                                    }
                                }
                            }
                        });
                    }
                }
                streamcache_core::HlsPlaylistKind::LiveMedia => {}
            }
        }
    }

    let rewritten = match rewrite_playlist(&playlist.content, &playlist.final_url, |u| {
        proxy_url(&info.base_url, &info.session_token, u)
    }) {
        Ok(s) => s,
        Err(e) => return map_error_response(&e),
    };

    let bytes = Bytes::from(rewritten.into_bytes());
    let len = bytes.len();

    tracing::info!(
        request_id = req_id,
        url = %url,
        status = 200,
        bytes_sent = len,
        duration_ms = started.elapsed().as_millis() as u64,
        "proxy HLS playlist served"
    );

    let body = if method == Method::HEAD {
        empty_body()
    } else {
        Full::new(bytes).map_err(|never| match never {}).boxed()
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, playlist.content_type)
        .header(header::CONTENT_LENGTH, len.to_string())
        .header(header::CACHE_CONTROL, "no-store")
        .body(body)
        .unwrap_or_else(|_| empty_response(StatusCode::INTERNAL_SERVER_ERROR))
}

struct ReaderStreamBody {
    rx: mpsc::Receiver<Result<Frame<Bytes>, std::io::Error>>,
    cancel: CancellationToken,
}

impl ReaderStreamBody {
    fn spawn(
        mut reader: Reader,
        server_cancel: CancellationToken,
        req_id: u64,
        url: Url,
        status: u16,
        started: Instant,
    ) -> Self {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
        let cancel = reader.cancel_token();

        tokio::spawn(async move {
            let mut bytes_sent: u64 = 0;
            loop {
                let next = tokio::select! {
                    _ = server_cancel.cancelled() => {
                        reader.cancel_token().cancel();
                        break;
                    }
                    res = reader.next_chunk() => res,
                };
                match next {
                    Ok(Some(chunk)) => {
                        let len = chunk.len() as u64;
                        if tx.send(Ok(Frame::data(chunk))).await.is_err() {
                            break;
                        }
                        bytes_sent += len;
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(Err(std::io::Error::other(e.to_string()))).await;
                        break;
                    }
                }
            }

            let read = reader.bytes_read();
            let hit_ratio = if read > 0 {
                reader.cache_hit_bytes() as f64 / read as f64
            } else {
                0.0
            };
            tracing::info!(
                request_id = req_id,
                url = %url,
                status = status,
                bytes_read = read,
                bytes_sent = bytes_sent,
                cache_hit_ratio = hit_ratio,
                source_count = reader.source_count(),
                duration_ms = started.elapsed().as_millis() as u64,
                "proxy GET complete"
            );
        });

        Self { rx, cancel }
    }
}

impl Body for ReaderStreamBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.rx.poll_recv(cx)
    }
}

impl Drop for ReaderStreamBody {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

fn map_error_response(err: &StreamCacheError) -> Response<ProxyBody> {
    match err {
        StreamCacheError::RangeUnsatisfiable { total } => unsatisfiable_response(Some(*total)),
        StreamCacheError::RangeMalformed => unsatisfiable_response(None),
        StreamCacheError::UpstreamTimeout => empty_response(StatusCode::GATEWAY_TIMEOUT),
        StreamCacheError::Forbidden(_) => empty_response(StatusCode::FORBIDDEN),
        StreamCacheError::MalformedUrl(_) => empty_response(StatusCode::BAD_REQUEST),
        _ => empty_response(StatusCode::BAD_GATEWAY),
    }
}

fn unsatisfiable_response(total: Option<u64>) -> Response<ProxyBody> {
    let mut b = Response::builder().status(StatusCode::RANGE_NOT_SATISFIABLE);
    if let Some(t) = total {
        b = b.header(header::CONTENT_RANGE, format!("bytes */{t}"));
    } else {
        b = b.header(header::CONTENT_RANGE, "bytes */*");
    }
    b.body(empty_body())
        .unwrap_or_else(|_| empty_response(StatusCode::RANGE_NOT_SATISFIABLE))
}

fn method_not_allowed_response() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::METHOD_NOT_ALLOWED)
        .header(header::ALLOW, "GET, HEAD")
        .body(empty_body())
        .unwrap()
}

fn empty_body() -> ProxyBody {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}

fn empty_response(status: StatusCode) -> Response<ProxyBody> {
    Response::builder()
        .status(status)
        .body(empty_body())
        .unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    use streamcache_core::Config;
    use streamcache_transport_http::ReqwestTransport;
    use tempfile::TempDir;

    async fn spawn_test_origin(payload: Vec<u8>, playlist: String) -> (String, Arc<AtomicU64>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let hits = Arc::new(AtomicU64::new(0));
        let hits_clone = Arc::clone(&hits);

        tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let io = TokioIo::new(stream);
                let data = payload.clone();
                let pl = playlist.clone();
                let hits_ref = Arc::clone(&hits_clone);

                tokio::spawn(async move {
                    let svc = service_fn(move |req: Request<Incoming>| {
                        let data = data.clone();
                        let pl = pl.clone();
                        let hits_ref = Arc::clone(&hits_ref);
                        async move {
                            hits_ref.fetch_add(1, Ordering::SeqCst);
                            let path = req.uri().path();
                            if path.ends_with(".m3u8") || path == "/extensionless-hls" {
                                let b = Bytes::from(pl.into_bytes());
                                let resp = Response::builder()
                                    .status(StatusCode::OK)
                                    .header(header::CONTENT_TYPE, "application/vnd.apple.mpegurl")
                                    .header(header::CONTENT_LENGTH, b.len().to_string())
                                    .body(Full::new(b))
                                    .unwrap();
                                return Ok::<_, std::convert::Infallible>(resp);
                            }

                            let total = data.len() as u64;
                            if let Some(rv) = req.headers().get(header::RANGE) {
                                if let Ok(rs) = rv.to_str() {
                                    if let Ok(spec) = RangeSpec::parse(rs) {
                                        if let Ok(r) = spec.resolve(total) {
                                            let slice = Bytes::copy_from_slice(
                                                &data[r.start as usize..=r.end as usize],
                                            );
                                            let resp = Response::builder()
                                                .status(StatusCode::PARTIAL_CONTENT)
                                                .header(header::CONTENT_TYPE, "video/mp4")
                                                .header(header::ACCEPT_RANGES, "bytes")
                                                .header(
                                                    header::CONTENT_RANGE,
                                                    format!(
                                                        "bytes {}-{}/{}",
                                                        r.start, r.end, total
                                                    ),
                                                )
                                                .header(
                                                    header::CONTENT_LENGTH,
                                                    slice.len().to_string(),
                                                )
                                                .body(Full::new(slice))
                                                .unwrap();
                                            return Ok(resp);
                                        }
                                    }
                                    return Ok(Response::builder()
                                        .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                        .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                                        .body(Full::new(Bytes::new()))
                                        .unwrap());
                                }
                            }

                            let b = Bytes::from(data);
                            let resp = Response::builder()
                                .status(StatusCode::OK)
                                .header(header::CONTENT_TYPE, "video/mp4")
                                .header(header::ACCEPT_RANGES, "bytes")
                                .header(header::CONTENT_LENGTH, b.len().to_string())
                                .body(Full::new(b))
                                .unwrap();
                            Ok(resp)
                        }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });

        (format!("http://127.0.0.1:{}", addr.port()), hits)
    }

    #[tokio::test]
    async fn proxy_end_to_end_cache_hit_hls_content_type_and_416() {
        let payload: Vec<u8> = (0..16_384).map(|i| (i % 233) as u8).collect();
        let playlist = "#EXTM3U\n#EXTINF:2.0,\nseg0.ts\n#EXT-X-ENDLIST\n".to_string();
        let (origin, hits) = spawn_test_origin(payload.clone(), playlist).await;

        let dir = TempDir::new().unwrap();
        let transport = ReqwestTransport::new().unwrap();
        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport)).unwrap();
        let server = ProxyServer::start(Arc::clone(&engine)).await.unwrap();

        let client = reqwest::Client::new();

        // 1. Ping GET -> 204, POST -> 405 with Allow
        let ping_resp = client
            .get(format!("{}{}", server.info().base_url, PING_PATH))
            .send()
            .await
            .unwrap();
        assert_eq!(ping_resp.status(), 204);

        let post_ping = client
            .post(format!("{}{}", server.info().base_url, PING_PATH))
            .send()
            .await
            .unwrap();
        assert_eq!(post_ping.status(), 405);
        assert_eq!(post_ping.headers().get("allow").unwrap(), "GET, HEAD");

        // 2. Progressive GET via proxy -> origin hit #1
        let video_url = Url::parse(&format!("{origin}/movie.mp4")).unwrap();
        let proxied = server.proxy_url(&video_url).unwrap();
        let r1 = client.get(&proxied).send().await.unwrap();
        assert_eq!(r1.status(), 200);
        let b1 = r1.bytes().await.unwrap();
        assert_eq!(&b1[..], &payload[..]);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // 3. Second Range GET via proxy -> 0 extra origin hits
        let r2 = client
            .get(&proxied)
            .header("Range", "bytes=100-1099")
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), 206);
        let b2 = r2.bytes().await.unwrap();
        assert_eq!(&b2[..], &payload[100..=1099]);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // 4. Out-of-bounds Range -> 416 with Content-Range
        let r416 = client
            .get(&proxied)
            .header("Range", "bytes=99999-100000")
            .send()
            .await
            .unwrap();
        assert_eq!(r416.status(), 416);
        assert_eq!(
            r416.headers().get("content-range").unwrap(),
            "bytes */16384"
        );

        // 5. Extensionless HLS URL detected via Content-Type (P1-5)
        let extless_hls = Url::parse(&format!("{origin}/extensionless-hls")).unwrap();
        let proxied_extless = server.proxy_url(&extless_hls).unwrap();
        let r_hls = client.get(&proxied_extless).send().await.unwrap();
        assert_eq!(r_hls.status(), 200);
        let text = r_hls.text().await.unwrap();
        assert!(text.contains(&format!(
            "{}/v1/{}/",
            server.info().base_url,
            server.info().session_token
        )));

        // 6. Invalid token -> 403
        let bad = format!(
            "{}/v1/wrongtoken/aHR0cHM6Ly9leGFtcGxlLmNvbS92Lm1wNA/v.mp4",
            server.info().base_url
        );
        let r4 = client.get(&bad).send().await.unwrap();
        assert_eq!(r4.status(), 403);

        server.stop();
        assert!(!server.is_running());
    }

    #[tokio::test]
    async fn lan_mode_uses_advertise_host_not_zero_ip() {
        let dir = TempDir::new().unwrap();
        let mut cfg = Config::new(dir.path());
        cfg.bind_host = BindHost::Lan;
        cfg.advertise_host = Some("192.168.1.42".into());
        let engine = CacheEngine::new(cfg, None).unwrap();
        let server = ProxyServer::start(engine).await.unwrap();
        assert!(server.info().base_url.starts_with("http://192.168.1.42:"));
        server.stop();
    }
}
