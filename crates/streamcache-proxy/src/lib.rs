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
    is_hls_url, parse_proxy_path, proxy_url, rewrite_playlist, BindHost, HeaderMap, ProxyInfo,
    RangeSpec, RequestedRange, StreamCacheError, PING_PATH,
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

        let host_for_url = match cfg.bind_host {
            BindHost::Localhost => "127.0.0.1".to_string(),
            BindHost::Lan => local_addr.ip().to_string(),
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

                        tokio::spawn(async move {
                            let svc = service_fn(move |req: Request<Incoming>| {
                                let eng = Arc::clone(&eng);
                                let inf = inf.clone();
                                let req_id = counter.fetch_add(1, Ordering::Relaxed);
                                async move {
                                    Ok::<_, std::convert::Infallible>(
                                        handle_request(req_id, req, eng, inf).await,
                                    )
                                }
                            });

                            if let Err(e) = http1::Builder::new().serve_connection(io, svc).await {
                                tracing::debug!(error = %e, "proxy connection closed");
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
) -> Response<ProxyBody> {
    let started = Instant::now();
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    if path == PING_PATH {
        return empty_response(StatusCode::NO_CONTENT);
    }

    if method != Method::GET && method != Method::HEAD {
        return empty_response(StatusCode::METHOD_NOT_ALLOWED);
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
            return empty_response(StatusCode::RANGE_NOT_SATISFIABLE);
        };
        match RangeSpec::parse(range_str) {
            Ok(spec) => RequestedRange::from_spec(Some(spec)),
            Err(_) => return empty_response(StatusCode::RANGE_NOT_SATISFIABLE),
        }
    } else {
        RequestedRange::Full
    };

    // HLS playlist path
    if is_hls_url(&target.original_url) {
        return handle_hls_request(
            req_id,
            method,
            target.original_url,
            client_headers,
            engine,
            info,
            started,
        )
        .await;
    }

    // Normal progressive / segment resource
    let data_req = DataRequest {
        url: target.original_url.clone(),
        range: requested_range,
        headers: client_headers,
    };

    let mut reader = match engine.open_reader(data_req) {
        Ok(r) => r,
        Err(e) => return map_error_response(&e),
    };

    let prep = match reader.prepare().await {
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
        req_id,
        target.original_url,
        status.as_u16(),
        started,
    );
    builder
        .body(body.boxed())
        .unwrap_or_else(|_| empty_response(StatusCode::INTERNAL_SERVER_ERROR))
}

async fn handle_hls_request(
    req_id: u64,
    method: Method,
    url: Url,
    headers: HeaderMap,
    engine: Arc<CacheEngine>,
    info: ProxyInfo,
    started: Instant,
) -> Response<ProxyBody> {
    let playlist = match engine.fetch_hls_playlist(url.clone(), headers).await {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(request_id = req_id, url = %url, error = %e, "HLS fetch failed");
            return map_error_response(&e);
        }
    };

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
    fn spawn(mut reader: Reader, req_id: u64, url: Url, status: u16, started: Instant) -> Self {
        let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(8);
        let cancel = reader.cancel_token();

        tokio::spawn(async move {
            loop {
                match reader.next_chunk().await {
                    Ok(Some(chunk)) => {
                        if tx.send(Ok(Frame::data(chunk))).await.is_err() {
                            // Client disconnected; Reader drop will cancel upstream & finalize partial cache
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        let _ = tx.send(Err(std::io::Error::other(e.to_string()))).await;
                        break;
                    }
                }
            }

            let sent = reader.bytes_read();
            let hit_ratio = if sent > 0 {
                reader.cache_hit_bytes() as f64 / sent as f64
            } else {
                0.0
            };
            tracing::info!(
                request_id = req_id,
                url = %url,
                status = status,
                bytes_sent = sent,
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
        StreamCacheError::RangeUnsatisfiable { total } => Response::builder()
            .status(StatusCode::RANGE_NOT_SATISFIABLE)
            .header(header::CONTENT_RANGE, format!("bytes */{total}"))
            .body(empty_body())
            .unwrap_or_else(|_| empty_response(StatusCode::RANGE_NOT_SATISFIABLE)),
        StreamCacheError::RangeMalformed => empty_response(StatusCode::RANGE_NOT_SATISFIABLE),
        StreamCacheError::UpstreamTimeout => empty_response(StatusCode::GATEWAY_TIMEOUT),
        StreamCacheError::Forbidden(_) => empty_response(StatusCode::FORBIDDEN),
        StreamCacheError::MalformedUrl(_) => empty_response(StatusCode::BAD_REQUEST),
        _ => empty_response(StatusCode::BAD_GATEWAY),
    }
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

    /// Spawn a simple in-process origin HTTP server supporting Range and HLS.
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
                            if path.ends_with(".m3u8") {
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
    async fn proxy_end_to_end_cache_hit_and_hls_rewrite() {
        let payload: Vec<u8> = (0..16_384).map(|i| (i % 233) as u8).collect();
        let playlist = "#EXTM3U\n#EXTINF:2.0,\nseg0.ts\n#EXT-X-ENDLIST\n".to_string();
        let (origin, hits) = spawn_test_origin(payload.clone(), playlist).await;

        let dir = TempDir::new().unwrap();
        let transport = ReqwestTransport::new().unwrap();
        let engine = CacheEngine::new(Config::new(dir.path()), Some(transport)).unwrap();
        let server = ProxyServer::start(Arc::clone(&engine)).await.unwrap();

        let client = reqwest::Client::new();

        // 1. Ping endpoint
        let ping_resp = client
            .get(format!("{}{}", server.info().base_url, PING_PATH))
            .send()
            .await
            .unwrap();
        assert_eq!(ping_resp.status(), 204);

        // 2. Progressive GET via proxy -> origin hit #1
        let video_url = Url::parse(&format!("{origin}/movie.mp4")).unwrap();
        let proxied = server.proxy_url(&video_url).unwrap();
        let r1 = client.get(&proxied).send().await.unwrap();
        assert_eq!(r1.status(), 200);
        let b1 = r1.bytes().await.unwrap();
        assert_eq!(&b1[..], &payload[..]);
        assert_eq!(hits.load(Ordering::SeqCst), 1);

        // 3. Second Range GET via proxy -> 0 extra origin hits!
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

        // 4. HLS playlist rewrite
        let hls_url = Url::parse(&format!("{origin}/hls/index.m3u8")).unwrap();
        let proxied_hls = server.proxy_url(&hls_url).unwrap();
        let r3 = client.get(&proxied_hls).send().await.unwrap();
        assert_eq!(r3.status(), 200);
        let text = r3.text().await.unwrap();
        assert!(text.contains(&format!(
            "{}/v1/{}/",
            server.info().base_url,
            server.info().session_token
        )));
        assert!(text.contains("/seg0.ts"));

        // 5. Invalid token -> 403
        let bad = format!(
            "{}/v1/wrongtoken/aHR0cHM6Ly9leGFtcGxlLmNvbS92Lm1wNA/v.mp4",
            server.info().base_url
        );
        let r4 = client.get(&bad).send().await.unwrap();
        assert_eq!(r4.status(), 403);

        server.stop();
        assert!(!server.is_running());
    }
}
