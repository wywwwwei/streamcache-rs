use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use clap::{Parser, Subcommand};
use http::{header, Request, Response, StatusCode};
use http_body::{Body, Frame};
use http_body_util::{combinators::BoxBody, BodyExt, Empty};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use streamcache_cache::CacheStore;
use streamcache_core::{
    proxy_url, rewrite_playlist, BindHost, Config, HeaderMap, RangeSpec, RequestedRange,
};
use streamcache_engine::{CacheEngine, DataRequest};
use streamcache_proxy::ProxyServer;
use streamcache_transport_http::ReqwestTransport;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use url::Url;

#[derive(Parser)]
#[command(
    name = "streamcache-cli",
    version,
    about = "Local HTTP media cache proxy, cache inspector, HLS rewriter, and benchmark origin"
)]
struct Cli {
    /// Cache directory path
    #[arg(long, default_value = "/tmp/streamcache", global = true)]
    cache_dir: PathBuf,

    /// Maximum cache size in MiB
    #[arg(long, default_value_t = 500, global = true)]
    max_cache_mib: u64,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Start the local HTTP caching proxy server
    Serve {
        #[arg(long, default_value_t = 0)]
        port: u16,
        #[arg(long, default_value_t = false)]
        lan: bool,
        #[arg(long)]
        advertise_host: Option<String>,
        #[arg(long)]
        token: Option<String>,
    },
    /// Generate a proxy URL for a given original URL
    ProxyUrl {
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        base: String,
        #[arg(long, default_value = "devtoken")]
        token: String,
        url: String,
    },
    /// Preload a progressive URL (optionally with Range `start-end`)
    Preload {
        url: String,
        #[arg(long)]
        range: Option<String>,
    },
    /// Preload an HLS VOD playlist and all segments
    PreloadHls { url: String },
    /// Inspect or manage on-disk cache entries
    Cache {
        #[command(subcommand)]
        action: CacheAction,
    },
    /// HLS playlist utilities
    Playlist {
        #[command(subcommand)]
        action: PlaylistAction,
    },
    /// Run a streaming local benchmark origin server (Range + HLS + latency + bandwidth throttle)
    BenchOrigin {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long, default_value_t = 9000)]
        port: u16,
        #[arg(long, default_value_t = 0)]
        latency_ms: u64,
        /// Optional bandwidth throttle in KiB/s (0 = unlimited)
        #[arg(long, default_value_t = 0)]
        throttle_kbps: u64,
    },
}

#[derive(Subcommand)]
enum CacheAction {
    List,
    Inspect { url: String },
    Assemble { url: String },
    Delete { url: String },
    DeleteAll,
}

#[derive(Subcommand)]
enum PlaylistAction {
    Rewrite {
        file: PathBuf,
        #[arg(long)]
        base: String,
        #[arg(long, default_value = "http://127.0.0.1:8080")]
        proxy_base: String,
        #[arg(long, default_value = "devtoken")]
        token: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "streamcache=info".into()),
        )
        .init();

    let cli = Cli::parse();
    let mut config = Config::new(&cli.cache_dir);
    config.max_cache_bytes = cli.max_cache_mib * 1024 * 1024;

    match cli.command {
        Commands::Serve {
            port,
            lan,
            advertise_host,
            token,
        } => {
            config.port = port;
            config.bind_host = if lan {
                BindHost::Lan
            } else {
                BindHost::Localhost
            };
            config.advertise_host = advertise_host;
            config.session_token = token;

            let transport = ReqwestTransport::new()?;
            let engine = CacheEngine::new(config, Some(transport))?;
            let server = ProxyServer::start(Arc::clone(&engine)).await?;
            let info = server.info();
            println!("Proxy listening on {}", info.bind_addr);
            println!("Base URL:      {}", info.base_url);
            println!("Session token: {}", info.session_token);
            println!("Health check:  {}/__sc_ping__", info.base_url);
            println!("Press Ctrl+C to stop...");

            tokio::signal::ctrl_c().await?;
            server.stop();
            engine.flush_metadata()?;
        }
        Commands::ProxyUrl { base, token, url } => {
            let parsed = Url::parse(&url)?;
            let out = proxy_url(&base, &token, &parsed)?;
            println!("{out}");
        }
        Commands::Preload { url, range } => {
            let parsed = Url::parse(&url)?;
            let req_range = match range {
                Some(r) => {
                    let spec = RangeSpec::parse(&format!("bytes={r}"))?;
                    RequestedRange::from_spec(Some(spec))
                }
                None => RequestedRange::Full,
            };
            let transport = ReqwestTransport::new()?;
            let engine = CacheEngine::new(config, Some(transport))?;
            let handle = engine.preload(DataRequest {
                url: parsed.clone(),
                range: req_range,
                headers: HeaderMap::new(),
            });
            handle.wait().await?;
            engine.flush_metadata()?;
            println!("Preload complete for {parsed}");
        }
        Commands::PreloadHls { url } => {
            let parsed = Url::parse(&url)?;
            let transport = ReqwestTransport::new()?;
            let engine = CacheEngine::new(config, Some(transport))?;
            let handle = engine.preload_hls(parsed.clone(), HeaderMap::new());
            handle.wait().await?;
            engine.flush_metadata()?;
            println!("HLS VOD preload complete for {parsed}");
        }
        Commands::Cache { action } => {
            let store = CacheStore::open(&config)?;
            match action {
                CacheAction::List => {
                    let items = store.all_items();
                    println!(
                        "Total cached bytes: {} ({} items)",
                        store.total_cache_bytes(),
                        items.len()
                    );
                    for item in items {
                        println!(
                            "- [{}] {} ({}/{:?} bytes, complete={})",
                            &item.key[..12],
                            item.original_url,
                            item.cached_len,
                            item.total_len,
                            item.complete
                        );
                    }
                }
                CacheAction::Inspect { url } => {
                    let parsed = Url::parse(&url)?;
                    let (_, key) = config.cache_key_for_url(&parsed);
                    match store.cache_item(&key) {
                        Some(item) => println!("{item:#?}"),
                        None => println!("Not cached: {url}"),
                    }
                }
                CacheAction::Assemble { url } => {
                    let parsed = Url::parse(&url)?;
                    let (_, key) = config.cache_key_for_url(&parsed);
                    match store.assemble_complete_file(&key)? {
                        Some(path) => println!("Assembled complete file: {}", path.display()),
                        None => println!("Resource is not complete or not cached: {url}"),
                    }
                }
                CacheAction::Delete { url } => {
                    let parsed = Url::parse(&url)?;
                    let (_, key) = config.cache_key_for_url(&parsed);
                    store.delete_url(&key)?;
                    println!("Deleted cache for {url}");
                }
                CacheAction::DeleteAll => {
                    store.delete_all()?;
                    println!("Deleted all idle cache entries");
                }
            }
        }
        Commands::Playlist { action } => match action {
            PlaylistAction::Rewrite {
                file,
                base,
                proxy_base,
                token,
            } => {
                let content = std::fs::read_to_string(&file)?;
                let base_url = Url::parse(&base)?;
                let out =
                    rewrite_playlist(&content, &base_url, |u| proxy_url(&proxy_base, &token, u))?;
                print!("{out}");
            }
        },
        Commands::BenchOrigin {
            dir,
            port,
            latency_ms,
            throttle_kbps,
        } => {
            run_bench_origin(dir, port, latency_ms, throttle_kbps).await?;
        }
    }

    Ok(())
}

type BenchBody = BoxBody<Bytes, std::io::Error>;

struct ChannelBody(mpsc::Receiver<Result<Frame<Bytes>, std::io::Error>>);

impl Body for ChannelBody {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        self.0.poll_recv(cx)
    }
}

fn empty_bench_body() -> BenchBody {
    Empty::<Bytes>::new()
        .map_err(|never| match never {})
        .boxed()
}

async fn run_bench_origin(
    dir: PathBuf,
    port: u16,
    latency_ms: u64,
    throttle_kbps: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    let canonical_root = std::fs::canonicalize(&dir)?;
    let listener = TcpListener::bind(("0.0.0.0", port)).await?;
    let addr = listener.local_addr()?;
    println!(
        "Benchmark origin serving {} on http://{} (latency={}ms, throttle={} KiB/s)",
        canonical_root.display(),
        addr,
        latency_ms,
        throttle_kbps
    );

    loop {
        let (stream, _) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let root = canonical_root.clone();

        tokio::spawn(async move {
            let svc = service_fn(move |req: Request<Incoming>| {
                let root = root.clone();
                async move {
                    if latency_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(latency_ms)).await;
                    }
                    let rel = req.uri().path().trim_start_matches('/');
                    if rel.is_empty() {
                        return Ok::<_, std::convert::Infallible>(
                            Response::builder()
                                .status(StatusCode::NOT_FOUND)
                                .body(empty_bench_body())
                                .unwrap(),
                        );
                    }
                    // Canonical path + prefix check prevents traversal & symlink escape (P2-9)
                    let candidate = root.join(rel);
                    let Ok(resolved) = tokio::fs::canonicalize(&candidate).await else {
                        return Ok(Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(empty_bench_body())
                            .unwrap());
                    };
                    if !resolved.starts_with(&root) || !resolved.is_file() {
                        return Ok(Response::builder()
                            .status(StatusCode::FORBIDDEN)
                            .body(empty_bench_body())
                            .unwrap());
                    }

                    let Ok(md) = tokio::fs::metadata(&resolved).await else {
                        return Ok(Response::builder()
                            .status(StatusCode::NOT_FOUND)
                            .body(empty_bench_body())
                            .unwrap());
                    };
                    let total = md.len();
                    let ct = guess_content_type(rel);

                    let (status, start, len, content_range) =
                        if let Some(rv) = req.headers().get(header::RANGE) {
                            let parsed_range = rv
                                .to_str()
                                .ok()
                                .and_then(|s| RangeSpec::parse(s).ok())
                                .and_then(|spec| spec.resolve(total).ok());
                            let Some(r) = parsed_range else {
                                return Ok(Response::builder()
                                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                                    .header(header::CONTENT_RANGE, format!("bytes */{total}"))
                                    .body(empty_bench_body())
                                    .unwrap());
                            };
                            (
                                StatusCode::PARTIAL_CONTENT,
                                r.start,
                                r.len(),
                                Some(format!("bytes {}-{}/{}", r.start, r.end, total)),
                            )
                        } else {
                            (StatusCode::OK, 0, total, None)
                        };

                    // Stream file in 64 KiB chunks with optional throttle (P2-9)
                    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);
                    tokio::spawn(async move {
                        let Ok(mut file) = tokio::fs::File::open(&resolved).await else {
                            return;
                        };
                        if file.seek(std::io::SeekFrom::Start(start)).await.is_err() {
                            return;
                        }
                        let mut remaining = len;
                        let mut buf = vec![0u8; 64 * 1024];
                        while remaining > 0 {
                            let want = (remaining as usize).min(buf.len());
                            match file.read(&mut buf[..want]).await {
                                Ok(0) => break,
                                Ok(n) => {
                                    remaining -= n as u64;
                                    if throttle_kbps > 0 {
                                        let bytes_per_sec = throttle_kbps * 1024;
                                        let delay_us = (n as u64).saturating_mul(1_000_000)
                                            / bytes_per_sec.max(1);
                                        if delay_us > 0 {
                                            tokio::time::sleep(Duration::from_micros(delay_us))
                                                .await;
                                        }
                                    }
                                    if tx
                                        .send(Ok(Frame::data(Bytes::copy_from_slice(&buf[..n]))))
                                        .await
                                        .is_err()
                                    {
                                        break;
                                    }
                                }
                                Err(e) => {
                                    let _ = tx.send(Err(e)).await;
                                    break;
                                }
                            }
                        }
                    });

                    let mut b = Response::builder()
                        .status(status)
                        .header(header::CONTENT_TYPE, ct)
                        .header(header::ACCEPT_RANGES, "bytes")
                        .header(header::CONTENT_LENGTH, len.to_string());
                    if let Some(cr) = content_range {
                        b = b.header(header::CONTENT_RANGE, cr);
                    }
                    Ok(b.body(ChannelBody(rx).boxed()).unwrap())
                }
            });
            let _ = http1::Builder::new().serve_connection(io, svc).await;
        });
    }
}

fn guess_content_type(path: &str) -> &'static str {
    let lower = path.to_ascii_lowercase();
    if lower.ends_with(".mp4") || lower.ends_with(".m4s") {
        "video/mp4"
    } else if lower.ends_with(".m3u8") || lower.ends_with(".m3u") {
        "application/vnd.apple.mpegurl"
    } else if lower.ends_with(".ts") {
        "video/mp2t"
    } else if lower.ends_with(".mp3") {
        "audio/mpeg"
    } else if lower.ends_with(".aac") {
        "audio/aac"
    } else {
        "application/octet-stream"
    }
}
