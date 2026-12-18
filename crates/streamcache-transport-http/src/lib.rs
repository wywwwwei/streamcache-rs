use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use reqwest::header::{HeaderName, HeaderValue};
use reqwest::redirect::Policy;
use streamcache_core::{
    ContentRange, FlowControl, HeaderMap, Transport, TransportError, TransportEvents,
    TransportTask, UpstreamRequest, UpstreamResponseMeta,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Optional `reqwest`-backed HTTP `Transport` for CLI, desktop, and tests.
///
/// Implements the full `Transport` contract:
/// - Separate connect, response-header, and per-chunk idle timeouts (P0-6).
/// - Epoch-based Pause/Resume so a `resume()` racing with `on_chunk() -> Pause`
///   never loses a wakeup (P0-1).
/// - Configurable redirect following (`request.follow_redirects`).
pub struct ReqwestTransport {
    client_follow: reqwest::Client,
    client_no_redirect: reqwest::Client,
}

impl ReqwestTransport {
    pub fn new() -> Result<Arc<Self>, TransportError> {
        let client_follow = reqwest::Client::builder()
            .pool_max_idle_per_host(8)
            .connect_timeout(Duration::from_secs(10))
            .build()
            .map_err(|e| TransportError::Connect(e.to_string()))?;

        let client_no_redirect = reqwest::Client::builder()
            .pool_max_idle_per_host(8)
            .connect_timeout(Duration::from_secs(10))
            .redirect(Policy::none())
            .build()
            .map_err(|e| TransportError::Connect(e.to_string()))?;

        Ok(Arc::new(Self {
            client_follow,
            client_no_redirect,
        }))
    }

    pub fn with_client(client: reqwest::Client) -> Arc<Self> {
        let client_no_redirect = reqwest::Client::builder()
            .redirect(Policy::none())
            .build()
            .unwrap_or_else(|_| client.clone());
        Arc::new(Self {
            client_follow: client,
            client_no_redirect,
        })
    }
}

struct ReqwestTask {
    cancel: CancellationToken,
    resume_epoch: Arc<AtomicU64>,
    resume_notify: Arc<Notify>,
}

impl TransportTask for ReqwestTask {
    fn cancel(&self) {
        self.cancel.cancel();
        self.resume_epoch.fetch_add(1, Ordering::Release);
        self.resume_notify.notify_waiters();
    }

    fn resume(&self) {
        // Increment epoch BEFORE notifying so any concurrent pause check observes it (P0-1)
        self.resume_epoch.fetch_add(1, Ordering::Release);
        self.resume_notify.notify_one();
    }
}

impl Transport for ReqwestTransport {
    fn start(
        &self,
        request: UpstreamRequest,
        events: Arc<dyn TransportEvents>,
    ) -> Result<Box<dyn TransportTask>, TransportError> {
        let cancel = CancellationToken::new();
        let resume_epoch = Arc::new(AtomicU64::new(0));
        let resume_notify = Arc::new(Notify::new());

        let client = if request.follow_redirects {
            self.client_follow.clone()
        } else {
            self.client_no_redirect.clone()
        };
        let c = cancel.clone();
        let epoch_ref = Arc::clone(&resume_epoch);
        let notify_ref = Arc::clone(&resume_notify);

        tokio::spawn(async move {
            let mut builder = client.get(request.url.as_str());

            for (k, v) in request.headers.iter() {
                if let (Ok(name), Ok(val)) = (
                    HeaderName::from_bytes(k.as_bytes()),
                    HeaderValue::from_str(v),
                ) {
                    builder = builder.header(name, val);
                }
            }

            if let Some(range) = request.range {
                builder = builder.header("range", range.to_http_range_header());
            }

            // Header phase timeout (NOT total download duration — P0-6)
            let header_timeout = Duration::from_millis(request.timeout_ms.max(1));
            let resp = tokio::select! {
                _ = c.cancelled() => {
                    events.on_complete(Err(TransportError::Cancelled));
                    return;
                }
                timed = tokio::time::timeout(header_timeout, builder.send()) => match timed {
                    Ok(Ok(resp)) => resp,
                    Ok(Err(e)) => {
                        let err = if e.is_timeout() {
                            TransportError::Timeout
                        } else if e.is_connect() {
                            TransportError::Connect(e.to_string())
                        } else {
                            TransportError::Io(e.to_string())
                        };
                        events.on_complete(Err(err));
                        return;
                    }
                    Err(_) => {
                        events.on_complete(Err(TransportError::Timeout));
                        return;
                    }
                }
            };

            let status = resp.status().as_u16();
            let final_url = resp.url().clone();
            let mut headers = HeaderMap::new();
            for (k, v) in resp.headers() {
                if let Ok(s) = v.to_str() {
                    headers.insert(k.as_str().to_string(), s.to_string());
                }
            }
            let content_length = headers
                .get("content-length")
                .and_then(|s| s.trim().parse::<u64>().ok());
            let content_range = headers
                .get("content-range")
                .and_then(|s| ContentRange::parse(s).ok());

            events.on_response(UpstreamResponseMeta {
                status,
                final_url,
                headers,
                content_length,
                content_range,
            });

            // Body phase with per-chunk idle timeout (reset on every chunk — P0-6)
            let idle_timeout = Duration::from_millis(request.idle_timeout_ms.max(1));
            let mut stream = resp.bytes_stream();
            loop {
                let next = tokio::select! {
                    _ = c.cancelled() => {
                        events.on_complete(Err(TransportError::Cancelled));
                        return;
                    }
                    timed = tokio::time::timeout(idle_timeout, stream.next()) => match timed {
                        Ok(item) => item,
                        Err(_) => {
                            events.on_complete(Err(TransportError::Timeout));
                            return;
                        }
                    }
                };

                match next {
                    Some(Ok(chunk)) => {
                        // Capture epoch BEFORE on_chunk so a racing resume() is never lost (P0-1)
                        let before_epoch = epoch_ref.load(Ordering::Acquire);
                        if events.on_chunk(chunk) == FlowControl::Pause {
                            loop {
                                if c.is_cancelled() {
                                    events.on_complete(Err(TransportError::Cancelled));
                                    return;
                                }
                                let notified = notify_ref.notified();
                                if epoch_ref.load(Ordering::Acquire) != before_epoch {
                                    break;
                                }
                                tokio::select! {
                                    _ = c.cancelled() => {
                                        events.on_complete(Err(TransportError::Cancelled));
                                        return;
                                    }
                                    _ = notified => {}
                                }
                            }
                        }
                    }
                    Some(Err(e)) => {
                        let err = if e.is_timeout() {
                            TransportError::Timeout
                        } else {
                            TransportError::Io(e.to_string())
                        };
                        events.on_complete(Err(err));
                        return;
                    }
                    None => {
                        events.on_complete(Ok(()));
                        return;
                    }
                }
            }
        });

        Ok(Box::new(ReqwestTask {
            cancel,
            resume_epoch,
            resume_notify,
        }))
    }
}
