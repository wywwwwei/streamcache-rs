use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use reqwest::header::{HeaderName, HeaderValue};
use streamcache_core::{
    ContentRange, FlowControl, HeaderMap, Transport, TransportError, TransportEvents,
    TransportTask, UpstreamRequest, UpstreamResponseMeta,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

/// Optional `reqwest`-backed HTTP `Transport` for CLI, desktop, and tests.
///
/// On iOS and Android production apps, prefer the platform adapters
/// (`URLSession` / `OkHttp`) injected via UniFFI instead of this crate.
pub struct ReqwestTransport {
    client: reqwest::Client,
}

impl ReqwestTransport {
    pub fn new() -> Result<Arc<Self>, TransportError> {
        let client = reqwest::Client::builder()
            .pool_max_idle_per_host(8)
            .build()
            .map_err(|e| TransportError::Connect(e.to_string()))?;
        Ok(Arc::new(Self { client }))
    }

    pub fn with_client(client: reqwest::Client) -> Arc<Self> {
        Arc::new(Self { client })
    }
}

struct ReqwestTask {
    cancel: CancellationToken,
    paused: Arc<AtomicBool>,
    resume_notify: Arc<Notify>,
}

impl TransportTask for ReqwestTask {
    fn cancel(&self) {
        self.cancel.cancel();
        self.resume_notify.notify_waiters();
    }

    fn resume(&self) {
        self.paused.store(false, Ordering::Release);
        self.resume_notify.notify_waiters();
    }
}

impl Transport for ReqwestTransport {
    fn start(
        &self,
        request: UpstreamRequest,
        events: Arc<dyn TransportEvents>,
    ) -> Result<Box<dyn TransportTask>, TransportError> {
        let cancel = CancellationToken::new();
        let paused = Arc::new(AtomicBool::new(false));
        let resume_notify = Arc::new(Notify::new());

        let client = self.client.clone();
        let c = cancel.clone();
        let p = Arc::clone(&paused);
        let r = Arc::clone(&resume_notify);

        tokio::spawn(async move {
            let mut builder = client
                .get(request.url.as_str())
                .timeout(Duration::from_millis(request.timeout_ms.max(1)));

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

            let resp = tokio::select! {
                _ = c.cancelled() => {
                    events.on_complete(Err(TransportError::Cancelled));
                    return;
                }
                res = builder.send() => match res {
                    Ok(resp) => resp,
                    Err(e) => {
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

            let mut stream = resp.bytes_stream();
            loop {
                if p.load(Ordering::Acquire) {
                    tokio::select! {
                        _ = c.cancelled() => {
                            events.on_complete(Err(TransportError::Cancelled));
                            return;
                        }
                        _ = r.notified() => {}
                    }
                    continue;
                }

                let next = tokio::select! {
                    _ = c.cancelled() => {
                        events.on_complete(Err(TransportError::Cancelled));
                        return;
                    }
                    item = stream.next() => item,
                };

                match next {
                    Some(Ok(chunk)) => {
                        if events.on_chunk(chunk) == FlowControl::Pause {
                            p.store(true, Ordering::Release);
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
            paused,
            resume_notify,
        }))
    }
}
