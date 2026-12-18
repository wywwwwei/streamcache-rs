use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use parking_lot::Mutex;
use streamcache_core::{
    FlowControl, StreamCacheError, Transport, TransportError, TransportEvents, TransportTask,
    UpstreamRequest, UpstreamResponseMeta,
};
use tokio::sync::{oneshot, Notify};

/// Bounded byte-accounted streaming gate between synchronous `TransportEvents`
/// push callbacks and asynchronous consumers, with explicit `FlowControl::Pause`
/// / `TransportTask::resume()` backpressure, overflow cap, and dropped-sender detection.
pub struct FlowGate {
    meta_rx: Option<oneshot::Receiver<Result<UpstreamResponseMeta, StreamCacheError>>>,
    state: Arc<GateState>,
    task: Arc<Mutex<Option<Box<dyn TransportTask>>>>,
    eof: bool,
}

struct GateState {
    meta_tx: Mutex<Option<oneshot::Sender<Result<UpstreamResponseMeta, StreamCacheError>>>>,
    queue: Mutex<VecDeque<Bytes>>,
    buffered_bytes: AtomicUsize,
    high_water_bytes: usize,
    overflow_cap_bytes: usize,
    notify: Notify,
    completed: AtomicBool,
    complete_err: Mutex<Option<StreamCacheError>>,
    paused: AtomicBool,
    task: Arc<Mutex<Option<Box<dyn TransportTask>>>>,
}

impl GateState {
    fn maybe_resume(&self) {
        let resume_threshold = self.high_water_bytes / 2;
        if self.paused.load(Ordering::Acquire)
            && self.buffered_bytes.load(Ordering::Acquire) <= resume_threshold
            && self
                .paused
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            if let Some(ref task) = *self.task.lock() {
                tracing::debug!(
                    buffered_bytes = self.buffered_bytes.load(Ordering::Relaxed),
                    "flow gate resuming upstream transport"
                );
                task.resume();
            }
        }
    }
}

/// Wrapper implementing `TransportEvents` whose `Drop` guarantees the consumer
/// never busy-loops if a buggy transport drops `events` without calling `on_complete` (P2-6).
struct GateEvents {
    state: Arc<GateState>,
    finished: AtomicBool,
}

impl TransportEvents for GateEvents {
    fn on_response(&self, meta: UpstreamResponseMeta) {
        if let Some(tx) = self.state.meta_tx.lock().take() {
            let _ = tx.send(Ok(meta));
        }
    }

    fn on_chunk(&self, chunk: Bytes) -> FlowControl {
        if chunk.is_empty() {
            return FlowControl::Continue;
        }
        let chunk_len = chunk.len();
        let new_buffered = self
            .state
            .buffered_bytes
            .fetch_add(chunk_len, Ordering::AcqRel)
            + chunk_len;

        // Hard overflow cap in case a transport ignores Pause (P2-6)
        if new_buffered > self.state.overflow_cap_bytes {
            self.state
                .buffered_bytes
                .fetch_sub(chunk_len, Ordering::AcqRel);
            *self.state.complete_err.lock() = Some(StreamCacheError::Transport(
                "upstream ignored backpressure and exceeded overflow buffer cap".into(),
            ));
            self.state.completed.store(true, Ordering::Release);
            self.finished.store(true, Ordering::Release);
            if let Some(ref task) = *self.state.task.lock() {
                task.cancel();
            }
            self.state.notify.notify_waiters();
            return FlowControl::Pause;
        }

        self.state.queue.lock().push_back(chunk);
        self.state.notify.notify_one();

        if new_buffered >= self.state.high_water_bytes {
            if !self.state.paused.swap(true, Ordering::Release) {
                tracing::debug!(
                    buffered_bytes = new_buffered,
                    high_water = self.state.high_water_bytes,
                    "flow gate pausing upstream transport"
                );
            }
            FlowControl::Pause
        } else {
            FlowControl::Continue
        }
    }

    fn on_complete(&self, result: Result<(), TransportError>) {
        if self.finished.swap(true, Ordering::AcqRel) {
            return;
        }
        if let Err(e) = result {
            let kerr: StreamCacheError = e.into();
            if let Some(tx) = self.state.meta_tx.lock().take() {
                let _ = tx.send(Err(kerr.clone()));
            }
            *self.state.complete_err.lock() = Some(kerr);
        } else if let Some(tx) = self.state.meta_tx.lock().take() {
            let _ = tx.send(Err(StreamCacheError::Transport(
                "upstream completed without response headers".into(),
            )));
        }
        self.state.completed.store(true, Ordering::Release);
        self.state.notify.notify_waiters();
    }
}

impl Drop for GateEvents {
    fn drop(&mut self) {
        if !self.finished.swap(true, Ordering::AcqRel) {
            let err = StreamCacheError::Transport(
                "upstream transport dropped event sink without on_complete".into(),
            );
            if let Some(tx) = self.state.meta_tx.lock().take() {
                let _ = tx.send(Err(err.clone()));
            }
            *self.state.complete_err.lock() = Some(err);
            self.state.completed.store(true, Ordering::Release);
            self.state.notify.notify_waiters();
        }
    }
}

impl FlowGate {
    /// Start an upstream request via `transport` with strict byte-based `high_water_bytes`.
    pub fn start(
        transport: &dyn Transport,
        request: UpstreamRequest,
        high_water_bytes: usize,
    ) -> Result<Self, StreamCacheError> {
        let high_water = high_water_bytes.max(16 * 1024);
        let overflow_cap = (high_water.saturating_mul(4)).max(4 * 1024 * 1024);
        let (meta_tx, meta_rx) = oneshot::channel();
        let task_slot: Arc<Mutex<Option<Box<dyn TransportTask>>>> = Arc::new(Mutex::new(None));

        let state = Arc::new(GateState {
            meta_tx: Mutex::new(Some(meta_tx)),
            queue: Mutex::new(VecDeque::new()),
            buffered_bytes: AtomicUsize::new(0),
            high_water_bytes: high_water,
            overflow_cap_bytes: overflow_cap,
            notify: Notify::new(),
            completed: AtomicBool::new(false),
            complete_err: Mutex::new(None),
            paused: AtomicBool::new(false),
            task: Arc::clone(&task_slot),
        });

        let events = Arc::new(GateEvents {
            state: Arc::clone(&state),
            finished: AtomicBool::new(false),
        });

        let task = transport.start(request, events)?;
        *task_slot.lock() = Some(task);

        Ok(Self {
            meta_rx: Some(meta_rx),
            state,
            task: task_slot,
            eof: false,
        })
    }

    pub fn buffered_bytes(&self) -> usize {
        self.state.buffered_bytes.load(Ordering::Acquire)
    }

    /// Wait for the upstream response headers (with header timeout).
    pub async fn wait_response(
        &mut self,
        timeout_ms: u64,
    ) -> Result<UpstreamResponseMeta, StreamCacheError> {
        let rx = self
            .meta_rx
            .take()
            .ok_or_else(|| StreamCacheError::Internal("wait_response called twice".into()))?;
        let dur = Duration::from_millis(timeout_ms.max(1));
        match tokio::time::timeout(dur, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(StreamCacheError::UpstreamCancelled),
            Err(_) => {
                self.cancel();
                Err(StreamCacheError::UpstreamTimeout)
            }
        }
    }

    /// Pull the next chunk with per-chunk idle timeout (P0-6, P1-5).
    pub async fn next_chunk(
        &mut self,
        idle_timeout_ms: u64,
    ) -> Result<Option<Bytes>, StreamCacheError> {
        if self.eof {
            return Ok(None);
        }

        let dur = Duration::from_millis(idle_timeout_ms.max(1));

        loop {
            // Register notified future BEFORE checking queue so we never miss a wake!
            let notified = self.state.notify.notified();

            if let Some(chunk) = self.state.queue.lock().pop_front() {
                self.state
                    .buffered_bytes
                    .fetch_sub(chunk.len(), Ordering::AcqRel);
                self.state.maybe_resume();
                return Ok(Some(chunk));
            }

            if self.state.completed.load(Ordering::Acquire) {
                self.eof = true;
                if let Some(err) = self.state.complete_err.lock().take() {
                    return Err(err);
                }
                return Ok(None);
            }

            self.state.maybe_resume();

            if tokio::time::timeout(dur, notified).await.is_err() {
                self.cancel();
                self.eof = true;
                return Err(StreamCacheError::UpstreamTimeout);
            }
        }
    }

    pub fn cancel(&self) {
        if let Some(ref task) = *self.task.lock() {
            task.cancel();
        }
    }
}

impl Drop for FlowGate {
    fn drop(&mut self) {
        if !self.eof {
            self.cancel();
        }
    }
}
