use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use bytes::Bytes;
use parking_lot::Mutex;
use streamcache_core::{
    FlowControl, StreamCacheError, Transport, TransportError, TransportEvents, TransportTask,
    UpstreamRequest, UpstreamResponseMeta,
};
use tokio::sync::{mpsc, oneshot, Notify};

/// Bounded per-source streaming channel between `TransportEvents` (sync push)
/// and async `Reader` (async pull), with explicit `FlowControl::Pause`/`resume`.
pub struct NetworkStream {
    meta_rx: Option<oneshot::Receiver<Result<UpstreamResponseMeta, StreamCacheError>>>,
    chunk_rx: mpsc::Receiver<Result<Bytes, StreamCacheError>>,
    state: Arc<StreamState>,
    task: Arc<Mutex<Option<Box<dyn TransportTask>>>>,
    eof: bool,
}

struct StreamState {
    meta_tx: Mutex<Option<oneshot::Sender<Result<UpstreamResponseMeta, StreamCacheError>>>>,
    chunk_tx: mpsc::Sender<Result<Bytes, StreamCacheError>>,
    overflow: Mutex<VecDeque<Bytes>>,
    overflow_notify: Notify,
    completed: AtomicBool,
    complete_err: Mutex<Option<StreamCacheError>>,
    paused: AtomicBool,
    resume_threshold: usize,
    task: Arc<Mutex<Option<Box<dyn TransportTask>>>>,
}

impl StreamState {
    fn maybe_resume(&self) {
        if self.paused.load(Ordering::Acquire)
            && self.overflow.lock().is_empty()
            && self.chunk_tx.capacity() >= self.resume_threshold
            && self
                .paused
                .compare_exchange(true, false, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            if let Some(ref task) = *self.task.lock() {
                task.resume();
            }
        }
    }
}

impl TransportEvents for StreamState {
    fn on_response(&self, meta: UpstreamResponseMeta) {
        if let Some(tx) = self.meta_tx.lock().take() {
            let _ = tx.send(Ok(meta));
        }
    }

    fn on_chunk(&self, chunk: Bytes) -> FlowControl {
        if chunk.is_empty() {
            return FlowControl::Continue;
        }
        // If overflow already has items, keep strict FIFO order in overflow.
        {
            let mut ov = self.overflow.lock();
            if !ov.is_empty() {
                ov.push_back(chunk);
                self.paused.store(true, Ordering::Release);
                self.overflow_notify.notify_one();
                return FlowControl::Pause;
            }
        }

        match self.chunk_tx.try_send(Ok(chunk)) {
            Ok(()) => {
                if self.chunk_tx.capacity() == 0 {
                    self.paused.store(true, Ordering::Release);
                    FlowControl::Pause
                } else {
                    FlowControl::Continue
                }
            }
            Err(mpsc::error::TrySendError::Full(Ok(item))) => {
                self.overflow.lock().push_back(item);
                self.paused.store(true, Ordering::Release);
                self.overflow_notify.notify_one();
                FlowControl::Pause
            }
            Err(_) => FlowControl::Pause,
        }
    }

    fn on_complete(&self, result: Result<(), TransportError>) {
        if let Err(e) = result {
            let kerr: StreamCacheError = e.into();
            if let Some(tx) = self.meta_tx.lock().take() {
                let _ = tx.send(Err(kerr.clone()));
            }
            *self.complete_err.lock() = Some(kerr);
        } else if let Some(tx) = self.meta_tx.lock().take() {
            // Stream completed without ever sending response headers
            let _ = tx.send(Err(StreamCacheError::Transport(
                "upstream completed without response headers".into(),
            )));
        }
        self.completed.store(true, Ordering::Release);
        self.overflow_notify.notify_waiters();
    }
}

impl NetworkStream {
    /// Start an upstream request via `transport` with a bounded buffer of `channel_slots` chunks.
    pub fn start(
        transport: &dyn Transport,
        request: UpstreamRequest,
        channel_slots: usize,
    ) -> Result<Self, StreamCacheError> {
        let slots = channel_slots.max(2);
        let (meta_tx, meta_rx) = oneshot::channel();
        let (chunk_tx, chunk_rx) = mpsc::channel(slots);
        let task_slot: Arc<Mutex<Option<Box<dyn TransportTask>>>> = Arc::new(Mutex::new(None));

        let state = Arc::new(StreamState {
            meta_tx: Mutex::new(Some(meta_tx)),
            chunk_tx,
            overflow: Mutex::new(VecDeque::new()),
            overflow_notify: Notify::new(),
            completed: AtomicBool::new(false),
            complete_err: Mutex::new(None),
            paused: AtomicBool::new(false),
            resume_threshold: (slots / 2).max(1),
            task: Arc::clone(&task_slot),
        });

        let task = transport.start(request, Arc::clone(&state) as Arc<dyn TransportEvents>)?;
        *task_slot.lock() = Some(task);

        Ok(Self {
            meta_rx: Some(meta_rx),
            chunk_rx,
            state,
            task: task_slot,
            eof: false,
        })
    }

    /// Wait for the upstream response headers (with optional timeout).
    pub async fn wait_response(
        &mut self,
        timeout_ms: u64,
    ) -> Result<UpstreamResponseMeta, StreamCacheError> {
        let rx = self
            .meta_rx
            .take()
            .ok_or_else(|| StreamCacheError::Internal("wait_response called twice".into()))?;
        let dur = std::time::Duration::from_millis(timeout_ms.max(1));
        match tokio::time::timeout(dur, rx).await {
            Ok(Ok(res)) => res,
            Ok(Err(_)) => Err(StreamCacheError::UpstreamCancelled),
            Err(_) => {
                self.cancel();
                Err(StreamCacheError::UpstreamTimeout)
            }
        }
    }

    /// Pull the next chunk from the upstream stream, resuming the transport
    /// when buffer capacity recovers.
    pub async fn next_chunk(&mut self) -> Result<Option<Bytes>, StreamCacheError> {
        if self.eof {
            return Ok(None);
        }

        loop {
            // 1. Drain primary bounded channel first (FIFO order before overflow)
            if let Ok(item) = self.chunk_rx.try_recv() {
                self.state.maybe_resume();
                return item.map(Some);
            }

            // 2. Drain overflow queue if primary channel is empty
            if let Some(chunk) = self.state.overflow.lock().pop_front() {
                self.state.maybe_resume();
                return Ok(Some(chunk));
            }

            // 3. Check if stream completed
            if self.state.completed.load(Ordering::Acquire) {
                self.eof = true;
                if let Some(err) = self.state.complete_err.lock().take() {
                    return Err(err);
                }
                return Ok(None);
            }

            self.state.maybe_resume();

            // 4. Wait for either a new channel message or completion/overflow notification
            tokio::select! {
                maybe = self.chunk_rx.recv() => {
                    match maybe {
                        Some(item) => {
                            self.state.maybe_resume();
                            return item.map(Some);
                        }
                        None => {
                            // Sender dropped
                            continue;
                        }
                    }
                }
                _ = self.state.overflow_notify.notified() => {
                    continue;
                }
            }
        }
    }

    pub fn cancel(&self) {
        if let Some(ref task) = *self.task.lock() {
            task.cancel();
        }
    }
}

impl Drop for NetworkStream {
    fn drop(&mut self) {
        if !self.eof {
            self.cancel();
        }
    }
}
