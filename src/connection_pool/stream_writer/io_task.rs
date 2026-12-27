/// Truly lock-free streaming handle with dedicated background writer
#[derive(Clone)]
pub struct LockFreeStreamHandle {
    /// Unique per-handle id used to ignore disconnect callbacks from stale connections.
    instance_id: u64,
    /// Lifecycle ownership for exactly-once failure cleanup. Shared by every
    /// handle clone and the IO task's exit guard, so completed dedup state can
    /// be reclaimed when this physical stream is truly gone.
    failure_lifecycle: Arc<crate::registry::FailureLifecycleOwner>,
    addr: SocketAddr,
    channel_id: ChannelId,
    sequence_counter: Arc<AtomicUsize>,
    /// Direction-local stream IDs. IDs never wrap on a live connection.
    next_stream_id: Arc<AtomicU32>,
    bytes_written: Arc<AtomicUsize>, // This tracks actual TCP bytes written
    /// Dedicated progress notifier for `wait_until_bytes_written`, gated by
    /// `bytes_written_waiters` so steady-state write batches do not lock
    /// `exit_notify` or wake parked `wait_for_exit()` tasks (`REM-POOL-P1-05`).
    bytes_written_notify: Arc<Notify>,
    bytes_written_waiters: Arc<AtomicUsize>,
    shutdown_signal: Arc<AtomicBool>,
    exit_flag: Arc<AtomicBool>,
    exit_notify: Arc<Notify>,
    /// Incremented by the IO task whenever any inbound bytes or frame progress
    /// is read from the peer stream. Used by bounded incumbent liveness probes.
    inbound_activity_counter: Arc<std::sync::atomic::AtomicU64>,
    inbound_activity_notify: Arc<Notify>,
    liveness_probe_waiters: Arc<AtomicUsize>,
    /// Set by a caller that is authoritatively retiring THIS instance while
    /// its `correlation` tracker is still shared with a live sibling
    /// instance for the same peer (see
    /// `LockFreeConnection::abort_tasks_keep_correlation`). The IO task's
    /// `ExitGuard` checks this before its own peer/addr-based supersession
    /// inference, which can otherwise lag the caller's already-published
    /// decision by a check-then-act window.
    known_superseded: Arc<AtomicBool>,
    /// True once the IO task ended for an expected reason (peer close between
    /// frames, or a completed local graceful close).
    orderly_exit: Arc<AtomicBool>,
    flush_pending: Arc<AtomicBool>,
    /// Atomic flag for coordinating streaming mode. Read by the IO task and
    /// `is_streaming_active` as a cheap observability signal; the actual mutual
    /// exclusion is enforced by `stream_gate`. True while a stream's frames
    /// are being queued onto the wire (gate held); an ask that has finished
    /// queueing its frames releases the gate and clears this flag *before*
    /// awaiting its response (T3, 2026-07-17 QA).
    streaming_active: Arc<AtomicBool>,
    /// ACTOR_REM_2 R16e: single-permit gate serializing `stream_large_message` /
    /// `stream_response` on this handle. Losers park on the permit instead of
    /// busy-spinning a failed CAS + `yield_now` for the winner's entire stream
    /// duration (which starved the loser and burned a scheduler slot per poll).
    stream_gate: Arc<tokio::sync::Semaphore>,
    /// Outbound route bindings for this exact transport instance. The gate
    /// keeps a newly enqueued RouteBind immediately ahead of its first ask.
    outbound_routes: Arc<crate::route_interning::OutboundRouteTable>,
    route_bind_gate: Arc<tokio::sync::Mutex<()>>,
    /// Lock-free write queue for payload writes
    write_queue: Arc<WriteQueue>,
    /// Reserved lock-free queue for latency-critical control replies. This is
    /// intentionally independent from `write_queue`: ordinary traffic must
    /// not consume the admission capacity needed for a control-plane reply.
    immediate_write_queue: Arc<WriteQueue>,
    /// Bounded streaming command queue for background task.
    streaming_queue: Arc<StreamingQueue>,
    /// Bounded out-of-band stream-abort table drained by the IO writer task.
    aborted_streams: Arc<AbortedStreams>,
    /// Bounded counter of detached streaming-reply tasks currently in flight on
    /// this connection so `io_task` never blocks on `stream_gate` /
    /// `streaming_queue` and reply floods immediately NACK with backpressure.
    inflight_streaming_replies: Arc<AtomicUsize>,
    /// Bounded lease records whose delivery is owned by this IO task.
    reply_slots: Arc<crate::connection_pool::reply_slots::ReplySlots>,
    /// Buffer configuration that determines sizes and thresholds
    buffer_config: BufferConfig,
    /// Max allowed frame payload size (msg_len, excluding 4-byte length prefix).
    ///
    /// This comes from the registry config and is used to bound streaming chunk sizes so
    /// streaming frames themselves never exceed the reader limit.
    max_message_size: usize,
    /// Optional schema/version hash for protocol guardrails.
    schema_hash: Option<u64>,
    /// Gates `write_routed_actor_ask` (and so `RouteBind`) behind a fresh
    /// outbound connection's own identifying `FullSync` being enqueued
    /// first. `true` (not gated) for every handle by default; only
    /// `finalize_new_outbound_connection` ever arms this via
    /// `begin_identify_gate`, immediately after construction and before
    /// the handle is shared with anything that could enqueue onto it.
    identify_ready: Arc<AtomicBool>,
    /// Test hook. Fired inside [`Self::wait_for_exit`]'s loop after
    /// observing `exit_flag` still clear but before awaiting the
    /// notification, so a test can land a concurrent exit (`exit_flag`
    /// store + `notify_waiters`) deterministically in that exact window
    /// instead of racing for it — same technique as `OutboundDialGate`'s
    /// `race_hook`. `Arc`-wrapped (unlike `OutboundDialGate`'s own,
    /// non-`Clone` field) so every `#[derive(Clone)]` copy of this handle
    /// shares the one hook, matching how `exit_flag`/`exit_notify` are
    /// already shared.
    #[cfg(test)]
    wait_for_exit_race_hook: Arc<std::sync::Mutex<Option<Box<dyn Fn() + Send + Sync>>>>,
}

impl LockFreeStreamHandle {
    fn next_instance_id() -> u64 {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        NEXT_ID.fetch_add(1, Ordering::Relaxed)
    }

    /// Reserve the identity of a physical stream before TLS-side ownership
    /// admission runs. The same id is supplied to `new_with_instance_id`, so
    /// a certificate claim and the eventual IO task share one lifecycle
    /// identity.
    pub(crate) fn allocate_instance_id() -> u64 {
        Self::next_instance_id()
    }

    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    pub(crate) fn closed_signal(&self) -> (Arc<AtomicBool>, Arc<Notify>) {
        (Arc::clone(&self.exit_flag), Arc::clone(&self.exit_notify))
    }

    /// Current inbound-activity counter observed by this stream's IO task.
    pub(crate) fn inbound_activity_counter(&self) -> u64 {
        self.inbound_activity_counter.load(Ordering::SeqCst)
    }

    /// Wait up to `timeout` for any inbound wire progress on this stream after
    /// `before_counter`, returning `false` if the stream exits or stays silent.
    pub(crate) async fn wait_for_inbound_activity_since(
        &self,
        before_counter: u64,
        timeout: std::time::Duration,
    ) -> bool {
        if self.exit_flag.load(Ordering::Acquire) {
            return false;
        }
        if self.inbound_activity_counter.load(Ordering::SeqCst) != before_counter {
            return true;
        }

        struct WaiterGuard(Arc<AtomicUsize>);
        impl Drop for WaiterGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        // Dekker store-load ordering with the IO task's `inbound_activity_counter`
        // increment + `liveness_probe_waiters` check requires `SeqCst` on both sides.
        self.liveness_probe_waiters.fetch_add(1, Ordering::SeqCst);
        let _guard = WaiterGuard(Arc::clone(&self.liveness_probe_waiters));

        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let activity_notified = self.inbound_activity_notify.notified();
            tokio::pin!(activity_notified);
            activity_notified.as_mut().enable();

            let exit_notified = self.exit_notify.notified();
            tokio::pin!(exit_notified);
            exit_notified.as_mut().enable();

            if self.exit_flag.load(Ordering::Acquire) {
                return false;
            }
            if self.inbound_activity_counter.load(Ordering::SeqCst) != before_counter {
                return true;
            }

            tokio::select! {
                _ = activity_notified => {
                    if self.inbound_activity_counter.load(Ordering::SeqCst) != before_counter {
                        return true;
                    }
                }
                _ = exit_notified => {
                    if self.exit_flag.load(Ordering::Acquire) {
                        return false;
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return self.inbound_activity_counter.load(Ordering::SeqCst) != before_counter
                        && !self.exit_flag.load(Ordering::Acquire);
                }
            }
        }
    }

    pub(crate) fn failure_lifecycle_owner(&self) -> Arc<crate::registry::FailureLifecycleOwner> {
        self.failure_lifecycle.clone()
    }

    pub(crate) fn reply_slots(&self) -> Arc<crate::connection_pool::reply_slots::ReplySlots> {
        Arc::clone(&self.reply_slots)
    }

    /// Confirm that the IO owner advanced through an enqueued identifying
    /// frame, or fail if the physical stream exits first. Uses a dedicated
    /// `bytes_written_notify` gated by `bytes_written_waiters` (Dekker `SeqCst`
    /// pairing) so steady-state write turns never wake `exit_notify` waiters.
    pub(crate) async fn wait_until_bytes_written(&self, minimum: usize) -> Result<()> {
        if self.bytes_written.load(Ordering::Acquire) >= minimum {
            return Ok(());
        }
        if self.exit_flag.load(Ordering::Acquire) {
            return Err(GossipError::ConnectionClosed(self.addr));
        }

        struct WaiterGuard(Arc<AtomicUsize>);
        impl Drop for WaiterGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        self.bytes_written_waiters.fetch_add(1, Ordering::SeqCst);
        let _guard = WaiterGuard(Arc::clone(&self.bytes_written_waiters));

        loop {
            let written_notified = self.bytes_written_notify.notified();
            tokio::pin!(written_notified);
            written_notified.as_mut().enable();

            let exit_notified = self.exit_notify.notified();
            tokio::pin!(exit_notified);
            exit_notified.as_mut().enable();

            std::sync::atomic::fence(Ordering::SeqCst);
            if self.bytes_written.load(Ordering::Acquire) >= minimum {
                return Ok(());
            }
            if self.exit_flag.load(Ordering::Acquire) {
                return Err(GossipError::ConnectionClosed(self.addr));
            }

            tokio::select! {
                _ = written_notified => {}
                _ = exit_notified => {}
            }
        }
    }

    /// Arm the identify gate: `write_routed_actor_ask` on this handle will
    /// park in `Self::wait_until_identified` until [`Self::mark_identified`]
    /// is called. Only ever called by `finalize_new_outbound_connection`,
    /// immediately after construction and before this handle is shared with
    /// anything that could enqueue onto it -- so there is no window in
    /// which a caller could observe the default (not gated) state and race
    /// ahead of the arm.
    pub(crate) fn begin_identify_gate(&self) {
        self.identify_ready.store(false, Ordering::Release);
    }

    /// Signal that this connection's identifying frame has been enqueued.
    /// Wakes any `write_routed_actor_ask` parked in
    /// `Self::wait_until_identified` so it can now enqueue behind it.
    pub(crate) fn mark_identified(&self) {
        self.identify_ready.store(true, Ordering::Release);
        self.exit_notify.notify_waiters();
    }

    /// Park until this handle is either identified or dead. A freshly
    /// gated outbound connection's `write_routed_actor_ask` -- and so its
    /// `RouteBind` -- must never reach the write queue ahead of the
    /// identifying frame; this is the wait side of that guarantee, keyed on
    /// the exact same `exit_notify` every teardown path (`abort_tasks`,
    /// the IO task's own `ExitGuard`) already wakes on, so a connection
    /// that fails or tears down before ever being identified wakes any
    /// waiter with an error instead of hanging it forever. Returns
    /// immediately for every handle except one gated by
    /// [`Self::begin_identify_gate`] that has not yet been identified.
    async fn wait_until_identified(&self) -> Result<()> {
        loop {
            // Subscribe before checking: a `notify_waiters()` that lands
            // between the check and a bare `.await` would otherwise be
            // missed. `Notified` created here observes any notification
            // from this point on, even one delivered before it is polled.
            let notified = self.exit_notify.notified();
            if self.identify_ready.load(Ordering::Acquire) {
                return Ok(());
            }
            if self.exit_flag.load(Ordering::Acquire) {
                return Err(GossipError::ConnectionClosed(self.addr));
            }
            notified.await;
        }
    }

    fn allocate_stream_id(&self) -> Result<u32> {
        // R-5: per-handle stream ids take the ODD partition (1, 3, 5, ...) —
        // disjoint from the process-global direct-response allocator's EVEN
        // ids — so a direct streaming response and a handle-initiated stream on
        // the same connection can never collide on `stream_id` (a collision
        // keys two live streams to one id and tears the connection down as a
        // duplicate start).
        //
        // A CAS loop (not fetch_add) so exhaustion shuts the connection down at
        // the u32::MAX sentinel WITHOUT wrapping the counter back to 1 — a wrap
        // would hand out id 1 again on a still-live connection (stream-id
        // reuse). u32::MAX is the odd sentinel (never handed out); the last id
        // returned is u32::MAX - 2. Each odd id is handed out at most once.
        loop {
            let current = self.next_stream_id.load(Ordering::Acquire);
            if current == u32::MAX {
                self.signal_shutdown();
                return Err(GossipError::Shutdown);
            }
            // current is odd and in [1, u32::MAX - 2]; +2 stays odd and <= u32::MAX.
            let next = current + 2;
            if self
                .next_stream_id
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(current);
            }
        }
    }

    /// Create a new lock-free streaming handle with background writer task
    ///
    /// Returns the handle, the spawned IO task, and an optional reader task.
    pub fn new<S>(
        stream: S,
        addr: SocketAddr,
        channel_id: ChannelId,
        buffer_config: BufferConfig,
        schema_hash: Option<u64>,
        read_context: Option<ReadContext>,
    ) -> (Self, JoinHandle<()>, Option<JoinHandle<()>>)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::new_with_instance_id(
            stream,
            addr,
            channel_id,
            buffer_config,
            schema_hash,
            read_context,
            Self::next_instance_id(),
            false,
        )
    }

    pub(crate) fn new_with_instance_id<S>(
        stream: S,
        addr: SocketAddr,
        channel_id: ChannelId,
        buffer_config: BufferConfig,
        schema_hash: Option<u64>,
        read_context: Option<ReadContext>,
        instance_id: u64,
        identify_gated: bool,
    ) -> (Self, JoinHandle<()>, Option<JoinHandle<()>>)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let shutdown_signal = Arc::new(AtomicBool::new(false));
        let streaming_active = Arc::new(AtomicBool::new(false));
        let stream_gate = Arc::new(tokio::sync::Semaphore::new(1));
        let inflight_streaming_replies = Arc::new(AtomicUsize::new(0));
        let outbound_routes = Arc::new(crate::route_interning::OutboundRouteTable::new());
        let route_bind_gate = Arc::new(tokio::sync::Mutex::new(()));
        let flush_pending = Arc::new(AtomicBool::new(false));
        let exit_flag = Arc::new(AtomicBool::new(false));
        let exit_notify = Arc::new(Notify::new());
        let inbound_activity_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let inbound_activity_notify = Arc::new(Notify::new());
        let liveness_probe_waiters = Arc::new(AtomicUsize::new(0));
        let known_superseded = Arc::new(AtomicBool::new(false));
        let identify_ready = Arc::new(AtomicBool::new(!identify_gated));
        // Set by the IO task when it ends for an expected reason (the peer
        // closed between frames, or a local graceful shutdown completed), so
        // exit logging can tell it from a fault.
        let orderly_exit = Arc::new(AtomicBool::new(false));

        // Create shared counter for actual TCP bytes written
        let bytes_written = Arc::new(AtomicUsize::new(0));
        let bytes_written_notify = Arc::new(Notify::new());
        let bytes_written_waiters = Arc::new(AtomicUsize::new(0));

        // Keep immediate control replies in a separate bounded queue. Normal
        // traffic can saturate its own queue without rejecting a critical reply.
        let write_queue = WriteQueue::new(buffer_config.write_queue_capacity(), addr);
        let immediate_write_queue = WriteQueue::new(128, addr);
        let streaming_queue = StreamingQueue::new(buffer_config.write_queue_capacity(), addr);
        let aborted_streams = AbortedStreams::new();
        let next_stream_id = Arc::new(AtomicU32::new(1));
        let reply_slots = crate::connection_pool::reply_slots::ReplySlots::new(
            instance_id,
            addr,
            exit_notify.clone(),
        );
        let failure_lifecycle = crate::registry::FailureLifecycleOwner::new(instance_id);

        let max_message_size = read_context
            .as_ref()
            .map(|ctx| ctx.max_message_size)
            .unwrap_or(MASTER_BUFFER_SIZE);

        // REMOTE-P0-4: construct `ExitGuard` synchronously BEFORE `tokio::spawn`
        // and move it into the spawned future's closure capture so aborting the
        // task before its first poll (e.g. during simultaneous-dial tie-break)
        // still runs `ExitGuard::drop` to release Verified address claims and
        // close/reclaim queues and reply slots.
        let exit_guard = StreamIoExitGuard {
            flag: exit_flag.clone(),
            notify: exit_notify.clone(),
            write_queue: write_queue.clone(),
            immediate_write_queue: immediate_write_queue.clone(),
            streaming_queue: streaming_queue.clone(),
            aborted_streams: aborted_streams.clone(),
            reply_slots: reply_slots.clone(),
            response_correlation: read_context
                .as_ref()
                .and_then(|ctx| ctx.response_correlation.clone()),
            registry_weak: read_context.as_ref().map(|ctx| ctx.registry_weak.clone()),
            peer_addr: read_context.as_ref().map(|ctx| ctx.peer_addr),
            peer_id: read_context.as_ref().and_then(|ctx| ctx.peer_id.clone()),
            session_source: read_context.as_ref().map(|ctx| ctx.session_source),
            instance_id,
            known_superseded: known_superseded.clone(),
            orderly_exit: orderly_exit.clone(),
            failure_lifecycle: failure_lifecycle.clone(),
        };

        // Spawn background writer task with exclusive TCP access - NO MUTEX!
        let writer_handle = {
            let shutdown_signal = shutdown_signal.clone();
            let bytes_written_for_task = bytes_written.clone();
            let bytes_written_notify_for_task = bytes_written_notify.clone();
            let bytes_written_waiters_for_task = bytes_written_waiters.clone();
            let streaming_active_for_task = streaming_active.clone();
            let flush_pending_for_task = flush_pending.clone();
            let exit_notify_for_task = exit_notify.clone();
            let inbound_activity_counter_for_task = inbound_activity_counter.clone();
            let inbound_activity_notify_for_task = inbound_activity_notify.clone();
            let liveness_probe_waiters_for_task = liveness_probe_waiters.clone();
            let orderly_exit_for_task = orderly_exit.clone();
            let identify_ready_for_task = identify_ready.clone();
            let writer_addr = addr;
            let writer_channel_id = channel_id;
            let write_queue = write_queue.clone();
            let immediate_write_queue = immediate_write_queue.clone();
            let streaming_queue = streaming_queue.clone();
            let aborted_streams = aborted_streams.clone();
            let reply_slots = reply_slots.clone();
            let next_stream_id = next_stream_id.clone();
            let streaming_threshold = buffer_config.streaming_threshold();

            tokio::spawn(async move {
                let exit_guard = exit_guard;
                info!(
                    addr = %writer_addr,
                    channel_id = ?writer_channel_id,
                    "🚀 Background writer task started"
                );
                Self::io_task(
                    stream,
                    shutdown_signal,
                    bytes_written_for_task,
                    bytes_written_notify_for_task,
                    bytes_written_waiters_for_task,
                    flush_pending_for_task,
                    streaming_active_for_task,
                    write_queue,
                    immediate_write_queue,
                    streaming_queue,
                    aborted_streams,
                    reply_slots,
                    streaming_threshold,
                    next_stream_id,
                    read_context,
                    instance_id,
                    exit_guard.flag.clone(),
                    exit_notify_for_task,
                    inbound_activity_counter_for_task,
                    inbound_activity_notify_for_task,
                    liveness_probe_waiters_for_task,
                    identify_ready_for_task,
                    orderly_exit_for_task.clone(),
                )
                .await;
                drop(exit_guard);
                if orderly_exit_for_task.load(Ordering::Acquire) {
                    debug!(
                        addr = %writer_addr,
                        channel_id = ?writer_channel_id,
                        "background writer task exited after an orderly close"
                    );
                } else {
                    // CRITICAL: Log when writer exits - this helps diagnose silent writer deaths
                    warn!(
                        addr = %writer_addr,
                        channel_id = ?writer_channel_id,
                        "⚠️ Background writer task EXITED - no more writes possible on this connection!"
                    );
                }
            })
        };

        (
            Self {
                instance_id,
                failure_lifecycle,
                addr,
                channel_id,
                sequence_counter: Arc::new(AtomicUsize::new(0)),
                next_stream_id,
                bytes_written, // This now tracks actual TCP bytes written
                bytes_written_notify,
                bytes_written_waiters,
                shutdown_signal,
                flush_pending,
                exit_flag,
                exit_notify,
                inbound_activity_counter,
                inbound_activity_notify,
                liveness_probe_waiters,
                known_superseded,
                orderly_exit,
                streaming_active,
                stream_gate,
                outbound_routes,
                route_bind_gate,
                write_queue,
                immediate_write_queue,
                streaming_queue,
                aborted_streams,
                inflight_streaming_replies,
                reply_slots,
                buffer_config,
                max_message_size,
                schema_hash,
                identify_ready,
                #[cfg(test)]
                wait_for_exit_race_hook: Arc::new(std::sync::Mutex::new(None)),
            },
            writer_handle,
            None,
        )
    }

    /// Single IO task - owns the TLS stream for both read and write.
    /// OPTIMIZED FOR MAXIMUM THROUGHPUT - NO MUTEX NEEDED!
    #[allow(clippy::too_many_arguments)]
    async fn io_task<S>(
        stream: S,
        shutdown_signal: Arc<AtomicBool>,
        bytes_written_counter: Arc<AtomicUsize>, // Track ALL bytes written to TCP
        bytes_written_notify: Arc<Notify>,
        bytes_written_waiters: Arc<AtomicUsize>,
        flush_pending: Arc<AtomicBool>,
        streaming_active: Arc<AtomicBool>,
        write_queue: Arc<WriteQueue>,
        immediate_write_queue: Arc<WriteQueue>,
        streaming_queue: Arc<StreamingQueue>,
        aborted_streams: Arc<AbortedStreams>,
        reply_slots: Arc<crate::connection_pool::reply_slots::ReplySlots>,
        streaming_threshold: usize,
        next_stream_id: Arc<AtomicU32>,
        read_context: Option<ReadContext>,
        instance_id: u64,
        exit_flag: Arc<AtomicBool>,
        exit_notify: Arc<Notify>,
        inbound_activity_counter: Arc<std::sync::atomic::AtomicU64>,
        inbound_activity_notify: Arc<Notify>,
        liveness_probe_waiters: Arc<AtomicUsize>,
        identify_ready: Arc<AtomicBool>,
        orderly_exit: Arc<AtomicBool>,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        // CRITICAL_PATH: owner-batched send queue + vectored TLS writes.

        fn read_batch_limit_for(result: &crate::handle::MessageReadResult) -> usize {
            match result {
                crate::handle::MessageReadResult::Actor { msg_type, .. }
                    if *msg_type == crate::MessageType::ActorAsk as u8 =>
                {
                    ASK_READ_BATCH_LIMIT
                }
                crate::handle::MessageReadResult::DirectAsk { .. }
                | crate::handle::MessageReadResult::DirectResponse { .. }
                | crate::handle::MessageReadResult::Response { .. } => ASK_READ_BATCH_LIMIT,
                _ => READ_BATCH_LIMIT,
            }
        }

        /// Inline-budget / streaming-queue admission for an already-read ask.
        ///
        /// Streaming-queue full always NACKs: that work cannot be written until
        /// a different queue drains. Inline-budget exhaustion defers the ask so
        /// a parked write can free budget — a healthy finite burst must complete
        /// rather than be NACKed in the same turn that parked its responses.
        /// Overflow of the deferred-ask deque still NACKs when the NACK queue
        /// has room; otherwise the ask is retained.
        enum AskBudgetAction {
            Dispatch,
            Nack,
            Defer,
        }

        fn ask_budget_action(
            is_ask: bool,
            streaming_full: bool,
            budget_exhausted: bool,
            deferred_bytes_exceeded: bool,
        ) -> AskBudgetAction {
            if !is_ask {
                return AskBudgetAction::Dispatch;
            }
            if streaming_full {
                return AskBudgetAction::Nack;
            }
            if !budget_exhausted {
                return AskBudgetAction::Dispatch;
            }
            if deferred_bytes_exceeded {
                return AskBudgetAction::Nack;
            }
            // A healthy finite burst must complete rather than be NACKed on a
            // momentary TCP-window stall. Overflow of `deferred_asks` (count
            // or byte budget) still NACKs; streaming-queue full still NACKs.
            AskBudgetAction::Defer
        }

        /// Park an already-read ask until budget or NACK-queue room exists.
        /// A bounded deque keeps the last unread socket frames from sitting
        /// in the duplex forever when `PENDING_ASK_NACK_CAP` is full.
        fn take_deferred_if_budget_allows(
            slot: &mut std::collections::VecDeque<crate::handle::MessageReadResult>,
            pending_ordinary_write: &Option<PendingOrdinaryWrite>,
            response_batch: &ResponseBatch,
        ) -> Option<crate::handle::MessageReadResult> {
            if inline_response_budget_exhausted(pending_ordinary_write, response_batch) {
                return None;
            }
            slot.pop_front()
        }

        let perf = if IoPerfCounters::enabled() {
            Some(IoPerfCounters::global())
        } else {
            None
        };
        let mut perf_last = Instant::now();
        let perf_interval = perf
            .map(|_| IoPerfCounters::interval())
            .unwrap_or_else(|| Duration::from_secs(1));
        if perf.is_some() {
            if let Some(ctx) = read_context.as_ref() {
                info!(peer = %ctx.peer_addr, "IO PERF enabled");
            } else {
                info!("IO PERF enabled (no read context)");
            }
        }

        let mut stream = stream;

        // Larger batches for higher throughput (reduced syscalls)
        const OWNER_BATCH_SIZE: usize = 64;
        const READ_BATCH_LIMIT: usize = 2048;
        const ASK_READ_BATCH_LIMIT: usize = 8192;
        // Large stream slices yield to the normal queue and socket read side.
        const STREAM_ACTIVE_WRITE_BATCH: usize = 16;
        // Drain a bounded priority burst before regular traffic. Admission is
        // reserved by `immediate_write_queue`; this budget preserves regular
        // traffic progress if control replies arrive continuously.
        const IMMEDIATE_WRITE_BATCH: usize = 8;

        let mut bytes_since_flush = 0;

        // Pre-allocate reusable buffers to avoid allocations in the hot loop
        let mut write_chunks: Vec<bytes::Bytes> = Vec::with_capacity(OWNER_BATCH_SIZE * 2);
        let mut owner_batch: Vec<WriteCommand> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut direct_ask_headers: Vec<[u8; 16]> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut direct_ask_payloads: Vec<bytes::Bytes> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut inline32_headers: Vec<[u8; 32]> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut inline32_payloads: Vec<bytes::Bytes> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut inline32_bytes = 0usize;
        let mut response_batch = ResponseBatch::new(READ_BATCH_LIMIT);
        let mut pending_cmd: Option<WriteCommand> = None;
        let mut pending_immediate_cmd: Option<WriteCommand> = None;
        let mut pending_stream_cmd: Option<PendingStreamingCommand> = None;
        let mut pending_ordinary_write: Option<PendingOrdinaryWrite> = None;
        let mut deferred_asks: std::collections::VecDeque<crate::handle::MessageReadResult> =
            std::collections::VecDeque::new();
        let mut stalled_incoming: Option<crate::handle::MessageReadResult> = None;
        let mut leftover_commands: Vec<WriteCommand> = Vec::new();
        // A local response that just completed a frame yields here instead of
        // being forced ahead of shared streaming work. Keeping the pending
        // command out of `LocalStreamingQueue` preserves its in-flight byte
        // accounting while allowing the source scheduler to alternate.
        // Bounded by RESUMABLE_STREAM_COMMAND_CAP: every queued item belongs
        // to either the fixed reply-slot set or the bounded local response
        // command set. Shared producer commands never enter this queue.
        let mut yielded_stream_cmd: std::collections::VecDeque<PendingStreamingCommand> =
            std::collections::VecDeque::with_capacity(RESUMABLE_STREAM_COMMAND_CAP);
        // Rotate resumed commands, newly activated leases, local responses,
        // and producer-owned shared streams. The selected command remains
        // pending until its current frame completes, so rotation never splices
        // a competing source into a partial frame.
        let mut streaming_rotation = StreamingRotation::new();
        let mut outbound_stream_tracker = OutboundStreamTracker::new();
        let max_message_size = read_context
            .as_ref()
            .map(|ctx| ctx.max_message_size)
            .unwrap_or(STREAM_CHUNK_SIZE);
        let mut local_streaming_queue =
            LocalStreamingQueue::with_response_reserve(max_message_size);
        let mut read_state = read_context.as_ref().map(|_| ReadState::new());
        let mut streaming_state = match read_context
            .as_ref()
            .and_then(|ctx| ctx.streaming_state_handoff.as_ref())
        {
            // R-6: inherit the accept path's first-frame StreamingState so a
            // multi-chunk StreamStart that began as the connection's first
            // frame is continued here, not rejected as "unknown stream_id"
            // against a fresh state. Race the handoff against a shutdown check
            // so a cancelled/errored accept path (or connection shutdown during
            // the wait) cannot hang the IO task forever; the accept path
            // notifies on success AND on its error path, and this loop is the
            // defensive backstop. On shutdown/no-handoff fall back to a fresh
            // state and let the main loop's shutdown check / read error exit.
            Some(handoff) => {
                loop {
                    tokio::select! {
                        _ = handoff.ready.notified() => break,
                        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
                            if shutdown_signal.load(Ordering::Acquire) {
                                break;
                            }
                        }
                    }
                }
                Some(
                    handoff
                        .cell
                        .lock()
                        .ok()
                        .and_then(|mut g| g.take())
                        .unwrap_or_else(crate::protocol::StreamingState::new),
                )
            }
            None => read_context
                .as_ref()
                .map(|_| crate::protocol::StreamingState::new()),
        };
        let mut last_cleanup = std::time::Instant::now();
        // Set on the first streaming slice write that makes zero progress,
        // cleared on any write that does. See `STREAM_WRITE_SLICE_TIMEOUT`.
        // `Flush` attempts never touch this clock -- see
        // `stream_flush_wedged_since` and `STREAM_FLUSH_STUCK_TEARDOWN`.
        let mut stream_write_wedged_since: Option<Instant> = None;
        // Same as `stream_write_wedged_since`, but for `StreamingCommand::Flush`
        // attempts only, against `STREAM_FLUSH_STUCK_TEARDOWN` instead of
        // `STREAM_WRITE_STUCK_TEARDOWN`. See `record_slice_attempt`.
        let mut stream_flush_wedged_since: Option<Instant> = None;
        // Survives across turns: a 250ms bounded write that made no progress
        // is a stalled peer, not a single nowait miss. Reset when any ordinary
        // write actually moves bytes.
        let mut ordinary_write_stalled = false;

        while !shutdown_signal.load(Ordering::Acquire) {
            // A fresh outbound owner must not read peer traffic or write any
            // shared queue before its own identifying FullSync is queued.
            // The finalizer wakes this exact task after placing that frame in
            // the immediate lane; every normal producer may queue meanwhile,
            // but none can reach the wire or trigger a response first.
            if !identify_ready.load(Ordering::Acquire) {
                let notified = exit_notify.notified();
                if !identify_ready.load(Ordering::Acquire)
                    && !shutdown_signal.load(Ordering::Acquire)
                {
                    notified.await;
                }
                continue;
            }

            let mut total_bytes_written = 0;
            let mut did_work = false;
            let mut ordinary_write_blocked = false;
            let mut wrote_ask_payload = false;
            let mut wrote_actor_responses = false;
            let mut wrote_fast_responses = false;
            // A partial streaming *or ordinary* frame owns the wire. Response
            // batches accumulated while it is in flight must survive into the
            // turn that completes that frame; clearing them here would silently
            // drop responses that were intentionally deferred.
            if pending_stream_cmd.is_none() && pending_ordinary_write.is_none() {
                if let Err(e) =
                    park_ask_response_batch(&mut pending_ordinary_write, &mut response_batch)
                {
                    warn!(
                        peer = ?read_context.as_ref().map(|c| c.peer_addr),
                        error = %e,
                        "Failed to park response batch"
                    );
                    return;
                }
            }
            if pending_stream_cmd.is_none() && pending_ordinary_write.is_none() {
                response_batch.clear();
            }

            // Complete one bounded piece of the current frame before handling
            // normal writes and inbound reads. A partial frame stays ahead of
            // every other streaming command, preserving wire framing.
            if let Some(pending) = pending_stream_cmd.as_ref()
                && pending.offset == 0
            {
                let pending_id = pending_command_stream_id(Some(pending));
                match outbound_stream_tracker.should_skip_queued_command_with_queue(
                    &aborted_streams,
                    &pending.command,
                    Some(&streaming_queue),
                    pending_id,
                ) {
                    Ok(true) => {
                        let skipped = pending_stream_cmd.take().expect("checked above");
                        if skipped.from_shared_queue {
                            streaming_queue.notify_space();
                        }
                        outbound_stream_tracker.prune_retired(Some(&streaming_queue), None);
                    }
                    Ok(false) => {}
                    Err(SuppressionTableOverflow) => {
                        warn!(
                            peer = ?read_context.as_ref().map(|c| c.peer_addr),
                            "outbound stream suppression table overflow; retiring connection"
                        );
                        return;
                    }
                }
            }
            let next_stream = if pending_ordinary_write.is_some() {
                None
            } else if let Some(pending) = pending_stream_cmd.take() {
                Some(pending)
            } else if let Some((stream_id, reason)) = match outbound_stream_tracker
                .take_ready_wire_abort_with_queue(&aborted_streams, Some(&streaming_queue), None)
            {
                Ok(ready) => ready,
                Err(SuppressionTableOverflow) => {
                    warn!(
                        peer = ?read_context.as_ref().map(|c| c.peer_addr),
                        "outbound stream suppression table overflow; retiring connection"
                    );
                    return;
                }
            } {
                Some(PendingStreamingCommand::local(StreamingCommand::Abort {
                    stream_id,
                    reason,
                }))
            } else {
                // Readiness is advisory because producers can race a pop. If
                // that happens, advance the cursor and retry the other lanes;
                // no wakeup or command is lost.
                loop {
                    let has_ready_abort = match outbound_stream_tracker
                        .has_ready_wire_abort_with_queue(
                            &aborted_streams,
                            Some(&streaming_queue),
                            None,
                        ) {
                        Ok(ready) => ready,
                        Err(SuppressionTableOverflow) => {
                            warn!(
                                peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                "outbound stream suppression table overflow; retiring connection"
                            );
                            return;
                        }
                    };
                    let lane = streaming_rotation.choose(
                        !yielded_stream_cmd.is_empty(),
                        !reply_slots.ready.is_empty(),
                        local_streaming_queue.has_pending(),
                        streaming_queue.has_pending() || has_ready_abort,
                    );
                    let Some(lane) = lane else { break None };
                    let pending = match lane {
                        StreamingLane::Resumed => yielded_stream_cmd.pop_front(),
                        StreamingLane::Lease => reply_slots.pop_ready().map(|record| {
                            #[cfg(test)]
                            reply_slots.lease_test_gate().observe_selection();
                            PendingStreamingCommand::local(StreamingCommand::LeasedResponse(
                                Box::new(LeasedResponse {
                                    record,
                                    stage: LeasedResponseStage::Reserved,
                                }),
                            ))
                        }),
                        StreamingLane::Local => local_streaming_queue
                            .pop_front()
                            .map(PendingStreamingCommand::local_response),
                        StreamingLane::Shared => loop {
                            match outbound_stream_tracker.take_ready_wire_abort_with_queue(
                                &aborted_streams,
                                Some(&streaming_queue),
                                None,
                            ) {
                                Ok(Some((stream_id, reason))) => {
                                    break Some(PendingStreamingCommand::local(
                                        StreamingCommand::Abort { stream_id, reason },
                                    ));
                                }
                                Ok(None) => {}
                                Err(SuppressionTableOverflow) => {
                                    warn!(
                                        peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                        "outbound stream suppression table overflow; retiring connection"
                                    );
                                    return;
                                }
                            }
                            let Some(cmd) = streaming_queue.pop() else {
                                outbound_stream_tracker.prune_retired(Some(&streaming_queue), None);
                                break None;
                            };
                            match outbound_stream_tracker.should_skip_queued_command_with_queue(
                                &aborted_streams,
                                &cmd,
                                Some(&streaming_queue),
                                None,
                            ) {
                                Ok(true) => {
                                    streaming_queue.notify_space();
                                    continue;
                                }
                                Ok(false) => break Some(PendingStreamingCommand::shared(cmd)),
                                Err(SuppressionTableOverflow) => {
                                    warn!(
                                        peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                        "outbound stream suppression table overflow; retiring connection"
                                    );
                                    return;
                                }
                            }
                        },
                    };
                    if pending.is_some() {
                        break pending;
                    }
                }
            };
            if let Some(mut pending) = next_stream {
                did_work = true;
                let command_is_flush = matches!(&pending.command, StreamingCommand::Flush)
                    || matches!(
                        &pending.command,
                        StreamingCommand::LeasedResponse(response)
                            if matches!(response.stage, LeasedResponseStage::Flushing)
                    );
                // Bounded, not a plain `.await` -- see the invariant on
                // `STREAM_WRITE_SLICE_TIMEOUT`. A timeout is not an error: it
                // means this specific attempt made zero progress, which is
                // exactly what a `Pending` `poll_write` already means, so
                // `pending` (offset untouched) falls through to the same
                // "not complete" handling as an ordinary short write and is
                // retried next turn. `Flush` does not carry that same
                // `Pending`-means-zero-progress guarantee, so its attempts are
                // tracked on their own wedge clock and budget -- see
                // `record_slice_attempt` and `STREAM_FLUSH_STUCK_TEARDOWN`.
                let (written, complete) = match tokio::time::timeout(
                    STREAM_WRITE_SLICE_TIMEOUT,
                    write_streaming_command_slice_with_context(
                        &mut stream,
                        &mut pending,
                        streaming_threshold,
                        max_message_size,
                        &next_stream_id,
                    ),
                )
                .await
                {
                    Ok(Ok(result)) => {
                        record_slice_attempt(
                            command_is_flush,
                            true,
                            Instant::now(),
                            &mut stream_write_wedged_since,
                            &mut stream_flush_wedged_since,
                        );
                        result
                    }
                    Ok(Err(error)) => {
                        error!(%error, "streaming write error");
                        return;
                    }
                    Err(_elapsed) => {
                        if let SliceAttemptOutcome::TearDown { stuck_for } = record_slice_attempt(
                            command_is_flush,
                            false,
                            Instant::now(),
                            &mut stream_write_wedged_since,
                            &mut stream_flush_wedged_since,
                        ) {
                            error!(
                                ?stuck_for,
                                command_is_flush,
                                "streaming slice write made no progress for too long; \
                                 tearing down connection"
                            );
                            return;
                        }
                        (0, false)
                    }
                };
                bytes_written_counter.fetch_add(written, Ordering::Relaxed);
                total_bytes_written += written;
                outbound_stream_tracker.note_wire_chunk_progress(
                    &pending.command,
                    written,
                    complete,
                );
                if command_is_flush && complete {
                    flush_pending.store(false, Ordering::Release);
                    bytes_since_flush = 0;
                }
                if pending.from_local_response_queue {
                    if complete {
                        if matches!(&pending.command, StreamingCommand::Flush) {
                            local_streaming_queue.flush_finished();
                        } else {
                            local_streaming_queue.response_finished();
                        }
                    } else if pending.yield_after_frame {
                        local_streaming_queue.response_yielded();
                    }
                }
                finish_streaming_command_slice_owned(
                    pending,
                    complete,
                    &streaming_queue,
                    &mut yielded_stream_cmd,
                    &mut pending_stream_cmd,
                );
            }
            local_streaming_queue
                .set_wire_blocked(pending_stream_cmd.is_some() || pending_ordinary_write.is_some());

            // A partial streaming frame owns the wire until complete. Reads may
            // still run below, but no normal/response write can interleave and
            // corrupt the frame boundary. A partial ordinary inline write has
            // the same exclusive-wire requirement.
            if pending_stream_cmd.is_none() {
                // Queued backpressure NACKs (see `LocalStreamingQueue::queue_ask_nack`)
                // are only ever safe to write here, now that the wire is
                // proven free of a partial frame.
                if pending_ordinary_write.is_none() {
                    let nack_bytes_before = bytes_since_flush;
                    match drain_pending_ask_nacks(
                        &mut stream,
                        &bytes_written_counter,
                        &mut bytes_since_flush,
                        &mut local_streaming_queue,
                        &mut pending_ordinary_write,
                    )
                    .await
                    {
                        Ok(_) => {
                            if bytes_since_flush > nack_bytes_before {
                                did_work = true;
                            }
                        }
                        Err(e) => {
                            warn!(
                                peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                error = %e,
                                "Failed to drain queued ask backpressure NACKs"
                            );
                            return;
                        }
                    }
                }
                // ACTOR_REM_2 R8: service the normal write queue when no partial
                // stream frame is outstanding. The batch remains bounded during
                // active streaming so control traffic is not starved.
                {
                    let mut pause_ordinary_writes = false;
                    let mut yield_ordinary_data_for_priority = false;
                    if let Some(pending) = pending_ordinary_write.as_mut() {
                        let progress = poll_pending_ordinary_nowait(&mut stream, pending).await;
                        match progress {
                            OrdinaryWriteProgress::Complete(n) => {
                                did_work = true;
                                ordinary_write_stalled = false;
                                bytes_written_counter.fetch_add(n, Ordering::Release);
                                total_bytes_written += n;
                                pending_ordinary_write = None;
                                record_slice_attempt(
                                    false,
                                    true,
                                    Instant::now(),
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                );
                                let nack_bytes_before = bytes_since_flush;
                                match drain_pending_ask_nacks(
                                    &mut stream,
                                    &bytes_written_counter,
                                    &mut bytes_since_flush,
                                    &mut local_streaming_queue,
                                    &mut pending_ordinary_write,
                                )
                                .await
                                {
                                    Ok(_) => {
                                        if bytes_since_flush > nack_bytes_before {
                                            did_work = true;
                                        }
                                    }
                                    Err(e) => {
                                        warn!(
                                            peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                            error = %e,
                                            "Failed to drain queued ask backpressure NACKs"
                                        );
                                        return;
                                    }
                                }
                                // SWIM-P0-1: after finishing a parked partial
                                // ordinary frame, let pending `response_batch`
                                // and `ReplyLease` / local streaming responses
                                // preempt remaining `leftover_commands` at this
                                // frame boundary (while still letting
                                // `immediate_write_queue` run first below).
                                if pending_ordinary_write.is_none()
                                    && (!response_batch.is_empty()
                                        || !reply_slots.ready.is_empty()
                                        || !yielded_stream_cmd.is_empty()
                                        || local_streaming_queue.has_pending())
                                {
                                    yield_ordinary_data_for_priority = true;
                                } else if pending_ordinary_write.is_some() {
                                    pause_ordinary_writes = true;
                                }
                            }
                            OrdinaryWriteProgress::Partial(n) if n > 0 => {
                                did_work = true;
                                ordinary_write_stalled = false;
                                bytes_written_counter.fetch_add(n, Ordering::Release);
                                total_bytes_written += n;
                                pause_ordinary_writes = true;
                                record_slice_attempt(
                                    false,
                                    true,
                                    Instant::now(),
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                );
                            }
                            OrdinaryWriteProgress::Partial(0) => {
                                ordinary_write_blocked = true;
                                pause_ordinary_writes = true;
                                if let SliceAttemptOutcome::TearDown { stuck_for } =
                                    record_slice_attempt(
                                        false,
                                        false,
                                        Instant::now(),
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                {
                                    error!(
                                        ?stuck_for,
                                        "ordinary write made no progress for too long; \
                                         tearing down connection"
                                    );
                                    return;
                                }
                            }
                            OrdinaryWriteProgress::Failed => return,
                            OrdinaryWriteProgress::Partial(_) => unreachable!(),
                        }
                    }
                    let normal_batch_limit = if streaming_active.load(Ordering::Acquire) {
                        STREAM_ACTIVE_WRITE_BATCH
                    } else {
                        OWNER_BATCH_SIZE
                    };
                    // Reuse pre-allocated buffers instead of creating new ones
                    write_chunks.clear();
                    owner_batch.clear();
                    inline32_headers.clear();
                    inline32_payloads.clear();

                    if pause_ordinary_writes {
                        // A partially written ordinary frame owns the wire. Return
                        // to the read side before starting another write.
                    } else {
                        // SWIM-P0-1: always drain `immediate_write_queue` FIRST
                        // at every frame boundary -- even when `leftover_commands`
                        // holds ordinary data frames from an earlier partial
                        // write -- so SWIM control frames and immediate replies
                        // / NACKs preempt multi-frame ordinary data batches.
                        if let Some(cmd) = pending_immediate_cmd.take() {
                            owner_batch.push(cmd);
                        }

                        while owner_batch.len() < IMMEDIATE_WRITE_BATCH {
                            match immediate_write_queue.pop() {
                                Some(command) => owner_batch.push(command),
                                None => break,
                            }
                        }

                        if !yield_ordinary_data_for_priority {
                            if !leftover_commands.is_empty() {
                                owner_batch.append(&mut leftover_commands);
                            } else {
                                if let Some(cmd) = pending_cmd.take() {
                                    owner_batch.push(cmd);
                                }

                                let regular_batch_end = owner_batch.len() + normal_batch_limit;
                                while owner_batch.len() < regular_batch_end {
                                    match write_queue.pop() {
                                        Some(command) => owner_batch.push(command),
                                        None => break,
                                    }
                                }
                            }
                        }
                    }

                    if !pause_ordinary_writes && !owner_batch.is_empty() {
                        did_work = true;
                        let mut commands = std::mem::take(&mut owner_batch);
                        let mut command_iter = commands.drain(..);
                        let mut write_chunks_bytes = 0usize;
                        while let Some(command) = command_iter.next() {
                            let is_ask_payload = matches!(&command, WriteCommand::AskPayload(_));
                            let is_immediate_payload =
                                matches!(&command, WriteCommand::ImmediatePayload(_));
                            if is_immediate_payload {
                                immediate_write_queue.notify_space();
                            } else {
                                write_queue.notify_space();
                            }
                            let payload = match command {
                                WriteCommand::Payload(payload)
                                | WriteCommand::ImmediatePayload(payload) => payload,
                                WriteCommand::AskPayload(payload) => {
                                    wrote_ask_payload = true;
                                    payload
                                }
                            };
                            let ask_write_start = if is_ask_payload && perf.is_some() {
                                Some(Instant::now())
                            } else {
                                None
                            };
                            if !matches!(
                                &payload,
                                WritePayload::DirectAskInline { .. }
                                    | WritePayload::HeaderInline32 { .. }
                            ) && (!direct_ask_headers.is_empty() || !inline32_headers.is_empty())
                            {
                                let mut flush = Vec::new();
                                append_fixed_header_payloads(
                                    &mut flush,
                                    &mut inline32_headers,
                                    &mut inline32_payloads,
                                );
                                append_fixed_header_payloads(
                                    &mut flush,
                                    &mut direct_ask_headers,
                                    &mut direct_ask_payloads,
                                );
                                let mut offset = 0usize;
                                match write_chunks_once(
                                    &mut stream,
                                    &flush,
                                    &mut offset,
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                )
                                .await
                                {
                                    OrdinaryWriteProgress::Complete(n) => {
                                        bytes_written_counter.fetch_add(n, Ordering::Release);
                                        total_bytes_written += n;
                                    }
                                    OrdinaryWriteProgress::Partial(n) => {
                                        bytes_written_counter.fetch_add(n, Ordering::Release);
                                        total_bytes_written += n;
                                        pending_ordinary_write =
                                            Some(PendingOrdinaryWrite::Chunks {
                                                chunks: flush,
                                                offset,
                                            });
                                        leftover_commands.push(requeue_write_command(
                                            is_immediate_payload,
                                            is_ask_payload,
                                            payload,
                                        ));
                                        leftover_commands.extend(command_iter);
                                        break;
                                    }
                                    OrdinaryWriteProgress::Failed => return,
                                }
                            }
                            match payload {
                                WritePayload::Single(data) | WritePayload::TrustedFrame(data) => {
                                    if write_chunks.is_empty() {
                                        write_chunks_bytes = 0;
                                    }
                                    write_chunks_bytes =
                                        write_chunks_bytes.saturating_add(data.len());
                                    write_chunks.push(data);
                                    // Bound coalesced `PendingOrdinaryWrite::Chunks`
                                    // to `STREAM_WRITE_SLICE_BYTES` (64 KiB) so
                                    // large ordinary batches yield at frame
                                    // boundaries for immediate control frames
                                    // and `ReplyLease`s (`SWIM-P0-1`).
                                    if is_immediate_payload
                                        || write_chunks_bytes >= STREAM_WRITE_SLICE_BYTES
                                    {
                                        let flush = std::mem::take(&mut write_chunks);
                                        write_chunks_bytes = 0;
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Release);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Release);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                }
                                WritePayload::HeaderPayload { header, payload } => {
                                    if write_chunks.is_empty() {
                                        write_chunks_bytes = 0;
                                    }
                                    write_chunks_bytes = write_chunks_bytes
                                        .saturating_add(header.len())
                                        .saturating_add(payload.len());
                                    write_chunks.push(header);
                                    write_chunks.push(payload);
                                    if is_immediate_payload
                                        || write_chunks_bytes >= STREAM_WRITE_SLICE_BYTES
                                    {
                                        let flush = std::mem::take(&mut write_chunks);
                                        write_chunks_bytes = 0;
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Release);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Release);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                }
                                WritePayload::HeaderInline {
                                    header,
                                    header_len,
                                    payload,
                                } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderInline {
                                                        header,
                                                        header_len,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }

                                    let header_len = header_len as usize;
                                    let mut header_off = 0usize;
                                    let mut payload_off = 0usize;
                                    match write_header_payload_once(
                                        &mut stream,
                                        &header[..header_len],
                                        &mut header_off,
                                        payload.as_ref(),
                                        &mut payload_off,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::HeaderInline {
                                                    header,
                                                    header_len,
                                                    payload,
                                                    header_off,
                                                    payload_off,
                                                });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::HeaderInlineAligned {
                                    header,
                                    header_len,
                                    payload,
                                } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderInlineAligned {
                                                        header,
                                                        header_len,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }

                                    let header_len = header_len as usize;
                                    let mut header_off = 0usize;
                                    let mut payload_off = 0usize;
                                    match write_header_payload_once(
                                        &mut stream,
                                        &header[..header_len],
                                        &mut header_off,
                                        payload.as_ref(),
                                        &mut payload_off,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::HeaderInlineAligned {
                                                    header,
                                                    header_len,
                                                    payload,
                                                    header_off,
                                                    payload_off,
                                                });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::HeaderInline32 { header, payload } => {
                                    append_fixed_header_payloads(
                                        &mut write_chunks,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !write_chunks.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &write_chunks,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                write_chunks.clear();
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: std::mem::take(&mut write_chunks),
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderInline32 {
                                                        header,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    if inline32_headers.is_empty() {
                                        inline32_bytes = 0;
                                    }
                                    inline32_bytes = inline32_bytes
                                        .saturating_add(header.len())
                                        .saturating_add(payload.len());
                                    inline32_headers.push(header);
                                    inline32_payloads.push(payload);
                                    if inline32_headers.len() == OWNER_BATCH_SIZE
                                        || inline32_bytes >= STREAM_WRITE_SLICE_BYTES
                                    {
                                        inline32_bytes = 0;
                                        let mut flush = Vec::new();
                                        append_fixed_header_payloads(
                                            &mut flush,
                                            &mut inline32_headers,
                                            &mut inline32_payloads,
                                        );
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                }
                                WritePayload::HeaderPooled {
                                    header,
                                    prefix,
                                    payload,
                                } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderPooled {
                                                        header,
                                                        prefix,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    let chunks = chunks_for_header_pooled(header, prefix, payload);
                                    let mut offset = 0usize;
                                    match write_chunks_once(
                                        &mut stream,
                                        &chunks,
                                        &mut offset,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::Chunks {
                                                    chunks,
                                                    offset,
                                                });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::HeaderInlinePooled {
                                    header,
                                    header_len,
                                    prefix,
                                    prefix_len,
                                    payload,
                                } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderInlinePooled {
                                                        header,
                                                        header_len,
                                                        prefix,
                                                        prefix_len,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    let header_len = header_len as usize;
                                    let prefix_len = prefix_len as usize;
                                    let chunks = chunks_for_header_inline_pooled(
                                        header, header_len, prefix, prefix_len, payload,
                                    );
                                    let mut offset = 0usize;
                                    match write_chunks_once(
                                        &mut stream,
                                        &chunks,
                                        &mut offset,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::Chunks {
                                                    chunks,
                                                    offset,
                                                });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::Buf { buf, expected_len } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::Buf { buf, expected_len },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    let mut buf = buf;
                                    match write_generic_buf_once(
                                        &mut stream,
                                        &mut buf,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::Buf { buf });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::DirectAskInline { header, payload } => {
                                    if !write_chunks.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &write_chunks,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                write_chunks.clear();
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: std::mem::take(&mut write_chunks),
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::DirectAskInline {
                                                        header,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    if !inline32_headers.is_empty() {
                                        let mut flush = Vec::new();
                                        append_fixed_header_payloads(
                                            &mut flush,
                                            &mut inline32_headers,
                                            &mut inline32_payloads,
                                        );
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::DirectAskInline {
                                                        header,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    direct_ask_headers.push(header);
                                    direct_ask_payloads.push(payload);
                                    if direct_ask_headers.len() == OWNER_BATCH_SIZE {
                                        let mut flush = Vec::new();
                                        append_fixed_header_payloads(
                                            &mut flush,
                                            &mut direct_ask_headers,
                                            &mut direct_ask_payloads,
                                        );
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                }
                            }
                            if let (Some(perf), Some(start)) = (perf, ask_write_start) {
                                perf.ask_write_calls.fetch_add(1, Ordering::Relaxed);
                                perf.ask_write_ns.fetch_add(
                                    start.elapsed().as_nanos() as u64,
                                    Ordering::Relaxed,
                                );
                            }
                            if is_immediate_payload && total_bytes_written > 0 {
                                std::sync::atomic::fence(Ordering::SeqCst);
                                if bytes_written_waiters.load(Ordering::Acquire) > 0 {
                                    bytes_written_notify.notify_waiters();
                                }
                                match bounded_stream_flush(
                                    &mut stream,
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                )
                                .await
                                {
                                    AutoFlushOutcome::Completed => {
                                        total_bytes_written = 0;
                                        flush_pending.store(false, Ordering::Release);
                                    }
                                    // Leave total_bytes_written untouched: it still
                                    // folds into bytes_since_flush below, so a later
                                    // flush attempt retries these same bytes instead
                                    // of forgetting them.
                                    AutoFlushOutcome::StillPending => {}
                                    AutoFlushOutcome::TearDown => return,
                                }
                            } else if !is_immediate_payload
                                && write_chunks.is_empty()
                                && inline32_headers.is_empty()
                                && direct_ask_headers.is_empty()
                                && immediate_write_queue.has_pending()
                            {
                                // SWIM-P0-1: preempt the remainder of this
                                // ordinary batch at a clean frame boundary as
                                // soon as a control frame arrives.
                                leftover_commands.extend(command_iter);
                                break;
                            }
                        }
                    }

                    if !inline32_headers.is_empty()
                        || !direct_ask_headers.is_empty()
                        || !write_chunks.is_empty()
                    {
                        let flush = take_ordinary_kind_switch_chunks(
                            &mut write_chunks,
                            &mut inline32_headers,
                            &mut inline32_payloads,
                            &mut direct_ask_headers,
                            &mut direct_ask_payloads,
                        );
                        let mut offset = 0usize;
                        match write_chunks_once(
                            &mut stream,
                            &flush,
                            &mut offset,
                            &mut stream_write_wedged_since,
                            &mut stream_flush_wedged_since,
                        )
                        .await
                        {
                            OrdinaryWriteProgress::Complete(n) => {
                                bytes_written_counter.fetch_add(n, Ordering::Release);
                                total_bytes_written += n;
                            }
                            OrdinaryWriteProgress::Partial(n) => {
                                bytes_written_counter.fetch_add(n, Ordering::Release);
                                total_bytes_written += n;
                                pending_ordinary_write = Some(PendingOrdinaryWrite::Chunks {
                                    chunks: flush,
                                    offset,
                                });
                            }
                            OrdinaryWriteProgress::Failed => return,
                        }
                    }
                }
            }

            bytes_since_flush += total_bytes_written;
            if total_bytes_written > 0 {
                // REM-POOL-P1-05: wake only `wait_until_bytes_written` waiters
                // (count == 0 in steady state) instead of broadcasting on
                // `exit_notify` and waking every inbound connection's parked
                // `wait_for_exit()` task on every write batch.
                std::sync::atomic::fence(Ordering::SeqCst);
                if bytes_written_waiters.load(Ordering::Acquire) > 0 {
                    bytes_written_notify.notify_waiters();
                }
            }
            if should_flush_stream_output_owned(
                bytes_since_flush,
                pending_stream_cmd.as_ref(),
                &yielded_stream_cmd,
            ) {
                match bounded_stream_flush(
                    &mut stream,
                    &mut stream_write_wedged_since,
                    &mut stream_flush_wedged_since,
                )
                .await
                {
                    AutoFlushOutcome::Completed => {
                        bytes_since_flush = 0;
                        flush_pending.store(false, Ordering::Release);
                    }
                    // Leave bytes_since_flush untouched so the next turn's
                    // check still sees unflushed data and retries.
                    AutoFlushOutcome::StillPending => {}
                    AutoFlushOutcome::TearDown => return,
                }
            }

            if let (Some(ctx), Some(state), Some(streaming_state)) = (
                read_context.as_ref(),
                read_state.as_mut(),
                streaming_state.as_mut(),
            ) {
                if last_cleanup.elapsed() >= std::time::Duration::from_secs(30) {
                    // `false` means the aggregate rejected-stream tombstone
                    // budget was exhausted while reaping: at least one
                    // stale stream could not be tombstoned, so its trailing
                    // chunks would otherwise hit the fatal "unknown
                    // stream_id" path with nothing to catch them. Closing
                    // the connection here is the explicit failure mode for
                    // that -- never silently evicting a different,
                    // unrelated tombstone to make room (see
                    // `RejectedStreamTombstone`'s invariant in protocol.rs).
                    if !streaming_state.cleanup_stale() {
                        warn!(
                            peer = %ctx.peer_addr,
                            "Rejected-stream tombstone budget exhausted while reaping stale \
                             streams; closing connection"
                        );
                        return;
                    }
                    last_cleanup = std::time::Instant::now();
                }

                if did_work
                    || ordinary_write_blocked
                    || ordinary_write_stalled
                    || !deferred_asks.is_empty()
                    || stalled_incoming.is_some()
                {
                    let mut reads = 0usize;
                    let mut read_batch_limit = READ_BATCH_LIMIT;
                    // Deliberately does NOT gate on `local_streaming_queue.is_full()`.
                    // A connection must never end up with both directions unable to
                    // read because both are unable to write (see
                    // `STREAM_WRITE_SLICE_TIMEOUT`); a blanket pre-check here would
                    // stop every read on this connection -- tells, small asks,
                    // control frames, all of it -- for as long as the local
                    // streaming-response backlog stays over its ~64MB reserve, which
                    // is exactly the state a bidirectional streaming storm leaves
                    // both peers in. `queue_streaming_response_bytes`/`_pooled`
                    // already backpressure admission per message
                    // (`can_admit_response` -> `WouldBlock` ->
                    // `is_streaming_admission_backpressure` below), so a read that
                    // does not need streaming-queue capacity keeps flowing while one
                    // that does still bounds correctly.
                    while reads < read_batch_limit
                        // A read that dispatches to an unknown actor, a
                        // missing handler, or backpressure can queue a NACK
                        // (`LocalStreamingQueue::queue_ask_nack`). Admitting
                        // reads past the point where that queue has no more
                        // room would force it to either evict an
                        // already-consumed ask's only remaining record
                        // (silently losing its terminal outcome) or grow
                        // without bound; stopping here instead lets the
                        // drain at the top of the next turn make room first.
                        // (Deliberately not also gating on `is_full()` here
                        // -- see the doc comment above this loop.)
                        && local_streaming_queue.has_room_for_ask_nack_occupying(
                            pending_ask_nack_occupancy(&pending_ordinary_write),
                        )
                        && (pending_stream_cmd.is_none()
                            || (response_batch.total_bytes() < RESPONSE_BATCH_BYTE_CAP
                                ))
                    {
                        // R-I: cap per-turn byte accumulation independent of
                        // the frame-count cap above. Checked every iteration
                        // (covering both the normal and the fast-io `continue`
                        // paths below) so a peer packing its ask window with
                        // max-size response frames cannot force unbounded
                        // memory growth before `read_batch_limit` frames are
                        // seen. See `park_ask_response_batch_if_over_byte_cap`.
                        if pending_stream_cmd.is_none() {
                            match park_ask_response_batch_if_over_byte_cap(
                                &mut pending_ordinary_write,
                                &mut response_batch,
                            ) {
                                Ok(true) => {
                                    wrote_actor_responses = true;
                                    break;
                                }
                                Ok(false) => {}
                                Err(e) => {
                                    warn!(
                                        peer = %ctx.peer_addr,
                                        error = %e,
                                        "Failed to park response batch (byte cap)"
                                    );
                                    return;
                                }
                            }
                        }

                        let read_result = if let Some(result) = stalled_incoming.take() {
                            did_work = true;
                            ReadPollResult {
                                result: Some(result),
                                progressed: true,
                            }
                        } else if let Some(result) = take_deferred_if_budget_allows(
                            &mut deferred_asks,
                            &pending_ordinary_write,
                            &response_batch,
                        ) {
                            ReadPollResult {
                                result: Some(result),
                                progressed: true,
                            }
                        } else {
                            let read_start = perf.map(|_| Instant::now());
                            let read_result = match read_message_step_nonblocking(
                                &mut stream,
                                state,
                                ctx,
                                streaming_state,
                            )
                            .await
                            {
                                Ok(result) => result,
                                Err(e) => {
                                    finish_after_read_exit(
                                        &mut stream,
                                        &e,
                                        &orderly_exit,
                                        ctx.peer_addr,
                                        partial_frame_possible(
                                            &pending_ordinary_write,
                                            &pending_stream_cmd,
                                        ),
                                    )
                                    .await;
                                    return;
                                }
                            };
                            if read_result.progressed || read_result.result.is_some() {
                                inbound_activity_counter.fetch_add(1, Ordering::SeqCst);
                                if liveness_probe_waiters.load(Ordering::SeqCst) > 0 {
                                    inbound_activity_notify.notify_waiters();
                                }
                            }
                            if let (Some(perf), Some(start)) = (perf, read_start) {
                                if read_result.progressed || read_result.result.is_some() {
                                    perf.read_calls.fetch_add(1, Ordering::Relaxed);
                                    perf.read_ns.fetch_add(
                                        start.elapsed().as_nanos() as u64,
                                        Ordering::Relaxed,
                                    );
                                }
                            }
                            read_result
                        };

                        if let Some(result) = read_result.result {
                            reads += 1;
                            read_batch_limit = read_batch_limit.max(read_batch_limit_for(&result));
                            // Read (drain) the ask regardless -- that is what
                            // keeps the peer able to make progress. But do not
                            // dispatch it to a handler while the local
                            // streaming-response queue has no room left for
                            // even one more protocol-sized response
                            // (`is_full`): the handler's response size is
                            // unknown until it runs, so once this is true a
                            // large response is guaranteed to be rejected by
                            // `can_admit_response` on the way out, and running
                            // the handler first would compute an answer this
                            // connection cannot currently deliver and then
                            // discard it (the drop this PR documents at
                            // `queue_streaming_response_bytes`/`_pooled`).
                            // Skipping dispatch avoids wasting that
                            // computation, and the peer is answered with a
                            // best-effort `AskNackReason::Backpressure` NACK
                            // instead of being left to time out. Queued
                            // (`LocalStreamingQueue::queue_ask_nack`), not
                            // written here: this may run while
                            // `pending_stream_cmd` still owns a partially
                            // written streaming frame, and writing directly
                            // would splice the NACK into it. This is
                            // deliberately conservative: it also NACKs asks
                            // whose response would have been small enough to
                            // never need streaming admission at all, since
                            // that is not knowable before the handler runs.
                            match ask_budget_action(
                                actor_ask_correlation_id(&result).is_some(),
                                local_streaming_queue.is_full(),
                                inline_response_budget_exhausted(
                                    &pending_ordinary_write,
                                    &response_batch,
                                ),
                                deferred_asks_total_bytes(&deferred_asks)
                                    .saturating_add(message_read_result_bytes(&result))
                                    > MAX_DEFERRED_ASK_BYTES,
                            ) {
                                AskBudgetAction::Dispatch => {}
                                AskBudgetAction::Nack => {
                                    if local_streaming_queue.has_room_for_ask_nack_occupying(
                                        pending_ask_nack_occupancy(&pending_ordinary_write),
                                    ) {
                                        if let Err(error) = queue_ask_backpressure_nack(
                                            &mut local_streaming_queue,
                                            &result,
                                        ) {
                                            warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                            return;
                                        }
                                        continue;
                                    }
                                    if let Err(error) = park_deferred_ask(
                                        &mut deferred_asks,
                                        result,
                                        &mut local_streaming_queue,
                                        pending_ask_nack_occupancy(&pending_ordinary_write),
                                    ) {
                                        warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                        return;
                                    }
                                    break;
                                }
                                AskBudgetAction::Defer => {
                                    if let Err(error) = park_deferred_ask(
                                        &mut deferred_asks,
                                        result,
                                        &mut local_streaming_queue,
                                        pending_ask_nack_occupancy(&pending_ordinary_write),
                                    ) {
                                        warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                        return;
                                    }
                                    continue;
                                }
                            }
                            let fast_result = match try_handle_fast_io(
                                result,
                                ctx,
                                &mut stream,
                                &bytes_written_counter,
                                &mut bytes_since_flush,
                                &mut response_batch,
                                &mut local_streaming_queue,
                                &mut wrote_fast_responses,
                                perf,
                            )
                            .await
                            {
                                Ok(result) => result,
                                Err(e) => {
                                    warn!(
                                        peer = %ctx.peer_addr,
                                        error = %e,
                                        "Failed to process fast IO message"
                                    );
                                    if is_ask_capacity_violation(&e) {
                                        return; // fail closed; never silently lose a consumed ask
                                    }
                                    if is_streaming_admission_backpressure(&e) {
                                        break;
                                    }
                                    None
                                }
                            };
                            let Some(result) = fast_result else {
                                continue;
                            };
                            if let Some(registry) = ctx.registry_weak.upgrade() {
                                if let Err(e) = process_read_result_io(
                                    result,
                                    streaming_state,
                                    &registry,
                                    ctx.peer_addr,
                                    ctx.session_source,
                                    Some(instance_id),
                                    ctx.authenticated_peer_id.as_deref(),
                                    ctx.response_correlation.as_ref().map(|c| c.as_ref()),
                                    ctx.response_writer.as_ref(),
                                    ctx.sync_actor_handler.as_ref().map(|v| &**v),
                                    &mut stream,
                                    &bytes_written_counter,
                                    &mut bytes_since_flush,
                                    &mut response_batch,
                                    &mut local_streaming_queue,
                                    perf,
                                )
                                .await
                                {
                                    warn!(
                                        peer = %ctx.peer_addr,
                                        error = %e,
                                        "Failed to process message on IO task"
                                    );
                                    if is_ask_capacity_violation(&e) {
                                        return; // fail closed; never silently lose a consumed ask
                                    }
                                    if is_streaming_admission_backpressure(&e) {
                                        break;
                                    }
                                }
                            } else {
                                warn!(
                                    peer = %ctx.peer_addr,
                                    "Registry dropped, stopping IO task"
                                );
                                return;
                            }
                        } else if !read_result.progressed {
                            break;
                        }
                    }
                    if pending_stream_cmd.is_none() {
                        match park_ask_response_batch(
                            &mut pending_ordinary_write,
                            &mut response_batch,
                        ) {
                            Ok(true) => wrote_actor_responses = true,
                            Ok(false) => {}
                            Err(e) => {
                                warn!(
                                    peer = %ctx.peer_addr,
                                    error = %e,
                                    "Failed to park response batch"
                                );
                                return;
                            }
                        }
                    }
                }
            }

            // Ask RTT fast path: when this loop writes ask requests and/or actor responses,
            // flush immediately to avoid waiting on generic throughput-oriented flush thresholds.
            if (wrote_ask_payload || wrote_actor_responses || wrote_fast_responses)
                && bytes_since_flush > 0
            {
                match bounded_stream_flush(
                    &mut stream,
                    &mut stream_write_wedged_since,
                    &mut stream_flush_wedged_since,
                )
                .await
                {
                    AutoFlushOutcome::Completed => {
                        bytes_since_flush = 0;
                        flush_pending.store(false, Ordering::Release);
                    }
                    AutoFlushOutcome::StillPending => {}
                    AutoFlushOutcome::TearDown => return,
                }
            }

            // A retained partial frame is not itself a readiness event.
            // Park on the stream waker when the socket made no progress.
            // After actual byte progress, yield once so a current_thread peer
            // can drain; do not yield_now-spin on Pending writes.
            if (pending_ordinary_write.is_some() && did_work)
                || (pending_ordinary_write.is_none()
                    && (!deferred_asks.is_empty() || local_streaming_queue.has_pending_ask_nacks()))
            {
                tokio::task::yield_now().await;
            }
            if pending_ordinary_write.is_some()
                && (ordinary_write_blocked || ordinary_write_stalled || !did_work)
            {
                let mut completed_pending = false;
                let mut stalled_read_err: Option<GossipError> = None;
                let mut should_exit_loop = false;
                let maintenance = stream_write_wedged_since
                    .map(|started| {
                        STREAM_WRITE_STUCK_TEARDOWN
                            .saturating_sub(started.elapsed())
                            .min(STREAM_WRITE_SLICE_TIMEOUT)
                    })
                    .unwrap_or(STREAM_WRITE_SLICE_TIMEOUT);
                let can_poll_read = stalled_incoming.is_none()
                    && local_streaming_queue.has_room_for_ask_nack_occupying(
                        pending_ask_nack_occupancy(&pending_ordinary_write),
                    )
                    && response_batch.total_bytes() < RESPONSE_BATCH_BYTE_CAP;
                let shutdown_notified = exit_notify.notified();
                tokio::pin!(shutdown_notified);
                shutdown_notified.as_mut().enable();
                if shutdown_signal.load(Ordering::Acquire) {
                    break;
                }
                {
                    let pending = pending_ordinary_write
                        .as_mut()
                        .expect("pending ordinary write checked above");
                    let read_side = if can_poll_read {
                        match (
                            read_state.as_mut(),
                            read_context.as_ref(),
                            streaming_state.as_mut(),
                        ) {
                            (Some(state), Some(ctx), Some(streaming_state)) => {
                                Some((state, ctx, streaming_state))
                            }
                            _ => None,
                        }
                    } else {
                        None
                    };
                    // Lease activation is independent of lifecycle exit
                    // notification. Register it in this park too: a lease may
                    // become ready while an ordinary frame is stalled, and
                    // the next boundary must re-check the ready set.
                    let lease_notify = reply_slots.notify();
                    let lease_ready = lease_notify.notified();
                    #[cfg(test)]
                    let maintenance = reply_slots
                        .lease_test_gate()
                        .maintenance_duration(maintenance);
                    #[cfg(test)]
                    reply_slots.lease_test_gate().parking_select_registered();
                    tokio::select! {
                        biased;
                        _ = &mut shutdown_notified => {
                            if shutdown_signal.load(Ordering::Acquire) {
                                should_exit_loop = true;
                            }
                        }
                        event = wait_pending_ordinary_or_read(&mut stream, pending, read_side) => {
                            match event {
                                StalledOrdinaryIo::Write(progress) => match progress {
                                    OrdinaryWriteProgress::Complete(n) => {
                                        bytes_written_counter.fetch_add(n, Ordering::Release);
                                        bytes_since_flush += n;
                                        if n > 0 {
                                            std::sync::atomic::fence(Ordering::SeqCst);
                                            if bytes_written_waiters.load(Ordering::Acquire) > 0 {
                                                bytes_written_notify.notify_waiters();
                                            }
                                        }
                                        completed_pending = true;
                                        ordinary_write_stalled = false;
                                        record_slice_attempt(
                                            false,
                                            true,
                                            Instant::now(),
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        );
                                    }
                                    OrdinaryWriteProgress::Partial(n) => {
                                        bytes_written_counter.fetch_add(n, Ordering::Release);
                                        bytes_since_flush += n;
                                        if n > 0 {
                                            std::sync::atomic::fence(Ordering::SeqCst);
                                            if bytes_written_waiters.load(Ordering::Acquire) > 0 {
                                                bytes_written_notify.notify_waiters();
                                            }
                                            ordinary_write_stalled = false;
                                            record_slice_attempt(
                                                false,
                                                true,
                                                Instant::now(),
                                                &mut stream_write_wedged_since,
                                                &mut stream_flush_wedged_since,
                                            );
                                        } else {
                                            ordinary_write_stalled = true;
                                            if let SliceAttemptOutcome::TearDown { stuck_for } =
                                                record_slice_attempt(
                                                    false,
                                                    false,
                                                    Instant::now(),
                                                    &mut stream_write_wedged_since,
                                                    &mut stream_flush_wedged_since,
                                                )
                                            {
                                                error!(
                                                    ?stuck_for,
                                                    "ordinary write made no progress for too long; \
                                                     tearing down connection"
                                                );
                                                return;
                                            }
                                        }
                                    }
                                    OrdinaryWriteProgress::Failed => return,
                                },
                                StalledOrdinaryIo::Read(Ok(read_res)) => {
                                    if read_res.progressed || read_res.result.is_some() {
                                        inbound_activity_counter.fetch_add(1, Ordering::SeqCst);
                                        if liveness_probe_waiters.load(Ordering::SeqCst) > 0 {
                                            inbound_activity_notify.notify_waiters();
                                        }
                                    }
                                    if let Some(result) = read_res.result {
                                        stalled_incoming = Some(result);
                                    }
                                }
                                StalledOrdinaryIo::Read(Err(e)) => {
                                    stalled_read_err = Some(e);
                                }
                            }
                        }
                        _ = tokio::time::sleep(maintenance) => {
                            ordinary_write_stalled = true;
                            if let SliceAttemptOutcome::TearDown { stuck_for } = record_slice_attempt(
                                false,
                                false,
                                Instant::now(),
                                &mut stream_write_wedged_since,
                                &mut stream_flush_wedged_since,
                            ) {
                                error!(
                                    ?stuck_for,
                                    "ordinary write made no progress for too long; \
                                     tearing down connection"
                                );
                                return;
                            }
                        }
                        _ = immediate_write_queue.data_notify.notified(), if pending_immediate_cmd.is_none() => {
                            pending_immediate_cmd = immediate_write_queue.pop();
                        }
                        _ = write_queue.data_notify.notified(), if pending_cmd.is_none() => {
                            pending_cmd = write_queue.pop();
                        }
                        _ = streaming_queue.data_notify.notified() => {}
                        _ = lease_ready => {
                            #[cfg(test)]
                            reply_slots.lease_test_gate().hold_lease_branch().await;
                        }
                    }
                }
                if let Some(e) = stalled_read_err {
                    let peer_addr = read_context
                        .as_ref()
                        .map(|c| c.peer_addr)
                        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));
                    finish_after_read_exit(
                        &mut stream,
                        &e,
                        &orderly_exit,
                        peer_addr,
                        partial_frame_possible(&pending_ordinary_write, &pending_stream_cmd),
                    )
                    .await;
                    return;
                }
                if should_exit_loop {
                    break;
                }
                if completed_pending {
                    pending_ordinary_write = None;
                    if let Err(e) = drain_pending_ask_nacks(
                        &mut stream,
                        &bytes_written_counter,
                        &mut bytes_since_flush,
                        &mut local_streaming_queue,
                        &mut pending_ordinary_write,
                    )
                    .await
                    {
                        warn!(
                            peer = ?read_context.as_ref().map(|c| c.peer_addr),
                            error = %e,
                            "Failed to drain queued ask backpressure NACKs"
                        );
                        return;
                    }
                    if pending_ordinary_write.is_none() {
                        if let Err(e) = park_ask_response_batch(
                            &mut pending_ordinary_write,
                            &mut response_batch,
                        ) {
                            warn!(
                                peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                error = %e,
                                "Failed to park response batch"
                            );
                            return;
                        }
                    }
                }
                continue;
            }

            if !did_work
                && pending_ordinary_write.is_none()
                && leftover_commands.is_empty()
                && deferred_asks.is_empty()
                && stalled_incoming.is_none()
                && !local_streaming_queue.has_pending_ask_nacks()
            {
                if let (Some(ctx), Some(state), Some(streaming_state)) = (
                    read_context.as_ref(),
                    read_state.as_mut(),
                    streaming_state.as_mut(),
                ) {
                    // Pre-park drain: clear each queue's pending flag and
                    // re-check for a command that raced the last drain. A push
                    // landing after the clear stores a wakeup permit, so the
                    // select below cannot park forever with frames queued.
                    match outbound_stream_tracker.take_ready_wire_abort_with_queue(
                        &aborted_streams,
                        Some(&streaming_queue),
                        pending_command_stream_id(pending_stream_cmd.as_ref()),
                    ) {
                        Ok(Some((stream_id, reason))) => {
                            pending_stream_cmd =
                                Some(PendingStreamingCommand::local(StreamingCommand::Abort {
                                    stream_id,
                                    reason,
                                }));
                            continue;
                        }
                        Ok(None) => {}
                        Err(SuppressionTableOverflow) => {
                            warn!(
                                peer = %ctx.peer_addr,
                                "outbound stream suppression table overflow; retiring connection"
                            );
                            return;
                        }
                    }
                    if pending_immediate_cmd.is_none()
                        && let Some(cmd) = immediate_write_queue.prepare_park()
                    {
                        pending_immediate_cmd = Some(cmd);
                        continue;
                    }
                    if pending_cmd.is_none()
                        && let Some(cmd) = write_queue.prepare_park()
                    {
                        pending_cmd = Some(cmd);
                        continue;
                    }
                    if pending_stream_cmd.is_none()
                        && let Some(cmd) = streaming_queue.prepare_park()
                    {
                        match outbound_stream_tracker.should_skip_queued_command_with_queue(
                            &aborted_streams,
                            &cmd,
                            Some(&streaming_queue),
                            None,
                        ) {
                            Ok(true) => {
                                streaming_queue.notify_space();
                                continue;
                            }
                            Ok(false) => {
                                pending_stream_cmd = Some(PendingStreamingCommand::shared(cmd));
                                continue;
                            }
                            Err(SuppressionTableOverflow) => {
                                warn!(
                                    peer = %ctx.peer_addr,
                                    "outbound stream suppression table overflow; retiring connection"
                                );
                                return;
                            }
                        }
                    }
                    if pending_stream_cmd.is_none()
                        && let Some(record) = reply_slots.pop_ready()
                    {
                        #[cfg(test)]
                        reply_slots.lease_test_gate().observe_selection();
                        pending_stream_cmd = Some(PendingStreamingCommand::local(
                            StreamingCommand::LeasedResponse(Box::new(LeasedResponse {
                                record,
                                stage: LeasedResponseStage::Reserved,
                            })),
                        ));
                        continue;
                    }
                    let reply_ready_notify = reply_slots.notify();
                    // REMOTE-P0-1: arm an idle V5 stream reaper deadline ONLY
                    // when at least one stream is active (zero timer wheel
                    // registration or clock syscall when idle with no partial
                    // streams).
                    let stream_reap_deadline = streaming_state
                        .next_reap_delay()
                        .map(|delay| tokio::time::Instant::now() + delay);
                    tokio::select! {
                        biased;
                        // Prefer a readable socket over a leftover write-queue
                        // notify permit. Fair select can spin on `data_notify`
                        // and leave already-buffered asks unread.
                        read_result = read_message_step_poll(&mut stream, state, ctx, streaming_state, true) => {
                            let read_start = perf.map(|_| Instant::now());
                            let read_result = match read_result {
                                Ok(result) => result,
                                Err(e) => {
                                    finish_after_read_exit(
                                        &mut stream,
                                        &e,
                                        &orderly_exit,
                                        ctx.peer_addr,
                                        partial_frame_possible(&pending_ordinary_write, &pending_stream_cmd),
                                    ).await;
                                    return;
                                }
                            };

                            if read_result.progressed || read_result.result.is_some() {
                                inbound_activity_counter.fetch_add(1, Ordering::SeqCst);
                                if liveness_probe_waiters.load(Ordering::SeqCst) > 0 {
                                    inbound_activity_notify.notify_waiters();
                                }
                            }
                            if let (Some(perf), Some(start)) = (perf, read_start) {
                                if read_result.progressed || read_result.result.is_some() {
                                    perf.read_calls.fetch_add(1, Ordering::Relaxed);
                                    perf.read_ns.fetch_add(
                                        start.elapsed().as_nanos() as u64,
                                        Ordering::Relaxed,
                                    );
                                }
                            }

                            if let Some(result) = read_result.result {
                                // See the matching comment on the primary
                                // drain loop: defer inline-budget asks while a
                                // parked write can still progress; NACK when
                                // the peer is not draining.
                                match ask_budget_action(
                                    actor_ask_correlation_id(&result).is_some(),
                                    local_streaming_queue.is_full(),
                                    inline_response_budget_exhausted(
                                        &pending_ordinary_write,
                                        &response_batch,
                                    ),
                                    deferred_asks_total_bytes(&deferred_asks)
                                        .saturating_add(message_read_result_bytes(&result))
                                        > MAX_DEFERRED_ASK_BYTES,
                                ) {
                                    AskBudgetAction::Dispatch => {}
                                    AskBudgetAction::Nack => {
                                        if local_streaming_queue.has_room_for_ask_nack_occupying(pending_ask_nack_occupancy(&pending_ordinary_write)) {
                                            if let Err(error) = queue_ask_backpressure_nack(
                                                &mut local_streaming_queue,
                                                &result,
                                            ) {
                                                warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                                return;
                                            }
                                            continue;
                                        }
                                        if let Err(error) = park_deferred_ask(
                                                &mut deferred_asks,
                                                result,
                                                &mut local_streaming_queue,
                                                pending_ask_nack_occupancy(&pending_ordinary_write),
                                            ) {
                                            warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                            return;
                                        }
                                        continue;
                                    }
                                    AskBudgetAction::Defer => {
                                        if let Err(error) = park_deferred_ask(
                                                &mut deferred_asks,
                                                result,
                                                &mut local_streaming_queue,
                                                pending_ask_nack_occupancy(&pending_ordinary_write),
                                            ) {
                                            warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                            return;
                                        }
                                        if let Err(e) = park_ask_response_batch(
                                            &mut pending_ordinary_write,
                                            &mut response_batch,
                                        ) {
                                            warn!(
                                                peer = %ctx.peer_addr,
                                                error = %e,
                                                "Failed to park response batch"
                                            );
                                            return;
                                        }

                                        continue;
                                    }
                                }
                                let fast_result = match try_handle_fast_io(
                                    result,
                                    ctx,
                                    &mut stream,
                                    &bytes_written_counter,
                                    &mut bytes_since_flush,
                                    &mut response_batch,
                                    &mut local_streaming_queue,
                                    &mut wrote_fast_responses,
                                    perf,
                                )
                                .await
                                {
                                    Ok(result) => result,
                                    Err(e) => {
                                        warn!(
                                            peer = %ctx.peer_addr,
                                            error = %e,
                                            "Failed to process fast IO message"
                                        );
                                        if is_ask_capacity_violation(&e) {
                                            return; // fail closed; never silently lose a consumed ask
                                        }
                                        if is_streaming_admission_backpressure(&e) {
                                            // The idle select arm has no inner
                                            // drain loop, so `continue` returns
                                            // to the writer loop and lets the
                                            // queued response drain. A bare
                                            // `break` would tear down the
                                            // connection on transient pressure.
                                            continue;
                                        }
                                        None
                                    }
                                };
                                if let Some(result) = fast_result {
                                    if let Some(registry) = ctx.registry_weak.upgrade() {
                                        if let Err(e) = process_read_result_io(
                                            result,
                                            streaming_state,
                                            &registry,
                                            ctx.peer_addr,
                                            ctx.session_source,
                                            Some(instance_id),
                                            ctx.authenticated_peer_id.as_deref(),
                                            ctx.response_correlation.as_ref().map(|c| c.as_ref()),
                                            ctx.response_writer.as_ref(),
                                            ctx.sync_actor_handler.as_ref().map(|v| &**v),
                                            &mut stream,
                                            &bytes_written_counter,
                                            &mut bytes_since_flush,
                                            &mut response_batch,
                                            &mut local_streaming_queue,
                                            perf,
                                        )
                                        .await
                                        {
                                            warn!(
                                                peer = %ctx.peer_addr,
                                                error = %e,
                                                "Failed to process message on IO task"
                                            );
                                            if is_ask_capacity_violation(&e) {
                                                return; // fail closed; never silently lose a consumed ask
                                            }
                                            if is_streaming_admission_backpressure(&e) {
                                                continue;
                                            }
                                        }
                                    } else {
                                        warn!(
                                            peer = %ctx.peer_addr,
                                            "Registry dropped, stopping IO task"
                                        );
                                        return;
                                    }
                                }
                            }

                            // Under load the socket can become readable with many frames queued.
                            // The old "idle path" processed only a single frame per wake-up,
                            // which inflates RTT and caps ActorAsk throughput on server-heavy links.
                            //
                            // Drain additional frames non-blocking to batch handler + response writes.
                            let mut drained = 0usize;
                            let mut drain_batch_limit = READ_BATCH_LIMIT;
                            // See the matching comment on the primary drain loop
                            // above: no `local_streaming_queue.is_full()` pre-check,
                            // for the same reason.
                            while drained < drain_batch_limit
                                // See the identical check in the primary
                                // drain loop above: any next frame can need
                                // a NACK, including DirectAsk, which never
                                // occupies the deferred actor-ask deque.
                                && local_streaming_queue.has_room_for_ask_nack_occupying(
                                    pending_ask_nack_occupancy(&pending_ordinary_write),
                                )
                                && (pending_stream_cmd.is_none()
                                    || (response_batch.total_bytes() < RESPONSE_BATCH_BYTE_CAP
                                        ))
                            {
                                // R-I: same per-turn byte cap as the primary
                                // drain loop above; see
                                // `park_ask_response_batch_if_over_byte_cap`.
                                if pending_stream_cmd.is_none() {
                                    match park_ask_response_batch_if_over_byte_cap(
                                        &mut pending_ordinary_write,
                                        &mut response_batch,
                                    ) {
                                        Ok(true) => break,
                                        Ok(false) => {}
                                        Err(e) => {
                                            warn!(
                                                peer = %ctx.peer_addr,
                                                error = %e,
                                                "Failed to park response batch (byte cap)"
                                            );
                                            return;
                                        }
                                    }

                                }

                                let read_start = perf.map(|_| Instant::now());
                                let next = match read_message_step_nonblocking(&mut stream, state, ctx, streaming_state).await {
                                    Ok(r) => r,
                                    Err(e) => {
                                        finish_after_read_exit(
                                            &mut stream,
                                            &e,
                                            &orderly_exit,
                                            ctx.peer_addr,
                                            partial_frame_possible(&pending_ordinary_write, &pending_stream_cmd),
                                        ).await;
                                        return;
                                    }
                                };
                                if next.progressed || next.result.is_some() {
                                    inbound_activity_counter.fetch_add(1, Ordering::SeqCst);
                                    if liveness_probe_waiters.load(Ordering::SeqCst) > 0 {
                                        inbound_activity_notify.notify_waiters();
                                    }
                                }
                                if let (Some(perf), Some(start)) = (perf, read_start) {
                                    if next.progressed || next.result.is_some() {
                                        perf.read_calls.fetch_add(1, Ordering::Relaxed);
                                        perf.read_ns.fetch_add(
                                            start.elapsed().as_nanos() as u64,
                                            Ordering::Relaxed,
                                        );
                                    }
                                }

                                if let Some(result) = next.result {
                                    drained += 1;
                                    drain_batch_limit =
                                        drain_batch_limit.max(read_batch_limit_for(&result));
                                    // See the matching comment on the primary
                                    // drain loop: defer inline-budget asks while
                                    // a parked write can still progress.
                                    match ask_budget_action(
                                        actor_ask_correlation_id(&result).is_some(),
                                        local_streaming_queue.is_full(),
                                        inline_response_budget_exhausted(
                                            &pending_ordinary_write,
                                            &response_batch,
                                        ),
                                        deferred_asks_total_bytes(&deferred_asks)
                                            .saturating_add(message_read_result_bytes(&result))
                                            > MAX_DEFERRED_ASK_BYTES,
                                    ) {
                                        AskBudgetAction::Dispatch => {}
                                        AskBudgetAction::Nack => {
                                            if local_streaming_queue.has_room_for_ask_nack_occupying(pending_ask_nack_occupancy(&pending_ordinary_write)) {
                                                if let Err(error) = queue_ask_backpressure_nack(
                                                    &mut local_streaming_queue,
                                                    &result,
                                                ) {
                                                    warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                                    return;
                                                }
                                                continue;
                                            }
                                            if let Err(error) = park_deferred_ask(
                                                &mut deferred_asks,
                                                result,
                                                &mut local_streaming_queue,
                                                pending_ask_nack_occupancy(&pending_ordinary_write),
                                            ) {
                                                warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                                return;
                                            }
                                            break;
                                        }
                                        AskBudgetAction::Defer => {
                                            if let Err(error) = park_deferred_ask(
                                                &mut deferred_asks,
                                                result,
                                                &mut local_streaming_queue,
                                                pending_ask_nack_occupancy(&pending_ordinary_write),
                                            ) {
                                                warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                                return;
                                            }
                                            break;
                                        }
                                    }
                                    let fast_result = match try_handle_fast_io(
                                        result,
                                        ctx,
                                        &mut stream,
                                        &bytes_written_counter,
                                        &mut bytes_since_flush,
                                        &mut response_batch,
                                        &mut local_streaming_queue,
                                        &mut wrote_fast_responses,
                                        perf,
                                    )
                                    .await
                                    {
                                        Ok(result) => result,
                                        Err(e) => {
                                            warn!(
                                                peer = %ctx.peer_addr,
                                                error = %e,
                                                "Failed to process fast IO message"
                                            );
                                            if is_ask_capacity_violation(&e) {
                                                return; // fail closed; never silently lose a consumed ask
                                            }
                                            if is_streaming_admission_backpressure(&e) {
                                                break;
                                            }
                                            None
                                        }
                                    };
                                    let Some(result) = fast_result else {
                                        continue;
                                    };
                                    if let Some(registry) = ctx.registry_weak.upgrade() {
                                        if let Err(e) = process_read_result_io(
                                            result,
                                            streaming_state,
                                            &registry,
                                            ctx.peer_addr,
                                            ctx.session_source,
                                            Some(instance_id),
                                            ctx.authenticated_peer_id.as_deref(),
                                            ctx.response_correlation.as_ref().map(|c| c.as_ref()),
                                            ctx.response_writer.as_ref(),
                                            ctx.sync_actor_handler.as_ref().map(|v| &**v),
                                            &mut stream,
                                            &bytes_written_counter,
                                            &mut bytes_since_flush,
                                            &mut response_batch,
                                            &mut local_streaming_queue,
                                            perf,
                                        )
                                        .await
                                            {
                                                warn!(
                                                    peer = %ctx.peer_addr,
                                                    error = %e,
                                                    "Failed to process message on IO task"
                                                );
                                                if is_ask_capacity_violation(&e) {
                                                    return; // fail closed; never silently lose a consumed ask
                                                }
                                                if is_streaming_admission_backpressure(&e) {
                                                    break;
                                                }
                                            }
                                    } else {
                                        warn!(
                                            peer = %ctx.peer_addr,
                                            "Registry dropped, stopping IO task"
                                        );
                                        return;
                                    }
                                } else if !next.progressed {
                                    break;
                                }
                            }

                            if pending_stream_cmd.is_none() {
                                if let Err(e) = park_ask_response_batch(
                                    &mut pending_ordinary_write,
                                    &mut response_batch,
                                ) {
                                    warn!(
                                        peer = %ctx.peer_addr,
                                        error = %e,
                                        "Failed to park response batch"
                                    );
                                    return;
                                }

                            }
                            // Ensure request/response traffic does not sit in TLS buffers on
                            // quiet links. The idle branch has no outer fast-flush checkpoint
                            // after this select arm, so flush direct/actor responses here.
                            if bytes_since_flush > 0 {
                                match bounded_stream_flush(
                                    &mut stream,
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                )
                                .await
                                {
                                    AutoFlushOutcome::Completed => {
                                        bytes_since_flush = 0;
                                        flush_pending.store(false, Ordering::Release);
                                    }
                                    AutoFlushOutcome::StillPending => {}
                                    AutoFlushOutcome::TearDown => return,
                                }
                            }
                        }
                        // Wake on new outbound writes even if the socket is currently idle for reads.
                        // Without this, a mostly-write workload (e.g., initial gossip propagation)
                        // can stall until an unrelated read event occurs.
                        _ = immediate_write_queue.data_notify.notified(), if pending_immediate_cmd.is_none() => {
                            pending_immediate_cmd = immediate_write_queue.pop();
                        }
                        _ = write_queue.data_notify.notified(), if pending_cmd.is_none() => {
                            pending_cmd = write_queue.pop();
                        }
                        _ = reply_ready_notify.notified() => {
                            // A lease activation may be the only event on a
                            // quiet, read-enabled connection. The next loop
                            // turn drains the ready queue with the same
                            // subscribe-before-check ordering.
                        }
                        // Deliberately NOT also waiting on either queue's
                        // `space_notify` here: this task is the consumer,
                        // not a producer, so it has nothing to do when space
                        // frees up. `notify_space()` wakes with `notify_one`
                        // (one permit per freed slot, see `constants.rs`),
                        // which delivers to whichever waiter registered
                        // earliest -- a no-op branch re-registered on every
                        // idle-loop iteration would repeatedly steal that
                        // permit from an actually-blocked producer parked in
                        // `push()`, starving it under sustained backpressure.
                        _ = streaming_queue.data_notify.notified() => {
                            // Wake on streaming commands; drained at the top of the loop.
                        }
                        _ = async {
                            if let Some(deadline) = stream_reap_deadline {
                                tokio::time::sleep_until(deadline).await;
                            }
                        }, if stream_reap_deadline.is_some() => {
                            if !streaming_state.cleanup_stale() {
                                warn!(
                                    peer = %ctx.peer_addr,
                                    "Rejected-stream tombstone budget exhausted while reaping stale \
                                     streams on idle link; closing connection"
                                );
                                return;
                            }
                            last_cleanup = std::time::Instant::now();
                        }
                    }
                } else {
                    // Pre-park drain; see the read-armed variant above.
                    match outbound_stream_tracker.take_ready_wire_abort_with_queue(
                        &aborted_streams,
                        Some(&streaming_queue),
                        pending_command_stream_id(pending_stream_cmd.as_ref()),
                    ) {
                        Ok(Some((stream_id, reason))) => {
                            pending_stream_cmd =
                                Some(PendingStreamingCommand::local(StreamingCommand::Abort {
                                    stream_id,
                                    reason,
                                }));
                            continue;
                        }
                        Ok(None) => {}
                        Err(SuppressionTableOverflow) => {
                            warn!(
                                peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                "outbound stream suppression table overflow; retiring connection"
                            );
                            return;
                        }
                    }
                    if pending_stream_cmd.is_none()
                        && let Some(record) = reply_slots.pop_ready()
                    {
                        #[cfg(test)]
                        reply_slots.lease_test_gate().observe_selection();
                        pending_stream_cmd = Some(PendingStreamingCommand::local(
                            StreamingCommand::LeasedResponse(Box::new(LeasedResponse {
                                record,
                                stage: LeasedResponseStage::Reserved,
                            })),
                        ));
                        continue;
                    }
                    if pending_immediate_cmd.is_none()
                        && let Some(cmd) = immediate_write_queue.prepare_park()
                    {
                        pending_immediate_cmd = Some(cmd);
                        continue;
                    }
                    if pending_cmd.is_none()
                        && let Some(cmd) = write_queue.prepare_park()
                    {
                        pending_cmd = Some(cmd);
                        continue;
                    }
                    if pending_stream_cmd.is_none()
                        && let Some(cmd) = streaming_queue.prepare_park()
                    {
                        match outbound_stream_tracker.should_skip_queued_command_with_queue(
                            &aborted_streams,
                            &cmd,
                            Some(&streaming_queue),
                            None,
                        ) {
                            Ok(true) => {
                                streaming_queue.notify_space();
                                continue;
                            }
                            Ok(false) => {
                                pending_stream_cmd = Some(PendingStreamingCommand::shared(cmd));
                                continue;
                            }
                            Err(SuppressionTableOverflow) => {
                                warn!(
                                    peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                    "outbound stream suppression table overflow; retiring connection"
                                );
                                return;
                            }
                        }
                    }
                    let reply_ready_notify = reply_slots.notify();
                    tokio::select! {
                        _ = reply_ready_notify.notified() => {}
                        _ = streaming_queue.data_notify.notified() => {
                            // Wake on streaming commands; drained at the top of the loop.
                        }
                        _ = immediate_write_queue.data_notify.notified(), if pending_immediate_cmd.is_none() => {
                            pending_immediate_cmd = immediate_write_queue.pop();
                        }
                        _ = write_queue.data_notify.notified(), if pending_cmd.is_none() => {
                            pending_cmd = write_queue.pop();
                        }
                        // See the read-armed variant above: this consumer
                        // task must not also register on either queue's
                        // `space_notify`, or its no-op wakeup can steal the
                        // single-permit `notify_one` meant for a genuinely
                        // blocked producer.
                    }
                }
            }

            if let Some(perf) = perf {
                if perf_last.elapsed() >= perf_interval {
                    let (
                        read_calls,
                        read_ns,
                        handle_calls,
                        handle_ns,
                        write_calls,
                        write_ns,
                        ask_write_calls,
                        ask_write_ns,
                    ) = perf.snapshot_and_reset();
                    let read_us = read_ns as f64 / 1000.0;
                    let handle_us = handle_ns as f64 / 1000.0;
                    let write_us = write_ns as f64 / 1000.0;
                    let ask_write_us = ask_write_ns as f64 / 1000.0;
                    info!(
                        read_calls,
                        handle_calls,
                        write_calls,
                        ask_write_calls,
                        read_us = read_us,
                        handle_us = handle_us,
                        write_us = write_us,
                        ask_write_us = ask_write_us,
                        read_avg_us = read_us / (read_calls.max(1) as f64),
                        handle_avg_us = handle_us / (handle_calls.max(1) as f64),
                        write_avg_us = write_us / (write_calls.max(1) as f64),
                        ask_write_avg_us = ask_write_us / (ask_write_calls.max(1) as f64),
                        "IO PERF"
                    );
                    perf_last = Instant::now();
                }
            }
        }

        // Forced retirement sets exit_flag before shutdown_signal. The IO
        // task may reach this point before its JoinHandle observes abort.
        if exit_flag.load(Ordering::Acquire) {
            return;
        }
        // An orderly close is safe only at a frame boundary.
        let partial_frame_possible =
            partial_frame_possible(&pending_ordinary_write, &pending_stream_cmd);
        if !partial_frame_possible && close_stream_gracefully(&mut stream).await {
            orderly_exit.store(true, Ordering::Release);
        }
    }
}
