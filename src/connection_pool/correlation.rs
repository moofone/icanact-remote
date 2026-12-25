/// Maximum number of pending responses (must be power of 2 for fast modulo)
const PENDING_RESPONSES_SIZE: usize = 8192;
const PENDING_RESPONSES_MASK: usize = PENDING_RESPONSES_SIZE - 1;
const SLOT_EMPTY: u8 = 0;
const SLOT_WAITING: u8 = 1;
const SLOT_WRITING: u8 = 2;
const SLOT_READY: u8 = 3;
const SLOT_RESERVED: u8 = 4;
const SLOT_REGISTERING: u8 = 5;

const SLOT_STATE_MASK: u64 = 0xFF;
const PACKED_EMPTY: u64 = 0;

#[inline(always)]
const fn pack_slot_state(id: u32, state: u8) -> u64 {
    ((id as u64) << 8) | (state as u64)
}

#[inline(always)]
const fn unpack_id(packed: u64) -> u32 {
    (packed >> 8) as u32
}

#[inline(always)]
const fn unpack_state(packed: u64) -> u8 {
    (packed & SLOT_STATE_MASK) as u8
}

/// Packs `(correlation_id: u32, state: u8)` into a single `AtomicU64` so
/// every CAS matches both the full 32-bit correlation id and the state
/// atomically in one instruction.
#[repr(transparent)]
struct PackedSlotState(AtomicU64);

impl PackedSlotState {
    #[inline(always)]
    const fn empty() -> Self {
        Self(AtomicU64::new(PACKED_EMPTY))
    }

    #[inline(always)]
    fn load_packed(&self, ordering: Ordering) -> u64 {
        self.0.load(ordering)
    }

    #[inline(always)]
    fn store_packed(&self, packed: u64, ordering: Ordering) {
        self.0.store(packed, ordering);
    }

    #[inline(always)]
    fn compare_exchange_packed(
        &self,
        current: u64,
        new: u64,
        success: Ordering,
        failure: Ordering,
    ) -> std::result::Result<u64, u64> {
        self.0.compare_exchange(current, new, success, failure)
    }

    #[cfg(test)]
    #[inline(always)]
    fn load(&self, ordering: Ordering) -> u8 {
        unpack_state(self.0.load(ordering))
    }

    #[cfg(test)]
    #[inline(always)]
    fn store(&self, state: u8, ordering: Ordering) {
        self.0.store(pack_slot_state(0, state), ordering);
    }

    #[cfg(test)]
    #[inline(always)]
    fn load_id(&self, ordering: Ordering) -> u32 {
        unpack_id(self.0.load(ordering))
    }
}

/// What a completed slot resolves to: a real payload, or an explicit NACK
/// from the peer. `Nack` is `Copy` (a tag + a one-byte reason), so publishing
/// it costs nothing beyond what `Response` already pays to publish a payload.
pub(crate) enum CorrelationOutcome {
    Response(crate::AlignedBytes),
    /// A real payload completed by a connection whose read context carried a
    /// certificate-authenticated identity. The identity is published in the
    /// same slot write as the payload, so the two can never be torn apart.
    /// (`Arc` keeps the slot ring small: the identity is shared with the
    /// completing connection's `ReadContext`, not copied per reply.)
    Attributed(crate::AlignedBytes, Arc<crate::PeerId>),
    Nack(crate::framing::AskNackReason),
}

impl CorrelationOutcome {
    /// Convert to the `Result` a waiter actually receives: a NACK becomes an
    /// immediate typed error rather than a payload the caller must inspect.
    pub(crate) fn into_result(self) -> Result<crate::AlignedBytes> {
        match self {
            Self::Response(bytes) | Self::Attributed(bytes, _) => Ok(bytes),
            Self::Nack(reason) => Err(crate::GossipError::AskNacked(reason)),
        }
    }

    /// Like [`Self::into_result`], but also yields the authenticated identity
    /// of the connection that completed the reply. A reply completed without
    /// an authenticated identity is an error, never a placeholder.
    pub(crate) fn into_attributed_result(self) -> Result<(crate::PeerId, crate::AlignedBytes)> {
        match self {
            Self::Attributed(bytes, peer) => Ok(((*peer).clone(), bytes)),
            Self::Response(_) => Err(crate::GossipError::AuthenticationFailed(
                "reply was not completed by a connection with an authenticated peer identity"
                    .to_string(),
            )),
            Self::Nack(reason) => Err(crate::GossipError::AskNacked(reason)),
        }
    }
}

/// Outcome of attempting to take a slot's ready response.
enum ReadyTake {
    /// Slot was not READY.
    NotReady,
    /// Took this waiter's own response.
    Taken(CorrelationOutcome),
    /// Slot is READY but belongs to a different correlation id: this waiter's
    /// request was recycled (R-10). The caller must stop waiting.
    ForeignReady,
}

/// Pending response slot.
///
/// Packs `(correlation_id: u32, state: u8)` into a single `AtomicU64`
/// (`PackedSlotState`), eliminating both transient aliased-ID `SLOT_WRITING`
/// interference (REMOTE-2/REMOTE-4) and the per-slot registration mutex.
struct PendingResponseSlot {
    state: PackedSlotState,
    response: UnsafeCell<MaybeUninit<CorrelationOutcome>>,
    waker: AtomicWaker,
}

impl Drop for PendingResponseSlot {
    fn drop(&mut self) {
        let packed = *self.state.0.get_mut();
        if unpack_state(packed) == SLOT_READY {
            // SAFETY: `&mut self` proves exclusive ownership of the slot, and
            // `SLOT_READY` guarantees `publish_outcome` initialized `response`
            // and neither a waiter nor a canceller has taken or dropped it.
            unsafe {
                self.response.get_mut().assume_init_drop();
            }
        }
    }
}

/// Restores a slot from `SLOT_REGISTERING` back to `SLOT_WAITING` even if a
/// custom `Waker::clone` unwinds while registering.
struct RestoreSlotState<'a> {
    slot: &'a PendingResponseSlot,
    packed: u64,
}

impl Drop for RestoreSlotState<'_> {
    #[inline]
    fn drop(&mut self) {
        self.slot.state.store_packed(self.packed, Ordering::Release);
    }
}

// Safety: access is synchronized via atomics and the packed state machine.
unsafe impl Send for PendingResponseSlot {}
unsafe impl Sync for PendingResponseSlot {}

/// Shared state for correlation tracking
pub(crate) struct CorrelationTracker {
    /// Next correlation ID to use
    next_id: AtomicU32,
    /// Fixed-size pending responses (boxed to avoid large stack allocations)
    pending: Box<[PendingResponseSlot]>,
    /// Owning stream-handle `instance_id` for each slot (`0` = untagged/legacy).
    /// Written with `Release` between `SLOT_RESERVED` and `SLOT_WAITING`, so
    /// `cancel_instance` cancels only asks sent on a retiring connection
    /// without touching a surviving sibling's live asks on the shared tracker.
    slot_owners: Box<[AtomicU64]>,
}

impl std::fmt::Debug for CorrelationTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CorrelationTracker")
            .field("next_id", &self.next_id.load(Ordering::Relaxed))
            .finish()
    }
}

impl CorrelationTracker {
    #[inline]
    fn slot_index(correlation_id: u32) -> usize {
        (correlation_id as usize) & PENDING_RESPONSES_MASK
    }

    #[inline]
    fn try_take_ready(slot_ref: &PendingResponseSlot, correlation_id: u32) -> ReadyTake {
        Self::try_take_ready_before_release(slot_ref, correlation_id, || {})
    }

    #[inline]
    fn try_take_ready_before_release(
        slot_ref: &PendingResponseSlot,
        correlation_id: u32,
        before_slot_release: impl FnOnce(),
    ) -> ReadyTake {
        let expected_ready = pack_slot_state(correlation_id, SLOT_READY);
        match slot_ref.state.compare_exchange_packed(
            expected_ready,
            pack_slot_state(correlation_id, SLOT_WRITING),
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => {
                // SAFETY: Transitioning `(correlation_id, SLOT_READY)` ->
                // `(correlation_id, SLOT_WRITING)` with `AcqRel` establishes a
                // happens-before edge from `publish_outcome`'s `Release` store
                // and grants this reader exclusive access to `response` until
                // `PACKED_EMPTY` is stored with `Release` below.
                let outcome = unsafe { (*slot_ref.response.get()).assume_init_read() };
                before_slot_release();
                slot_ref.state.store_packed(PACKED_EMPTY, Ordering::Release);
                ReadyTake::Taken(outcome)
            }
            Err(actual) => {
                // R-10: a READY slot belonging to a different correlation id
                // means this waiter's slot was recycled. Never touch the
                // genuine owner's state; simply tell the stale waiter to stop.
                if unpack_state(actual) == SLOT_READY && unpack_id(actual) != correlation_id {
                    ReadyTake::ForeignReady
                } else {
                    ReadyTake::NotReady
                }
            }
        }
    }

    /// R-10 (lock-free): atomically verify ownership and register `waker` by
    /// transitioning `(correlation_id, SLOT_WAITING)` -> `(correlation_id,
    /// SLOT_REGISTERING)` in the packed `AtomicU64`. While in
    /// `SLOT_REGISTERING`, `allocate()` cannot recycle the slot and
    /// `complete`/`cancel`/`cancel_all` for this id wait for the brief
    /// nonblocking `AtomicWaker::register` to finish — so a stale waiter whose
    /// id was recycled can never touch or overwrite the current owner's waker.
    #[inline]
    fn register_if_owner(
        slot_ref: &PendingResponseSlot,
        waker: &std::task::Waker,
        correlation_id: u32,
    ) -> bool {
        loop {
            let current = slot_ref.state.load_packed(Ordering::Acquire);
            let state = unpack_state(current);
            let id = unpack_id(current);
            if state == SLOT_EMPTY || id != correlation_id {
                return false;
            }
            match state {
                SLOT_WAITING => {
                    if slot_ref
                        .state
                        .compare_exchange_packed(
                            current,
                            pack_slot_state(correlation_id, SLOT_REGISTERING),
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        let _restore = RestoreSlotState {
                            slot: slot_ref,
                            packed: current,
                        };
                        slot_ref.waker.register(waker);
                        return true;
                    }
                }
                SLOT_READY => {
                    // Our own outcome is already READY; the caller's immediate
                    // post-register `try_take_ready` will consume it.
                    return true;
                }
                SLOT_WRITING | SLOT_RESERVED | SLOT_REGISTERING => {
                    std::hint::spin_loop();
                }
                _ => return false,
            }
        }
    }

    fn new() -> Arc<Self> {
        debug_assert!(
            PENDING_RESPONSES_SIZE.is_power_of_two(),
            "PENDING_RESPONSES_SIZE must be power of two"
        );
        let mut pending = Vec::with_capacity(PENDING_RESPONSES_SIZE);
        pending.resize_with(PENDING_RESPONSES_SIZE, || PendingResponseSlot {
            state: PackedSlotState::empty(),
            response: UnsafeCell::new(MaybeUninit::uninit()),
            waker: AtomicWaker::new(),
        });
        let mut slot_owners = Vec::with_capacity(PENDING_RESPONSES_SIZE);
        slot_owners.resize_with(PENDING_RESPONSES_SIZE, || AtomicU64::new(0));
        Arc::new(Self {
            next_id: AtomicU32::new(1),
            pending: pending.into_boxed_slice(),
            slot_owners: slot_owners.into_boxed_slice(),
        })
    }

    /// Allocate a correlation ID and reserve the response slot.
    ///
    /// Returns a borrowed RAII [`SlotGuard`] which cancels the slot on drop
    /// unless [`SlotGuard::disarm`] is called. This is the cancellation-safe
    /// path: async callers can use `?` and rely on the guard to release the
    /// slot if the awaiter is dropped (e.g. by an outer
    /// `tokio::time::timeout` firing).
    ///
    /// Returns [`Err(NoFreeSlots)`](NoFreeSlots) when the entire ring is in
    /// a non-EMPTY state. Previously this method was an unbounded `loop {}`
    /// which monopolised single-threaded tokio runtimes when slots leaked
    /// (production incident 2026-05-09).
    ///
    /// The returned guard borrows from `self` rather than holding an Arc
    /// clone, so the success path adds zero atomic refcount traffic over
    /// the previous bare-`u16` API.
    #[cfg(test)]
    pub(crate) fn allocate(&self) -> std::result::Result<SlotGuard<'_>, NoFreeSlots> {
        self.allocate_for_instance(0)
    }

    /// Allocate a correlation ID tagged with the owning stream-handle
    /// `instance_id` (`0` = untagged/legacy). Allows superseded-connection
    /// teardown to cancel only asks written onto that dead socket while
    /// preserving live sibling asks sharing this `CorrelationTracker`.
    pub(crate) fn allocate_for_instance(
        &self,
        instance_id: u64,
    ) -> std::result::Result<SlotGuard<'_>, NoFreeSlots> {
        // Bounded sweep: at most one full pass over the ring. On the
        // overwhelmingly common uncontended hot path the loop exits on the
        // first iteration, so the bound adds one register-resident counter
        // dec+jne per iteration — under one cycle on modern x86, lost in
        // the noise of the existing fetch_add+CAS.
        for _ in 0..PENDING_RESPONSES_SIZE {
            let id = self.next_id.fetch_add(1, Ordering::Relaxed);
            if id == 0 {
                continue; // Skip 0 as it's reserved
            }

            let slot = Self::slot_index(id);
            let slot_ref = &self.pending[slot];
            // Claim the slot atomically via `(0, SLOT_EMPTY) -> (id, SLOT_RESERVED)`
            // so the new full 32-bit id is visible before waking any stale waker
            // and publishing `(id, SLOT_WAITING)`. No mutex is needed because
            // `register_if_owner` requires `(expected_id, SLOT_WAITING)`.
            if slot_ref
                .state
                .compare_exchange_packed(
                    PACKED_EMPTY,
                    pack_slot_state(id, SLOT_RESERVED),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                self.slot_owners[slot].store(instance_id, Ordering::Release);
                slot_ref.waker.wake();
                slot_ref
                    .state
                    .store_packed(pack_slot_state(id, SLOT_WAITING), Ordering::Release);
                #[cfg(feature = "trace-correlation")]
                trace!(
                    "CorrelationTracker: Allocated correlation_id {} in slot {}",
                    id, slot
                );
                return Ok(SlotGuard { tracker: self, id });
            }

            // Slot is occupied, try next ID. Gated behind the
            // `trace-correlation` feature: in production this fires once
            // per contended iteration and burned measurable cycles on the
            // tracing dispatcher's filter check even when the level was
            // disabled.
            #[cfg(feature = "trace-correlation")]
            trace!("CorrelationTracker: Slot {} occupied, trying next ID", slot);
        }
        Err(NoFreeSlots)
    }

    /// Claim exclusive `(correlation_id, SLOT_WRITING)` ownership for
    /// publishing a completion. Matching both `correlation_id` and
    /// `SLOT_WAITING` in a single 64-bit CAS guarantees an aliased late reply
    /// (`old_id % 8192 == cur_id % 8192`) NEVER transiently perturbs the
    /// current occupant's state (REMOTE-2 / REMOTE-4).
    fn claim_slot_for_completion(&self, correlation_id: u32) -> Option<&PendingResponseSlot> {
        let slot_ref = &self.pending[Self::slot_index(correlation_id)];
        let expected_waiting = pack_slot_state(correlation_id, SLOT_WAITING);
        let target_writing = pack_slot_state(correlation_id, SLOT_WRITING);
        loop {
            match slot_ref.state.compare_exchange_packed(
                expected_waiting,
                target_writing,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(slot_ref),
                Err(actual) => {
                    if unpack_id(actual) == correlation_id
                        && matches!(unpack_state(actual), SLOT_REGISTERING | SLOT_RESERVED)
                    {
                        std::hint::spin_loop();
                        continue;
                    }
                    return None;
                }
            }
        }
    }

    /// Publish a claimed slot's outcome as READY and wake its waiter.
    fn publish_outcome(
        slot_ref: &PendingResponseSlot,
        correlation_id: u32,
        outcome: CorrelationOutcome,
    ) {
        // SAFETY: Caller acquired exclusive `(correlation_id, SLOT_WRITING)`
        // ownership via `claim_slot_for_completion`; no reader, canceller, or
        // allocator may access `response` until `(correlation_id, SLOT_READY)`
        // is published with `Release` below.
        unsafe {
            (*slot_ref.response.get()).write(outcome);
        }
        slot_ref.state.store_packed(
            pack_slot_state(correlation_id, SLOT_READY),
            Ordering::Release,
        );
        slot_ref.waker.wake();
    }

    /// Complete a pending request with a response.
    ///
    /// Returns true when the response was consumed and published.
    #[cfg(test)]
    pub(crate) fn complete(
        &self,
        correlation_id: u32,
        response: &mut Option<crate::AlignedBytes>,
    ) -> bool {
        self.complete_attributed(correlation_id, response, None)
    }

    /// [`Self::complete`], additionally snapshotting `completed_by` -- the
    /// authenticated identity of the connection whose read context is
    /// completing this reply -- into the slot together with the payload.
    /// `None` publishes a plain, unattributed response.
    pub(crate) fn complete_attributed(
        &self,
        correlation_id: u32,
        response: &mut Option<crate::AlignedBytes>,
        completed_by: Option<&Arc<crate::PeerId>>,
    ) -> bool {
        let Some(slot_ref) = self.claim_slot_for_completion(correlation_id) else {
            return false;
        };
        let Some(response) = response.take() else {
            slot_ref.state.store_packed(PACKED_EMPTY, Ordering::Release);
            slot_ref.waker.wake();
            return false;
        };
        let outcome = match completed_by {
            Some(peer) => CorrelationOutcome::Attributed(response, Arc::clone(peer)),
            None => CorrelationOutcome::Response(response),
        };
        Self::publish_outcome(slot_ref, correlation_id, outcome);
        true
    }

    /// Complete a pending request with a NACK: the peer received the ask and
    /// explicitly declined or failed to answer it. Mirrors `complete`, so a
    /// waiter parked in `wait_for_response`/`wait_for_response_no_timeout`
    /// resolves immediately with `Err(GossipError::AskNacked(reason))`
    /// instead of hanging until its timeout fires.
    ///
    /// Returns true when the NACK was consumed and published.
    pub(crate) fn complete_nack(
        &self,
        correlation_id: u32,
        reason: crate::framing::AskNackReason,
    ) -> bool {
        let Some(slot_ref) = self.claim_slot_for_completion(correlation_id) else {
            return false;
        };
        Self::publish_outcome(slot_ref, correlation_id, CorrelationOutcome::Nack(reason));
        true
    }

    /// Cancel a pending request (used when send fails or guard drops).
    ///
    /// Uses packed `(correlation_id, state)` CAS so a stale cancel for an
    /// aliased recycled id never touches a successor occupant's state.
    pub(crate) fn cancel(&self, correlation_id: u32) {
        let slot = Self::slot_index(correlation_id);
        let slot_ref = &self.pending[slot];
        loop {
            let current = slot_ref.state.load_packed(Ordering::Acquire);
            let state = unpack_state(current);
            let id = unpack_id(current);
            if state == SLOT_EMPTY || id != correlation_id {
                return;
            }
            match state {
                SLOT_WAITING => {
                    if slot_ref
                        .state
                        .compare_exchange_packed(
                            current,
                            PACKED_EMPTY,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        slot_ref.waker.wake();
                        return;
                    }
                }
                SLOT_READY => {
                    if slot_ref
                        .state
                        .compare_exchange_packed(
                            current,
                            pack_slot_state(correlation_id, SLOT_WRITING),
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                    {
                        // SAFETY: `(correlation_id, SLOT_READY)` -> `(correlation_id,
                        // SLOT_WRITING)` with `AcqRel` grants exclusive ownership of
                        // the initialized `CorrelationOutcome` published with `Release`.
                        unsafe {
                            (*slot_ref.response.get()).assume_init_drop();
                        }
                        slot_ref.state.store_packed(PACKED_EMPTY, Ordering::Release);
                        slot_ref.waker.wake();
                        return;
                    }
                }
                SLOT_WRITING | SLOT_RESERVED | SLOT_REGISTERING => {
                    std::hint::spin_loop();
                }
                _ => return,
            }
        }
    }

    /// Cancel all pending requests owned by `instance_id` (used when a
    /// superseded connection is torn down while a sibling session remains live
    /// on this shared tracker). Untagged slots (`0`) and other instances' slots
    /// are left untouched.
    pub(crate) fn cancel_instance(&self, instance_id: u64) {
        if instance_id == 0 {
            return;
        }
        for (slot, slot_ref) in self.pending.iter().enumerate() {
            loop {
                let current = slot_ref.state.load_packed(Ordering::Acquire);
                let state = unpack_state(current);
                if state == SLOT_EMPTY {
                    break;
                }
                match state {
                    SLOT_WAITING => {
                        if self.slot_owners[slot].load(Ordering::Acquire) != instance_id {
                            break;
                        }
                        if slot_ref
                            .state
                            .compare_exchange_packed(
                                current,
                                PACKED_EMPTY,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .is_ok()
                        {
                            slot_ref.waker.wake();
                            break;
                        }
                    }
                    SLOT_READY => {
                        if self.slot_owners[slot].load(Ordering::Acquire) != instance_id {
                            break;
                        }
                        let id = unpack_id(current);
                        if slot_ref
                            .state
                            .compare_exchange_packed(
                                current,
                                pack_slot_state(id, SLOT_WRITING),
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .is_ok()
                        {
                            // SAFETY: `(id, SLOT_READY)` -> `(id, SLOT_WRITING)` with
                            // `AcqRel` grants exclusive ownership of `response` until
                            // `PACKED_EMPTY` is published with `Release` below.
                            unsafe {
                                (*slot_ref.response.get()).assume_init_drop();
                            }
                            slot_ref.state.store_packed(PACKED_EMPTY, Ordering::Release);
                            slot_ref.waker.wake();
                            break;
                        }
                    }
                    SLOT_WRITING | SLOT_RESERVED | SLOT_REGISTERING => {
                        // Fast skip if this busy slot doesn't belong to us once
                        // reserved/waiting is stable; otherwise retry briefly.
                        if state != SLOT_RESERVED
                            && self.slot_owners[slot].load(Ordering::Acquire) != instance_id
                        {
                            break;
                        }
                        std::hint::spin_loop();
                    }
                    _ => break,
                }
            }
        }
    }

    /// Cancel all pending requests (used when a connection drops).
    pub(crate) fn cancel_all(&self) {
        for slot_ref in self.pending.iter() {
            loop {
                let current = slot_ref.state.load_packed(Ordering::Acquire);
                let state = unpack_state(current);
                match state {
                    SLOT_WAITING => {
                        if slot_ref
                            .state
                            .compare_exchange_packed(
                                current,
                                PACKED_EMPTY,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .is_ok()
                        {
                            slot_ref.waker.wake();
                            break;
                        }
                    }
                    SLOT_READY => {
                        let id = unpack_id(current);
                        if slot_ref
                            .state
                            .compare_exchange_packed(
                                current,
                                pack_slot_state(id, SLOT_WRITING),
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            )
                            .is_ok()
                        {
                            // SAFETY: `(id, SLOT_READY)` -> `(id, SLOT_WRITING)` with
                            // `AcqRel` grants exclusive ownership of `response` until
                            // `PACKED_EMPTY` is published with `Release` below.
                            unsafe {
                                (*slot_ref.response.get()).assume_init_drop();
                            }
                            slot_ref.state.store_packed(PACKED_EMPTY, Ordering::Release);
                            slot_ref.waker.wake();
                            break;
                        }
                    }
                    SLOT_WRITING | SLOT_RESERVED | SLOT_REGISTERING => {
                        std::hint::spin_loop();
                    }
                    _ => break,
                }
            }
        }
    }

    async fn wait_for_response(
        &self,
        correlation_id: u32,
        timeout: Duration,
    ) -> Result<crate::AlignedBytes> {
        if timeout.is_zero() {
            self.cancel(correlation_id);
            return Err(crate::GossipError::Timeout);
        }
        let slot = Self::slot_index(correlation_id);
        let slot_ref = &self.pending[slot];

        let wait_fut = futures::future::poll_fn(|cx| {
            // If the slot was cancelled (e.g. connection dropped and cancel_all() ran),
            // return a concrete error instead of waiting forever.
            match Self::try_take_ready(slot_ref, correlation_id) {
                ReadyTake::Taken(outcome) => {
                    return std::task::Poll::Ready(outcome.into_result());
                }
                ReadyTake::ForeignReady => {
                    return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
                }
                ReadyTake::NotReady => {}
            }
            let packed = slot_ref.state.load_packed(Ordering::Acquire);
            if unpack_state(packed) == SLOT_EMPTY || unpack_id(packed) != correlation_id {
                return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
            }

            // R-10: lock-free ownership-checked waker registration.
            if !Self::register_if_owner(slot_ref, cx.waker(), correlation_id) {
                return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
            }

            match Self::try_take_ready(slot_ref, correlation_id) {
                ReadyTake::Taken(outcome) => {
                    return std::task::Poll::Ready(outcome.into_result());
                }
                ReadyTake::ForeignReady => {
                    return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
                }
                ReadyTake::NotReady => {}
            }
            let packed = slot_ref.state.load_packed(Ordering::Acquire);
            if unpack_state(packed) == SLOT_EMPTY || unpack_id(packed) != correlation_id {
                return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
            }

            std::task::Poll::Pending
        });

        match tokio::time::timeout(timeout, wait_fut).await {
            Ok(result) => result,
            Err(_) => {
                // Single packed CAS matching BOTH `correlation_id` AND
                // `SLOT_WAITING`: an aliased late arrival can never perturb
                // this transition, and if our exact id is transiently in
                // `SLOT_WRITING` (publication in progress), yield briefly until
                // it becomes `SLOT_READY` or `SLOT_EMPTY` — never hanging in
                // `wait_for_response_no_timeout` and never leaking our slot.
                let expected_waiting = pack_slot_state(correlation_id, SLOT_WAITING);
                let mut spins = 0u32;
                loop {
                    match slot_ref.state.compare_exchange_packed(
                        expected_waiting,
                        PACKED_EMPTY,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Err(crate::GossipError::Timeout),
                        Err(actual) => {
                            let state = unpack_state(actual);
                            let id = unpack_id(actual);
                            if state == SLOT_EMPTY || id != correlation_id {
                                return Err(crate::GossipError::ConnectionDropped);
                            }
                            match state {
                                SLOT_READY => {
                                    match Self::try_take_ready(slot_ref, correlation_id) {
                                        ReadyTake::Taken(outcome) => return outcome.into_result(),
                                        ReadyTake::ForeignReady => {
                                            return Err(crate::GossipError::ConnectionDropped);
                                        }
                                        ReadyTake::NotReady => continue,
                                    }
                                }
                                SLOT_WRITING | SLOT_RESERVED | SLOT_REGISTERING => {
                                    if spins < 64 {
                                        spins += 1;
                                        std::hint::spin_loop();
                                    } else {
                                        tokio::task::yield_now().await;
                                    }
                                }
                                SLOT_WAITING => continue,
                                _ => return Err(crate::GossipError::Timeout),
                            }
                        }
                    }
                }
            }
        }
    }

    async fn wait_for_response_no_timeout(
        &self,
        correlation_id: u32,
    ) -> Result<crate::AlignedBytes> {
        self.wait_for_response_no_timeout_outcome(correlation_id)
            .await
            .and_then(CorrelationOutcome::into_result)
    }

    /// Wait for the slot's raw outcome (payload, attributed payload, or NACK)
    /// without converting it, so callers can choose how to interpret it.
    pub(crate) async fn wait_for_response_no_timeout_outcome(
        &self,
        correlation_id: u32,
    ) -> Result<CorrelationOutcome> {
        let slot = Self::slot_index(correlation_id);
        let slot_ref = &self.pending[slot];

        futures::future::poll_fn(|cx| {
            match Self::try_take_ready(slot_ref, correlation_id) {
                ReadyTake::Taken(outcome) => {
                    return std::task::Poll::Ready(Ok(outcome));
                }
                ReadyTake::ForeignReady => {
                    return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
                }
                ReadyTake::NotReady => {}
            }
            let packed = slot_ref.state.load_packed(Ordering::Acquire);
            if unpack_state(packed) == SLOT_EMPTY || unpack_id(packed) != correlation_id {
                return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
            }
            if !Self::register_if_owner(slot_ref, cx.waker(), correlation_id) {
                return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
            }
            match Self::try_take_ready(slot_ref, correlation_id) {
                ReadyTake::Taken(outcome) => {
                    return std::task::Poll::Ready(Ok(outcome));
                }
                ReadyTake::ForeignReady => {
                    return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
                }
                ReadyTake::NotReady => {}
            }
            let packed = slot_ref.state.load_packed(Ordering::Acquire);
            if unpack_state(packed) == SLOT_EMPTY || unpack_id(packed) != correlation_id {
                return std::task::Poll::Ready(Err(crate::GossipError::ConnectionDropped));
            }
            std::task::Poll::Pending
        })
        .await
    }
}

/// Returned by [`CorrelationTracker::allocate`] when a full sweep over the
/// 8192-slot ring found no slot in `SLOT_EMPTY` state. Operators seeing
/// this in logs should treat it as evidence of an upstream slot leak —
/// the previous `loop {}` implementation silently spun the executor
/// instead of surfacing the condition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NoFreeSlots;

impl std::fmt::Display for NoFreeSlots {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "correlation tracker exhausted: all {PENDING_RESPONSES_SIZE} slots in use"
        )
    }
}

impl std::error::Error for NoFreeSlots {}

/// RAII guard for a correlation slot reservation.
///
/// Holds a shared borrow of the tracker (no Arc clone) and a single 32-bit
/// id. On drop the slot is cancelled — this is what closes the production
/// leak where a future awaiting [`CorrelationTracker::wait_for_response`]
/// could be cancelled mid-await (outer `tokio::time::timeout`, `select!`
/// arm losing) without restoring slot state.
///
/// Call [`SlotGuard::disarm`] on the success path to consume the guard
/// without running the cancellation Drop. The disarm path uses
/// `mem::forget`, so the success path adds zero atomic ops over the
/// previous bare-id API.
#[must_use = "dropping a SlotGuard cancels the slot; call .disarm() on success"]
pub(crate) struct SlotGuard<'a> {
    tracker: &'a CorrelationTracker,
    id: u32,
}

impl<'a> SlotGuard<'a> {
    #[inline(always)]
    pub(crate) fn id(&self) -> u32 {
        self.id
    }

    /// Consume the guard without running the cancellation Drop. Use this
    /// after the consumer has moved the slot out of `SLOT_WAITING`
    /// (i.e. on the success path of `wait_for_response`).
    #[inline(always)]
    pub(crate) fn disarm(self) -> u32 {
        let id = self.id;
        std::mem::forget(self);
        id
    }
}

impl Drop for SlotGuard<'_> {
    // `#[cold]` + `#[inline(never)]` keep the cancel path out of the hot
    // icache — Drop only runs on the cancellation path, never on success.
    #[cold]
    #[inline(never)]
    fn drop(&mut self) {
        self.tracker.cancel(self.id);
    }
}

impl std::fmt::Debug for SlotGuard<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SlotGuard").field("id", &self.id).finish()
    }
}

#[cfg(test)]
mod correlation_tests {
    use std::sync::Arc;

    use super::*;

    /// Unwrap a `ReadyTake::Taken` holding a real response, panicking
    /// otherwise (test helper).
    fn expect_taken(take: ReadyTake, msg: &str) -> crate::AlignedBytes {
        match take {
            ReadyTake::Taken(CorrelationOutcome::Response(response))
            | ReadyTake::Taken(CorrelationOutcome::Attributed(response, _)) => response,
            ReadyTake::Taken(CorrelationOutcome::Nack(reason)) => {
                panic!("{msg}: slot held a NACK ({reason}), not a response")
            }
            ReadyTake::NotReady => panic!("{msg}: slot was not READY (NotReady)"),
            ReadyTake::ForeignReady => panic!("{msg}: slot held a foreign id (ForeignReady)"),
        }
    }

    /// A NACK must reach the waiter as an immediate typed error, not a
    /// timeout: `complete_nack` publishes the slot exactly like `complete`
    /// does for a real payload, but `wait_for_response` translates it into
    /// `Err(GossipError::AskNacked(reason))` instead of `Ok(bytes)`.
    #[tokio::test]
    async fn complete_nack_delivers_a_typed_error_instead_of_a_timeout() {
        let tracker = CorrelationTracker::new();
        let guard = tracker.allocate().expect("slot should allocate");
        let id = guard.id();

        assert!(tracker.complete_nack(id, crate::framing::AskNackReason::UnknownActor));

        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            tracker.wait_for_response_no_timeout(id),
        )
        .await
        .expect("a NACK must resolve immediately, not hang until the timeout fires");

        assert!(
            matches!(
                outcome,
                Err(crate::GossipError::AskNacked(
                    crate::framing::AskNackReason::UnknownActor
                ))
            ),
            "expected an immediate typed NACK error, got {outcome:?}"
        );
    }

    #[test]
    fn dropping_guard_after_a_raced_response_releases_the_slot() {
        let tracker = CorrelationTracker::new();
        let guard = tracker.allocate().expect("slot should allocate");
        let id = guard.id();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut response = Some(crate::AlignedBytes::from_pooled_slice(b"reply", pool));
        assert!(tracker.complete(id, &mut response));
        assert!(response.is_none());

        drop(guard);
        let slot = CorrelationTracker::slot_index(id);
        assert_eq!(
            tracker.pending[slot].state.load(Ordering::Acquire),
            SLOT_EMPTY,
            "error-path guard drop must clear a raced ready response"
        );
    }

    #[test]
    fn correlation_ids_do_not_repeat_at_the_u16_boundary() {
        let tracker = CorrelationTracker::new();
        tracker
            .next_id
            .store(u32::from(u16::MAX), Ordering::Relaxed);

        let last_u16 = tracker.allocate().expect("u16::MAX should allocate");
        assert_eq!(last_u16.id(), u32::from(u16::MAX));
        drop(last_u16);

        let after_boundary = tracker.allocate().expect("next id should allocate");
        assert!(
            after_boundary.id() > u32::from(u16::MAX),
            "a correlation id must never repeat after the old 16-bit space is exhausted"
        );
    }

    #[test]
    fn stale_cancel_for_an_aliased_id_must_not_evict_a_waiting_request() {
        let tracker = CorrelationTracker::new();
        let guard = tracker.allocate().expect("slot should allocate");
        let id = guard.id();

        // `id` and `id + 8192` alias to the same slot index. A stale cancel
        // for the recycled aliased id must be a no-op for the *different*
        // request currently occupying the slot.
        tracker.cancel(id + PENDING_RESPONSES_SIZE as u32);

        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut response = Some(crate::AlignedBytes::from_pooled_slice(b"reply", pool));
        assert!(
            tracker.complete(id, &mut response),
            "a stale cancel for an aliased correlation id evicted a waiting request"
        );

        // Drain the ready response so drop(guard) sees a clean slot.
        let slot_ref = &tracker.pending[CorrelationTracker::slot_index(id)];
        let taken = CorrelationTracker::try_take_ready(slot_ref, id);
        assert_eq!(expect_taken(taken, "ready response").as_ref(), b"reply");
        guard.disarm();
    }

    #[test]
    fn stale_cancel_for_an_aliased_id_must_not_drop_a_ready_response() {
        let tracker = CorrelationTracker::new();
        let guard = tracker.allocate().expect("slot should allocate");
        let id = guard.id();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut response = Some(crate::AlignedBytes::from_pooled_slice(b"reply", pool));
        assert!(tracker.complete(id, &mut response));

        // The slot is READY with `id`'s response stored; a stale cancel for
        // the aliased id must not drop it.
        tracker.cancel(id + PENDING_RESPONSES_SIZE as u32);

        let slot_ref = &tracker.pending[CorrelationTracker::slot_index(id)];
        let taken = CorrelationTracker::try_take_ready(slot_ref, id);
        assert_eq!(
            expect_taken(
                taken,
                "a stale cancel for an aliased correlation id dropped a ready response"
            )
            .as_ref(),
            b"reply"
        );
        guard.disarm();
    }

    #[test]
    fn ready_slot_remains_exclusively_owned_until_response_is_read() {
        let tracker = CorrelationTracker::new();
        let guard = tracker.allocate().expect("slot should allocate");
        let id = guard.id();
        let slot = CorrelationTracker::slot_index(id);
        let slot_ref = &tracker.pending[slot];
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut response = Some(crate::AlignedBytes::from_pooled_slice(b"reply", pool));
        assert!(tracker.complete(id, &mut response));

        let taken = CorrelationTracker::try_take_ready_before_release(slot_ref, id, || {
            assert_eq!(
                slot_ref.state.load(Ordering::Acquire),
                SLOT_WRITING,
                "the slot must not be reusable while its response is being read"
            );
        });

        assert_eq!(expect_taken(taken, "ready response").as_ref(), b"reply");
        assert_eq!(slot_ref.state.load(Ordering::Acquire), SLOT_EMPTY);
        guard.disarm();
    }

    /// R-10: a stale waiter whose aliased id maps to a slot READY with a
    /// *different* request's response must NOT steal it (the #130 fix covered
    /// `complete`/`cancel`; the waiter-side `try_take_ready` did not verify the
    /// id). `id` and `id + 8192` share a slot index.
    #[test]
    fn qa_r10_stale_waiter_cannot_steal_a_recycled_slot_response() {
        let tracker = CorrelationTracker::new();
        let guard = tracker.allocate().expect("slot should allocate");
        let id = guard.id();
        let slot = CorrelationTracker::slot_index(id);
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut response = Some(crate::AlignedBytes::from_pooled_slice(b"reply", pool));
        assert!(tracker.complete(id, &mut response));

        let stale_id = id + PENDING_RESPONSES_SIZE as u32;
        assert_eq!(CorrelationTracker::slot_index(stale_id), slot);
        let slot_ref = &tracker.pending[slot];
        assert!(
            matches!(
                CorrelationTracker::try_take_ready(slot_ref, stale_id),
                ReadyTake::ForeignReady
            ),
            "stale waiter must not steal a recycled slot's response (R-10)"
        );
        // The genuine owner still receives it.
        assert_eq!(
            expect_taken(
                CorrelationTracker::try_take_ready(slot_ref, id),
                "genuine owner's response"
            )
            .as_ref(),
            b"reply"
        );
        guard.disarm();
    }

    /// R-10: a stale waiter on an aliased slot must terminate WITHOUT evicting
    /// the different request currently WAITING there. With the id check before
    /// waker registration, the stale waiter returns ConnectionDropped as soon as
    /// it observes the slot no longer holds its id (previously the timeout path
    /// did a bare WAITING -> EMPTY CAS with no id check).
    #[tokio::test]
    async fn qa_r10_stale_waiter_does_not_evict_an_aliased_waiter() {
        let tracker = CorrelationTracker::new();
        let guard = tracker.allocate().expect("slot should allocate");
        let id = guard.id();
        let slot = CorrelationTracker::slot_index(id);
        // Slot is WAITING for `id`; `id + 8192` aliases to the same slot.
        let stale_id = id + PENDING_RESPONSES_SIZE as u32;
        let outcome = tracker
            .wait_for_response(stale_id, std::time::Duration::from_millis(1))
            .await;
        assert!(
            matches!(outcome, Err(crate::GossipError::ConnectionDropped)),
            "stale waiter must terminate with ConnectionDropped, got {outcome:?}"
        );
        let slot_ref = &tracker.pending[slot];
        assert_eq!(
            slot_ref.state.load(Ordering::Acquire),
            SLOT_WAITING,
            "aliased WAITING entry must survive a stale waiter (R-10)"
        );
        assert_eq!(
            slot_ref.state.load_id(Ordering::Acquire),
            id,
            "the slot must still belong to id, not the stale waiter"
        );
        guard.disarm();
    }

    /// A `Waker` that counts wake() calls, so a test can observe *which*
    /// registered waker `complete()` actually woke.
    struct CountWaker(Arc<std::sync::atomic::AtomicUsize>);
    impl std::task::Wake for CountWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    fn count_waker() -> (std::task::Waker, Arc<std::sync::atomic::AtomicUsize>) {
        let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let waker: std::task::Waker = Arc::new(CountWaker(counter.clone())).into();
        (waker, counter)
    }

    /// R-10 (waker-ownership race, fail-first): after a slot is recycled from
    /// X to Y and Y registers its waker, a stale X attempting to register MUST
    /// NOT overwrite Y's waker. `complete(Y)` must wake Y (not X), so Y
    /// receives its reply. Pre-fix (bare `register` with no id gate) X overwrote
    /// Y's waker and `complete(Y)` woke X while Y hung -- proven RED by reverting
    /// `register_if_owner` to a bare register (X's counter fires, Y's does not).
    #[test]
    fn qa_r10_stale_waiter_cannot_overwrite_the_owners_waker() {
        let tracker = CorrelationTracker::new();
        // 1. Allocate X in slot S, then recycle S to Y (cancel X, force the
        //    next allocation to alias to S, allocate Y).
        let guard_x = tracker.allocate().expect("slot should allocate");
        let id_x = guard_x.id();
        let slot = CorrelationTracker::slot_index(id_x);
        drop(guard_x); // cancel(X): S -> EMPTY
        tracker
            .next_id
            .store(id_x + PENDING_RESPONSES_SIZE as u32, Ordering::Release);
        let guard_y = tracker.allocate().expect("Y should re-claim slot S");
        let id_y = guard_y.id();
        assert_eq!(
            CorrelationTracker::slot_index(id_y),
            slot,
            "Y must alias to S"
        );
        assert_ne!(id_x, id_y);

        let slot_ref = &tracker.pending[slot];
        // 2. Y registers its waker.
        let (waker_y, y_wakes) = count_waker();
        assert!(
            CorrelationTracker::register_if_owner(slot_ref, &waker_y, id_y),
            "Y (the current owner) must register"
        );
        // 3. Stale X attempts to register on the same slot.
        let (waker_x, x_wakes) = count_waker();
        assert!(
            !CorrelationTracker::register_if_owner(slot_ref, &waker_x, id_x),
            "stale X must be refused registration after recycle (R-10)"
        );
        // 4. complete(Y) must wake Y, never X.
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut response = Some(crate::AlignedBytes::from_pooled_slice(b"for-Y", pool));
        assert!(tracker.complete(id_y, &mut response));
        assert_eq!(
            y_wakes.load(Ordering::SeqCst),
            1,
            "complete(Y) must wake Y's waker"
        );
        assert_eq!(
            x_wakes.load(Ordering::SeqCst),
            0,
            "X's waker must not have been registered (no overwrite)"
        );
        // 5. Y receives its reply.
        assert_eq!(
            expect_taken(
                CorrelationTracker::try_take_ready(slot_ref, id_y),
                "Y's reply"
            )
            .as_ref(),
            b"for-Y"
        );
        guard_y.disarm();
    }

    /// R-10 (liveness, no-timeout path): the genuine owner on the no-timeout
    /// path (`handle.rs::ask_direct_no_timeout`) must still receive its reply
    /// promptly after a recycle -- it must not hang because a stale waiter
    /// overwrote its waker. Watchdog-bounded.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn qa_r10_owner_receives_reply_on_no_timeout_path_after_recycle() {
        let tracker = Arc::new(CorrelationTracker::new());
        let guard_x = tracker.allocate().expect("slot should allocate");
        let id_x = guard_x.id();
        let slot = CorrelationTracker::slot_index(id_x);
        drop(guard_x); // recycle: S -> EMPTY
        tracker
            .next_id
            .store(id_x + PENDING_RESPONSES_SIZE as u32, Ordering::Release);
        let guard_y = tracker.allocate().expect("Y should re-claim slot S");
        let id_y = guard_y.id();
        assert_eq!(CorrelationTracker::slot_index(id_y), slot);

        // Y waits with NO timeout.
        let tracker_for_wait = tracker.clone();
        let y_wait =
            tokio::spawn(async move { tracker_for_wait.wait_for_response_no_timeout(id_y).await });
        // Let Y register its waker.
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        // A stale X attempts to register on the same slot -- refused by the gate.
        let (stale_waker, _) = count_waker();
        assert!(!CorrelationTracker::register_if_owner(
            &tracker.pending[slot],
            &stale_waker,
            id_x
        ));

        // complete(Y) wakes Y (not the stale X).
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut response = Some(crate::AlignedBytes::from_pooled_slice(b"for-Y", pool));
        assert!(tracker.complete(id_y, &mut response));

        // Y must receive its reply promptly -- the no-timeout path must not hang.
        let reply = tokio::time::timeout(std::time::Duration::from_secs(2), y_wait)
            .await
            .expect("Y's no-timeout wait must not hang (R-10)")
            .expect("Y's task joined");
        assert_eq!(reply.unwrap().as_ref(), b"for-Y");
        guard_y.disarm();
    }

    #[test]
    fn cancel_all_must_keep_slot_exclusive_until_payload_drop_finishes() {
        use std::sync::Barrier;

        #[repr(align(16))]
        struct BlockOnDrop {
            bytes: [u8; 16],
            entered: Arc<Barrier>,
            release: Arc<Barrier>,
        }
        impl AsRef<[u8]> for BlockOnDrop {
            fn as_ref(&self) -> &[u8] {
                &self.bytes
            }
        }
        impl Drop for BlockOnDrop {
            fn drop(&mut self) {
                self.entered.wait();
                self.release.wait();
            }
        }

        let tracker = CorrelationTracker::new();
        let id = tracker.allocate().unwrap().disarm();
        let entered = Arc::new(Barrier::new(2));
        let release = Arc::new(Barrier::new(2));
        let bytes = bytes::Bytes::from_owner(BlockOnDrop {
            bytes: [0; 16],
            entered: entered.clone(),
            release: release.clone(),
        });
        let mut response = Some(crate::AlignedBytes::from_bytes(bytes).unwrap());
        assert!(tracker.complete(id, &mut response));

        let cancel_tracker = tracker.clone();
        let cancel = std::thread::spawn(move || cancel_tracker.cancel_all());
        entered.wait();
        tracker
            .next_id
            .store(id + PENDING_RESPONSES_SIZE as u32, Ordering::Relaxed);
        let new_guard = tracker.allocate().unwrap();
        let reused =
            CorrelationTracker::slot_index(new_guard.id()) == CorrelationTracker::slot_index(id);
        release.wait();
        cancel.join().unwrap();
        drop(new_guard);
        assert!(
            !reused,
            "cancel_all published EMPTY before dropping the old payload"
        );
    }

    /// REMOTE-5 (fail-first): dropping a `CorrelationTracker` while a slot is
    /// still `SLOT_READY` must drop the stored `CorrelationOutcome` (both its
    /// `AlignedBytes` payload and its attributed `Arc<PeerId>`), never leak it.
    #[test]
    fn qa_remote5_pending_response_slot_drop_frees_ready_outcome() {
        use std::sync::atomic::AtomicUsize;

        struct DropCountedPayload {
            bytes: [u8; 32],
            drops: Arc<AtomicUsize>,
        }
        impl AsRef<[u8]> for DropCountedPayload {
            fn as_ref(&self) -> &[u8] {
                let offset = self.bytes.as_ptr().align_offset(16);
                &self.bytes[offset..offset + 16]
            }
        }
        impl Drop for DropCountedPayload {
            fn drop(&mut self) {
                self.drops.fetch_add(1, Ordering::SeqCst);
            }
        }

        let drops = Arc::new(AtomicUsize::new(0));
        let peer_id = Arc::new(crate::KeyPair::new_for_testing("corr-drop-peer").peer_id());
        let tracker = CorrelationTracker::new();
        let id = tracker.allocate().expect("slot should allocate").disarm();
        let payload = bytes::Bytes::from_owner(DropCountedPayload {
            bytes: [7u8; 32],
            drops: Arc::clone(&drops),
        });
        let mut response = Some(crate::AlignedBytes::from_bytes(payload).unwrap());
        assert!(tracker.complete_attributed(id, &mut response, Some(&peer_id)));
        assert!(response.is_none());
        assert_eq!(drops.load(Ordering::SeqCst), 0);
        assert_eq!(Arc::strong_count(&peer_id), 2);

        drop(tracker);
        assert_eq!(
            drops.load(Ordering::SeqCst),
            1,
            "dropping CorrelationTracker must drop READY AlignedBytes payload (REMOTE-5)"
        );
        assert_eq!(
            Arc::strong_count(&peer_id),
            1,
            "dropping CorrelationTracker must release READY Arc<PeerId> (REMOTE-5)"
        );
    }

    /// REMOTE-2 / REMOTE-4: concurrent aliased `complete(old_id)` / `cancel(old_id)`
    /// arriving while `wait_for_response(cur_id, timeout)` times out must never
    /// cause `wait_for_response` to hang forever or leak `cur_id`'s slot.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn qa_remote2_aliased_late_reply_never_causes_timeout_hang_or_slot_leak() {
        use std::sync::atomic::AtomicBool;

        let tracker = CorrelationTracker::new();
        let guard = tracker.allocate().expect("slot should allocate");
        let cur_id = guard.id();
        let slot = CorrelationTracker::slot_index(cur_id);
        guard.disarm();
        let aliased_id = cur_id + PENDING_RESPONSES_SIZE as u32;
        assert_eq!(CorrelationTracker::slot_index(aliased_id), slot);

        let stop = Arc::new(AtomicBool::new(false));
        let hammer_tracker = Arc::clone(&tracker);
        let hammer_stop = Arc::clone(&stop);
        let hammer = std::thread::spawn(move || {
            while !hammer_stop.load(Ordering::Relaxed) {
                let _ = hammer_tracker
                    .complete_nack(aliased_id, crate::framing::AskNackReason::HandlerError);
                hammer_tracker.cancel(aliased_id);
            }
        });

        let mut id = cur_id;
        for round in 0..40 {
            if round > 0 {
                tracker.next_id.store(cur_id, Ordering::Release);
                id = tracker
                    .allocate()
                    .expect("slot must have been freed by prior timeout")
                    .disarm();
                assert_eq!(id, cur_id);
            }
            let res = tokio::time::timeout(
                std::time::Duration::from_secs(2),
                tracker.wait_for_response(id, std::time::Duration::from_millis(1)),
            )
            .await
            .expect("wait_for_response must not hang when racing aliased completions (REMOTE-2)");
            assert!(
                matches!(res, Err(crate::GossipError::Timeout)),
                "expected Timeout, got {res:?}"
            );
            assert_eq!(
                tracker.pending[slot].state.load(Ordering::Acquire),
                SLOT_EMPTY,
                "timed-out slot must be EMPTY, never leaked (round {round}, REMOTE-2)"
            );
        }

        stop.store(true, Ordering::Relaxed);
        hammer.join().unwrap();
    }

    #[test]
    fn cancel_instance_cancels_only_matching_instance_and_preserves_sibling_and_untagged() {
        let tracker = CorrelationTracker::new();
        let untagged = tracker.allocate().expect("untagged slot");
        let dead_a = tracker.allocate_for_instance(101).expect("dead A slot");
        let dead_a2 = tracker.allocate_for_instance(101).expect("dead A2 slot");
        let live_b = tracker.allocate_for_instance(202).expect("live B slot");

        let s_untagged = CorrelationTracker::slot_index(untagged.id());
        let s_a = CorrelationTracker::slot_index(dead_a.id());
        let s_a2 = CorrelationTracker::slot_index(dead_a2.id());
        let s_b = CorrelationTracker::slot_index(live_b.id());

        tracker.cancel_instance(0);
        assert_eq!(tracker.pending[s_untagged].state.load(Ordering::Acquire), SLOT_WAITING);
        assert_eq!(tracker.pending[s_a].state.load(Ordering::Acquire), SLOT_WAITING);

        tracker.cancel_instance(101);
        assert_eq!(tracker.pending[s_a].state.load(Ordering::Acquire), SLOT_EMPTY);
        assert_eq!(tracker.pending[s_a2].state.load(Ordering::Acquire), SLOT_EMPTY);
        assert_eq!(tracker.pending[s_b].state.load(Ordering::Acquire), SLOT_WAITING);
        assert_eq!(tracker.pending[s_untagged].state.load(Ordering::Acquire), SLOT_WAITING);

        untagged.disarm();
        dead_a.disarm();
        dead_a2.disarm();
        live_b.disarm();
    }
}
