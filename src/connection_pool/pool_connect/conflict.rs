#[cfg(test)]
type FallbackAdoptionHook = Arc<dyn Fn(&Arc<LockFreeConnection>) + Send + Sync + 'static>;

#[cfg(test)]
static FALLBACK_ADOPTION_HOOK: OnceLock<std::sync::Mutex<Option<FallbackAdoptionHook>>> =
    OnceLock::new();

#[cfg(test)]
static FALLBACK_ADOPTION_TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[cfg(test)]
/// Serializes tests that share the process-global adoption hook. The guard is
/// held across `.await`s, so it is an async mutex (never poisoned).
pub(crate) async fn lock_fallback_adoption_test() -> tokio::sync::MutexGuard<'static, ()> {
    FALLBACK_ADOPTION_TEST_LOCK.lock().await
}

#[cfg(test)]
pub(crate) fn set_fallback_adoption_hook(hook: Option<FallbackAdoptionHook>) {
    *FALLBACK_ADOPTION_HOOK
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("fallback adoption hook mutex poisoned") = hook;
}

#[cfg(test)]
fn record_fallback_adoption_capture(connection: &Arc<LockFreeConnection>) {
    let hook = FALLBACK_ADOPTION_HOOK
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("fallback adoption hook mutex poisoned")
        .clone();
    if let Some(hook) = hook {
        hook(connection);
    }
}

#[cfg(test)]
type AddressRouteRetireHook =
    Arc<dyn Fn(SocketAddr, &Arc<LockFreeConnection>) + Send + Sync + 'static>;

#[cfg(test)]
static ADDRESS_ROUTE_RETIRE_HOOK: OnceLock<std::sync::Mutex<Option<AddressRouteRetireHook>>> =
    OnceLock::new();

#[cfg(test)]
pub(crate) fn set_address_route_retire_hook(hook: Option<AddressRouteRetireHook>) {
    *ADDRESS_ROUTE_RETIRE_HOOK
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("address route retire hook mutex poisoned") = hook;
}

#[cfg(test)]
fn record_address_route_retire_gap(addr: SocketAddr, retired: &Arc<LockFreeConnection>) {
    let hook = ADDRESS_ROUTE_RETIRE_HOOK
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("address route retire hook mutex poisoned")
        .clone();
    if let Some(hook) = hook {
        hook(addr, retired);
    }
}

/// Outcome of a connection keep/drop/dedup conflict for a single peer identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[must_use = "a connection conflict decision must be acted on explicitly by the \
              caller (accept/replace/reject/evict) — silently discarding it and \
              falling back to ad hoc (often address-keyed) logic is exactly the \
              regression this chokepoint exists to prevent"]
pub(crate) enum ConnectionConflictDecision {
    /// No live rival (none exists, or the existing entry is stale/dead) and the
    /// incoming candidate is identity-preferred — take incoming as the session.
    AcceptIncoming,
    /// A live rival exists but either the tie-break prefers the incoming
    /// candidate's direction, or both use the preferred direction and the
    /// incoming candidate has the newer authenticated session epoch. Evict
    /// the rival and take incoming as the session.
    ReplaceExisting,
    /// A live rival exists and either the incoming direction is not preferred,
    /// or both candidates use the preferred direction but the incumbent has
    /// the newer authenticated session epoch. Keep the rival, reject incoming.
    RejectIncoming,
    /// The existing entry is stale/dead *and* the incoming candidate is not
    /// identity-preferred either — evict the stale entry, but do not accept
    /// incoming as the session either (neither survives as "the" session).
    EvictStaleRejectIncoming,
}

/// Socket-level decision authority for connection keep/drop/dedup/replace
/// outcomes within one authenticated process incarnation. Production call
/// sites route through [`resolve_authenticated_connection_conflict`], which
/// first rejects a different live boot and delegates same-boot sockets here.
///
/// Direction remains *purely* identity-derived: `keep_existing` /
/// `keep_incoming` are the results of
/// [`GossipRegistry::should_keep_connection`], a pure function of verified
/// peer NodeId ordering plus connection direction. Within that single valid
/// direction, `incoming_session_is_newer` orders two fully authenticated
/// physical sessions from the same process by their local, monotonic
/// stream-instance epoch. That makes ordinary simultaneous-open races
/// deterministic without treating another live process as a newer socket.
///
/// There is deliberately **no `SocketAddr` parameter** — this is enforced
/// structurally (at the type/
/// signature level, not by a runtime check): a keep/drop/dedup outcome can
/// never be a function of where a peer happens to be dialing from, only of
/// its cryptographic identity, direction, and authenticated session epoch. A
/// changed socket address is handled as
/// reindex-only metadata (see [`ConnectionPool::reindex_connection_addr`]) and
/// never reaches this function. This structural absence — no caller can even
/// attempt to pass an address in — is the invariant that prevents the
/// address-keyed teardown that caused the single-node-restart reconnect
/// thrash. The `#[must_use]` on [`ConnectionConflictDecision`] is a second,
/// compiler-enforced guard: a call site cannot silently ignore the decision
/// and fall back to inline address-conditioned logic.
///
/// `resolve_connection_conflict_matches_all_routed_call_sites`
/// (`src/connection_pool/tests/mod.rs`) pins the exact (existing_usable,
/// keep_existing, keep_incoming) → decision contract each routed call site
/// below relies on, so a future change to this function's logic that breaks
/// any one site's assumption fails loudly there, not silently at runtime.
///
/// ## Routed call sites
///
/// - **Outbound finalize** (`ConnectionPool::finalize_new_outbound_connection`,
///   `pool_connect.rs` — the publish-gate call, see `resolve_connection_conflict(...)`
///   a few hundred lines below): a freshly-dialed outbound socket already
///   exists; `keep_incoming = should_keep_connection(peer, true)`.
/// - **Inbound accept** (`handle_incoming_connection_tls`, `src/handle.rs`,
///   the `keep_connection` block once `pool.get_connection_by_peer_id` returns
///   `Some`): a freshly-accepted inbound socket already exists;
///   `keep_incoming = should_keep_connection(peer, false)`. The "no existing
///   connection at all" fast path is intentionally **not** routed through
///   this function (see exception below).
/// - **Outbound top-of-dial, stale-rival branch** (`ConnectionPool::connect_via_stream`,
///   `src/connection_pool/transport_stream.rs`, the `!alive` arm): the
///   existing entry is dead; `keep_incoming = should_keep_connection(peer, true)`
///   (the same value the caller reuses immediately afterward for its
///   preferred-inbound-wait decision).
///
/// ## Explicitly-justified exceptions (not routed)
///
/// - **Outbound top-of-dial, alive-rival branch** (same function, the `alive`
///   arm): this decides "is the connection I already hold still the
///   tie-break-correct one to keep" — a genuinely **one-input** question
///   (`keep_existing` alone), asked *before* any concrete incoming candidate
///   exists (the actual TCP/TLS dial for a replacement has not even started
///   yet at this point in the code; whether to dial at all, or instead wait
///   for a preferred inbound, is a *separate* decision made further down via
///   `keep_outbound_dial`). Feeding that same `keep_outbound_dial` value into
///   this function as a synthetic `keep_incoming` would be dishonest: it can
///   legitimately be `false` (this side is the higher-NodeId side, which
///   never wants to keep an outbound) while the live existing outbound must
///   *still* be evicted as wrong-direction regardless of that fact — this
///   function's `!existing_usable`-adjacent formula (`!keep_existing &&
///   keep_incoming ⇒ Replace`) would then wrongly return `RejectIncoming`
///   (reuse) instead of `ReplaceExisting` (evict). Synthesizing a `true` to
///   force the correct branch would misrepresent `should_keep_connection`'s
///   real output at that call site, defeating the "purely identity-derived
///   inputs" contract this function exists to guarantee. The correct rule
///   there really is the strict one-input reduction `if keep_existing { keep
///   } else { evict }`, which this function cannot express without either a
///   third parameter carrying the existing connection's own direction
///   (over-generalizing a chokepoint whose entire value is a small, auditable
///   surface) or a dishonest second input. It remains a direct
///   `should_keep_connection` call, cross-referenced in a code comment at the
///   call site back to this doc section.
pub(crate) fn resolve_connection_conflict(
    existing_usable: bool,
    keep_existing: bool,
    keep_incoming: bool,
    incoming_session_is_newer: bool,
) -> ConnectionConflictDecision {
    if !existing_usable {
        return if keep_incoming {
            ConnectionConflictDecision::AcceptIncoming
        } else {
            ConnectionConflictDecision::EvictStaleRejectIncoming
        };
    }
    if keep_incoming && (!keep_existing || incoming_session_is_newer) {
        return ConnectionConflictDecision::ReplaceExisting;
    }
    // Covers "the incoming direction is not preferred", "the incumbent has
    // the newer same-direction session epoch", and the equal/degenerate
    // inputs. In all three cases the live rival survives.
    ConnectionConflictDecision::RejectIncoming
}

/// Boot-aware admission wrapper around the socket-level tie-break.
///
/// Stream epochs are only comparable inside one running process. A later
/// stream from another process that reused the same long-lived PeerId is a
/// configuration conflict, not evidence of a restart, while the incumbent
/// stream remains live.
pub(crate) fn resolve_authenticated_connection_conflict(
    existing: &Arc<LockFreeConnection>,
    incoming: &Arc<LockFreeConnection>,
    keep_existing: bool,
    keep_incoming: bool,
    incoming_session_is_newer: bool,
) -> ConnectionConflictDecision {
    if existing.has_live_stream()
        && matches!(
            (existing.remote_boot_id, incoming.remote_boot_id),
            (Some(existing_boot), Some(incoming_boot)) if existing_boot != incoming_boot
        )
    {
        return ConnectionConflictDecision::RejectIncoming;
    }
    resolve_connection_conflict(
        existing.has_live_stream(),
        keep_existing,
        keep_incoming,
        incoming_session_is_newer,
    )
}

pub(crate) fn has_conflicting_remote_boot(
    existing: &Arc<LockFreeConnection>,
    incoming: &Arc<LockFreeConnection>,
) -> bool {
    existing.has_live_stream()
        && matches!(
            (existing.remote_boot_id, incoming.remote_boot_id),
            (Some(existing_boot), Some(incoming_boot)) if existing_boot != incoming_boot
        )
}

/// Bounded liveness probe timeout when resolving a `remote_boot_id` conflict
/// between an incumbent connection and a newly authenticated connection for
/// the same `PeerId`.
pub(crate) const INCUMBENT_LIVENESS_PROBE_TIMEOUT: std::time::Duration =
    std::time::Duration::from_millis(500);

/// Actively probe whether `existing` is still genuinely live and responsive on
/// the wire when a different `remote_boot_id` connects with the same `PeerId`.
///
/// Sends an idempotent `FullSync` probe on `existing` (which every live
/// `icanact-remote` peer immediately answers with `FullSyncResponse` on that
/// same connection) and waits up to [`INCUMBENT_LIVENESS_PROBE_TIMEOUT`] for
/// inbound wire activity or stream exit. Returns `false` if `existing` is
/// closed, fails the write, or stays silent (e.g., half-open socket after a
/// peer crash/restart), allowing the restarted peer to supersede it cleanly.
pub(crate) async fn probe_incumbent_connection_liveness(
    registry: &Arc<GossipRegistry>,
    existing: &Arc<LockFreeConnection>,
) -> bool {
    if !existing.has_live_stream() {
        return false;
    }
    let Some(stream_handle) = existing.stream_handle.as_ref() else {
        return false;
    };
    let before_activity = stream_handle.inbound_activity_counter();

    let (local_actors, known_actors, sequence) = {
        let (local_actors, known_actors) = registry.snapshot_actor_pairs();
        let gossip_state = registry.gossip_state.lock().await;
        (local_actors, known_actors, gossip_state.gossip_sequence)
    };
    let probe_msg = crate::registry::RegistryMessage::FullSync {
        local_actors,
        known_actors,
        sender_peer_id: registry.peer_id.clone(),
        sender_bind_addr: registry.advertised_bind_addr_for_wire(),
        sequence,
        wall_clock_time: crate::current_timestamp(),
        extensions: None,
    };
    let payloads = match registry.encode_outbound_gossip_for_inline_limit(&probe_msg) {
        Ok(payloads) => payloads,
        Err(err) => {
            debug!(
                addr = %existing.addr,
                error = %err,
                "failed to encode incumbent liveness probe; preserving incumbent"
            );
            return true;
        }
    };

    let deadline = tokio::time::Instant::now() + INCUMBENT_LIVENESS_PROBE_TIMEOUT;
    for payload in payloads {
        let Ok(header) = crate::framing::try_write_gossip_frame_prefix(payload.len()) else {
            return true;
        };
        let write_res = tokio::time::timeout_at(
            deadline,
            stream_handle.write_header_and_payload_control_inline(
                header,
                crate::framing::GOSSIP_FRAME_HEADER_LEN as u8,
                payload,
            ),
        )
        .await;
        match write_res {
            Ok(Ok(())) => {}
            Ok(Err(_)) | Err(_) => return false,
        }
    }

    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    stream_handle
        .wait_for_inbound_activity_since(before_activity, remaining)
        .await
}

/// Compare the local authenticated-session epochs of two physical
/// connections. `LockFreeStreamHandle::instance_id` is process-global,
/// monotonic, and allocated once for each completed transport stream.
///
/// A missing stream handle is never evidence that a candidate is newer. Real
/// TLS candidates and live incumbents always have handles; the conservative
/// fallback keeps synthetic/incomplete connections from displacing a live
/// session.
pub(crate) fn incoming_session_is_newer(
    incoming: &Arc<LockFreeConnection>,
    existing: &Arc<LockFreeConnection>,
) -> bool {
    match (
        incoming
            .stream_handle
            .as_ref()
            .map(|handle| handle.instance_id()),
        existing
            .stream_handle
            .as_ref()
            .map(|handle| handle.instance_id()),
    ) {
        (Some(incoming_epoch), Some(existing_epoch)) => incoming_epoch > existing_epoch,
        _ => false,
    }
}

/// RAII guard for the window between a fresh outbound candidate being
/// published/counted and its identify gate (`LockFreeStreamHandle::mark_identified`)
/// being resolved one way or the other.
///
/// `finalize_new_outbound_connection` is itself awaited inside a
/// `tokio::time::timeout` at its only call site, so it can be cancelled out
/// from under it at any await point -- including while parked building or
/// sending the identify. Without this guard, a cancellation (or any early
/// return added later between publish/count and a successful identify)
/// would leave the candidate published and counted but never identified:
/// any `write_routed_actor_ask` caller parked in `wait_until_identified`
/// would then hang forever, since nothing would ever call `mark_identified`
/// or tear the candidate down.
///
/// [`Self::disarm`] on a clean, successful identify is the only way to
/// suppress the `Drop` cleanup; every other path -- an explicit early
/// return or the whole future being dropped by an external cancellation --
/// runs it, retiring the candidate exactly like a failed identify send
/// would.
struct IdentifyGateGuard<'a, T> {
    pool: &'a ConnectionPool<T>,
    addr: SocketAddr,
    connection: Arc<LockFreeConnection>,
    peer_id: Option<crate::PeerId>,
    armed: bool,
}

impl<'a, T> IdentifyGateGuard<'a, T> {
    fn new(
        pool: &'a ConnectionPool<T>,
        addr: SocketAddr,
        connection: Arc<LockFreeConnection>,
        peer_id: Option<crate::PeerId>,
    ) -> Self {
        Self {
            pool,
            addr,
            connection,
            peer_id,
            armed: true,
        }
    }

    /// The candidate identified successfully and is live -- nothing to
    /// unwind.
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl<'a, T> Drop for IdentifyGateGuard<'a, T> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(peer_id) = self.peer_id.as_ref() {
            // Re-derives whether this candidate is still the peer's current
            // connection via an atomic compare-and-clear, right now -- not
            // from any earlier decision-time snapshot, which a sibling
            // published while this candidate was still mid-flight would
            // have made stale. If a sibling HAS already superseded this
            // candidate, that sibling's own publish already retired this
            // candidate in full (aliases, counted instance, and a
            // correlation-tracker-aware abort via
            // `retire_displaced_expected`), so this call correctly declines
            // rather than duplicating that teardown or cancelling the
            // sibling's shared correlation tracker.
            self.pool
                .disconnect_connection_instance(peer_id, &self.connection);
        } else {
            // No `addr_to_peer_id`/peer-session entry was ever created for
            // an unidentified candidate; only the address index and its own
            // correlation tracker (never shared, since none was known) need
            // cleanup.
            let _ = self
                .pool
                .connections_by_addr
                .remove_if_sync(&self.addr, |v| Arc::ptr_eq(v, &self.connection));
            self.pool.release_counted_connection(&self.connection);
            self.connection.abort_tasks();
        }
    }
}

/// Clears a peer's outbound retry reservation if the dial future is dropped
/// before it reports an outcome. A caller such as ref-level self-healing may
/// bound a dial with `tokio::time::timeout`; without this guard, cancellation
/// leaves the one-second retry floor armed until it expires and strands every
/// subsequent repair attempt even though no socket is still in flight.
struct OutboundDialRetryGuard {
    session: Arc<PeerSession>,
    attempt: OutboundDialAttempt,
    armed: bool,
}

impl OutboundDialRetryGuard {
    fn new(session: Arc<PeerSession>, attempt: OutboundDialAttempt) -> Self {
        Self {
            session,
            attempt,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for OutboundDialRetryGuard {
    fn drop(&mut self) {
        if self.armed {
            self.session
                .outbound_dial_retry
                .record_neutral(self.attempt);
        }
    }
}

/// Top bit of [`ConnectionPool::publication_state`]: no new publication is
/// admitted. Set at the start of an orderly shutdown and by terminal close.
const PUBLICATION_CLOSED: u64 = 1 << 63;
/// Second bit: the final sweep has been requested, so whichever admitted
/// publication releases last must run it. Set only by terminal close, so an
/// orderly shutdown's graceful window is not cut short by a straddling
/// publisher.
const PUBLICATION_SWEEP: u64 = 1 << 62;
/// The remaining bits count outstanding [`PublicationPermit`]s.
const PUBLICATION_COUNT_MASK: u64 = PUBLICATION_SWEEP - 1;

/// Proof that a session publication was admitted before terminal close.
///
/// Held across the commit of an index/count write (never across user
/// callbacks). Admission and close contend on one atomic word, so every
/// publication is either refused (it observes `PUBLICATION_CLOSED`) or is
/// admitted before close and therefore covered by a sweep that starts after
/// the permit is released. The permit that releases last on a closed pool
/// runs that sweep itself, so close never blocks waiting for a publisher and
/// a parked publisher can never commit behind a completed sweep.
#[must_use = "a publication commits only while its permit is held"]
struct PublicationPermit<'a, T> {
    pool: &'a ConnectionPool<T>,
}

impl<T> Drop for PublicationPermit<'_, T> {
    fn drop(&mut self) {
        let previous = self.pool.publication_state.fetch_sub(1, Ordering::AcqRel);
        if previous & PUBLICATION_SWEEP != 0 && previous & PUBLICATION_COUNT_MASK == 1 {
            self.pool.sweep_terminal();
        }
    }
}
