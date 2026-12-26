impl<T> ConnectionPool<T> {
    /// Admit one session publication, or refuse it because the pool is
    /// terminally closed. This CAS is the publication side of the single
    /// ordering point with [`Self::close_terminal`].
    fn begin_publication(&self) -> Option<PublicationPermit<'_, T>> {
        let mut state = self.publication_state.load(Ordering::Acquire);
        loop {
            if state & PUBLICATION_CLOSED != 0 {
                return None;
            }
            match self.publication_state.compare_exchange_weak(
                state,
                state + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(PublicationPermit { pool: self }),
                Err(current) => state = current,
            }
        }
    }

    /// Whether terminal close has been requested. Informational (error
    /// classification only); never a substitute for [`Self::begin_publication`].
    pub(crate) fn is_terminally_closed(&self) -> bool {
        self.publication_state.load(Ordering::Acquire) & PUBLICATION_CLOSED != 0
    }

    /// Terminal close: refuse every later publication and sweep everything
    /// already published. Irreversible, idempotent and nonblocking; safe from
    /// owner `Drop`. Publications admitted before this call may still be
    /// mid-commit; the last of them sweeps again when it releases its permit.
    pub(crate) fn close_terminal(&self) {
        self.publication_state
            .fetch_or(PUBLICATION_CLOSED | PUBLICATION_SWEEP, Ordering::AcqRel);
        self.sweep_terminal();
    }

    /// First half of an orderly shutdown: refuse every later publication but
    /// leave existing sessions alone so they can close gracefully. The
    /// shutdown must finish with [`Self::close_terminal`].
    fn refuse_new_publications(&self) {
        self.publication_state
            .fetch_or(PUBLICATION_CLOSED, Ordering::AcqRel);
    }

    /// Sweep every index and release every outstanding count.
    fn sweep_terminal(&self) {
        self.close_all_connections();
        // Any marker still present belongs to an instance whose connection
        // was never indexed (or already left every index): nothing can
        // release it once the pool is closed, so release it here.
        let mut instances: Vec<u64> = Vec::new();
        self.counted_instances.iter_sync(|instance_id, _| {
            instances.push(*instance_id);
            true
        });
        for instance_id in instances {
            self.release_counted_instance(instance_id);
        }
    }

    pub fn new(max_connections: usize, connection_timeout: Duration) -> Self {
        Self::new_with_aligned_pool_size(
            max_connections,
            connection_timeout,
            crate::aligned::DEFAULT_ALIGNED_POOL_SIZE,
        )
    }

    pub fn new_with_aligned_pool_size(
        max_connections: usize,
        connection_timeout: Duration,
        aligned_pool_size: usize,
    ) -> Self {
        let pool = Self {
            connections_by_peer: SccHashMap::default(),
            addr_to_peer_id: SccHashMap::default(),
            peer_id_to_addr: SccHashMap::default(),
            connections_by_addr: SccHashMap::default(),
            peer_sessions: SccHashMap::default(),
            counted_instances: SccHashMap::default(),
            outbound_dial_gates: SccHashMap::default(),
            max_connections,
            connection_timeout,
            registry: ArcSwapWeak::new(std::sync::Weak::new()),
            aligned_bytes_pool: Arc::new(crate::AlignedBytesPool::new(
                aligned_pool_size.max(crate::aligned::DEFAULT_ALIGNED_POOL_SIZE),
            )),
            connection_counter: AtomicIsize::new(0),
            routing_revision: AtomicU64::new(0),
            publication_state: AtomicU64::new(0),
            outbound_tcp_dial_attempts: AtomicU64::new(0),
            routing_change_notify: Arc::new(Notify::new()),
            #[cfg(test)]
            preferred_connection_checks: AtomicU64::new(0),
            _marker: PhantomData,
        };

        // Log the pool's address for debugging
        debug!(
            "CONNECTION POOL: Created new pool at {:p}",
            &pool as *const _
        );
        pool
    }

    #[inline]
    /// Number of real outbound TCP dials this pool has started. Monotonic;
    /// a diagnostic for proving that a peer is (not) being dialed.
    pub fn outbound_tcp_dial_attempts(&self) -> u64 {
        self.outbound_tcp_dial_attempts.load(Ordering::Relaxed)
    }

    pub(crate) fn routing_revision(&self) -> u64 {
        self.routing_revision.load(Ordering::Acquire)
    }

    pub(crate) async fn wait_for_routing_change(&self, after: u64) -> u64 {
        loop {
            let notified = self.routing_change_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let current = self.routing_revision();
            if current != after {
                return current;
            }
            notified.await;
        }
    }

    #[inline]
    pub(crate) fn mark_routing_changed(&self) {
        self.routing_revision.fetch_add(1, Ordering::AcqRel);
        self.routing_change_notify.notify_waiters();
    }

    /// Set the registry reference for handling incoming messages
    pub fn set_registry(&self, registry: std::sync::Arc<GossipRegistry>) {
        self.registry.store(std::sync::Arc::downgrade(&registry));
    }

    fn handle_correlation(
        &self,
        addr: SocketAddr,
        conn: &Arc<LockFreeConnection>,
    ) -> Arc<CorrelationTracker> {
        if let Some(correlation) = conn.correlation.clone() {
            return correlation;
        }

        if let Some(peer_id) = conn.embedded_peer_id.as_ref() {
            return self.get_or_create_correlation_tracker(peer_id);
        }

        if let Some(peer_id) = self.addr_to_peer_id.read_sync(&addr, |_, v| v.clone()) {
            return self.get_or_create_correlation_tracker(&peer_id);
        }

        CorrelationTracker::new()
    }

    pub(crate) fn observed_handle_connection(
        &self,
        handle: &ConnectionHandle<T>,
    ) -> Option<Arc<LockFreeConnection>> {
        self.connections_by_addr
            .read_sync(&handle.addr, |_, target| {
                handle.matches_stream(target).then(|| Arc::clone(target))
            })
            .flatten()
    }

    /// Control-plane mutation only. Publications/removals of this peer's
    /// current slot share this guard; established connection lookup does not.
    pub(crate) fn with_current_session_control(
        &self,
        peer: &crate::PeerId,
        target: &Arc<LockFreeConnection>,
        apply: impl FnOnce(),
    ) -> bool {
        self.peer_sessions
            .read_sync(peer, |_, session| {
                let _guard = session
                    .control_mutation
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if session
                    .current_connection()
                    .is_some_and(|current| Arc::ptr_eq(&current, target))
                {
                    apply();
                    true
                } else {
                    false
                }
            })
            .unwrap_or(false)
    }

    fn make_connection_handle(
        &self,
        addr: SocketAddr,
        conn: &Arc<LockFreeConnection>,
    ) -> Option<ConnectionHandle<T>> {
        let correlation = self.handle_correlation(addr, conn);
        if let Some(stream_handle) = conn.stream_handle.as_ref() {
            if !conn.is_connected() || stream_handle.exit_flag.load(Ordering::Acquire) {
                return None;
            }
            return Some(
                ConnectionHandle::new_stream(
                    addr,
                    conn.direction,
                    stream_handle.clone(),
                    correlation,
                )
                .with_remote_boot_id(conn.remote_boot_id),
            );
        }

        None
    }

    fn reuse_published_connection(
        &self,
        session: &Arc<PeerSession>,
    ) -> Option<ConnectionHandle<T>> {
        let connection = session.current_connection()?;
        connection.update_last_used();
        self.make_connection_handle(connection.addr, &connection)
    }

    fn reuse_published_connection_after_retry_claim(
        &self,
        session: &Arc<PeerSession>,
        attempt: OutboundDialAttempt,
    ) -> Option<ConnectionHandle<T>> {
        let handle = self.reuse_published_connection(session)?;
        session.outbound_dial_retry.record_success(attempt);
        Some(handle)
    }

    fn disconnect_delivery_key(&self) -> usize {
        (self as *const Self) as usize
    }

    pub(crate) fn try_arm_disconnect_delivery(
        &self,
    ) -> Option<crate::connection_pool::DisconnectDeliveryClaim> {
        crate::connection_pool::try_arm_pool_disconnect_delivery(self.disconnect_delivery_key())
    }

    fn begin_disconnect_publication(&self) -> crate::connection_pool::DisconnectPublicationGuard {
        crate::connection_pool::begin_pool_disconnect_publication(self.disconnect_delivery_key())
    }

    fn max_idle_peer_sessions(&self) -> usize {
        self.max_connections.saturating_mul(2).clamp(64, 512)
    }

    fn get_or_create_peer_session(&self, peer_id: &crate::PeerId) -> Arc<PeerSession> {
        if let Some(session) = self
            .peer_sessions
            .read_sync(peer_id, |_, session| session.clone())
        {
            session.touch();
            return session;
        }
        let max_sessions = self.max_idle_peer_sessions();
        if self.peer_sessions.len() >= max_sessions {
            self.evict_excess_idle_peer_sessions(max_sessions.saturating_sub(1));
        }
        let session = self
            .peer_sessions
            .entry_sync(peer_id.clone())
            .or_insert_with(|| {
                debug!(
                    "CONNECTION POOL: Creating new peer session for peer {}",
                    peer_id
                );
                Arc::new(PeerSession::new())
            })
            .get()
            .clone();
        session.touch();
        session
    }

    pub(crate) fn peer_live_connection_slot(
        &self,
        peer_id: &crate::PeerId,
    ) -> Arc<ArcSwapOption<crate::RemoteConnection>> {
        self.get_or_create_peer_session(peer_id)
            .live_remote_connection_slot()
    }

    pub(crate) fn get_configured_peer_addr(&self, peer_id: &crate::PeerId) -> Option<SocketAddr> {
        self.peer_sessions
            .read_sync(peer_id, |_, session| session.configured_addr())
            .flatten()
            .or_else(|| self.peer_id_to_addr.read_sync(peer_id, |_, v| *v))
    }

    pub(crate) fn get_required_peer_addr(&self, peer_id: &crate::PeerId) -> Option<SocketAddr> {
        self.peer_sessions
            .read_sync(peer_id, |_, session| session.required_addr())
            .flatten()
    }

    fn set_session_route_addr(&self, peer_id: &crate::PeerId, addr: SocketAddr) {
        self.get_or_create_peer_session(peer_id)
            .set_configured_addr(addr);
        let _ = self.peer_id_to_addr.upsert_sync(peer_id.clone(), addr);
    }

    pub(crate) fn set_configured_peer_addr(&self, peer_id: &crate::PeerId, addr: SocketAddr) {
        let session = self.get_or_create_peer_session(peer_id);
        session.set_required_addr(addr);
        session.set_configured_addr(addr);
        session.mark_required_peer();
        let _ = self.peer_id_to_addr.upsert_sync(peer_id.clone(), addr);
    }

    pub(crate) fn set_discovered_peer_addr(&self, peer_id: &crate::PeerId, addr: SocketAddr) {
        // PEER_ID_REFACTOR §1.7 dial precedence: configured → learned →
        // advertised. A REQUIRED peer's operator-configured session route
        // must never be displaced by a learned hint (the hint may be stale
        // or NAT-only while the configured address is the routable target).
        // The hint is still recorded in the fallback index, which
        // `get_configured_peer_addr` only consults when no session route
        // is configured.
        if self.is_required_peer(peer_id) {
            let _ = self.peer_id_to_addr.upsert_sync(peer_id.clone(), addr);
            return;
        }
        self.set_session_route_addr(peer_id, addr);
    }

    /// Remove only the displaced identity's derived route for an address.
    /// Required/operator configuration is retained; verified ownership cannot
    /// be displaced by arbitration, while provisional learned state must not
    /// survive a verified takeover.
    pub(crate) fn retract_learned_idle_route(&self, peer_id: &crate::PeerId, addr: SocketAddr) {
        let _ = self
            .addr_to_peer_id
            .remove_if_sync(&addr, |current| current == peer_id);
        self.clear_displaced_peer_addr(peer_id, addr);
    }

    pub(crate) fn clear_displaced_peer_addr(&self, peer_id: &crate::PeerId, addr: SocketAddr) {
        if let Some(session) = self
            .peer_sessions
            .read_sync(peer_id, |_, session| session.clone())
        {
            session.clear_route_addr_if(addr);
        }
        let _ = self
            .peer_id_to_addr
            .remove_if_sync(peer_id, |mapped| *mapped == addr);

        let current = self
            .connections_by_peer
            .read_sync(peer_id, |_, connection| connection.clone());
        let _ = self
            .connections_by_addr
            .remove_if_sync(&addr, |connection| {
                connection.embedded_peer_id.as_ref() == Some(peer_id)
                    || current
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(connection, current))
            });
    }

    /// Publish an address-index entry under the same atomic gate used by
    /// disconnect notification entry. Address-only connections have no peer
    /// session to fence, so their `connections_by_addr` write is the
    /// publication linearization point: a notifier that already completed its
    /// final lookup must either enter first or be superseded before callback
    /// entry. Keep the optional identity row in this same gate when the
    /// caller has one; unresolved transports pass `None`.
    pub(crate) fn publish_address_index(
        &self,
        addr: SocketAddr,
        connection: Arc<LockFreeConnection>,
        peer_id: Option<&crate::PeerId>,
    ) -> bool {
        // Admission is the terminal-close ordering point; the permit outlives
        // the commit below and is released last.
        let Some(_permit) = self.begin_publication() else {
            return false;
        };
        let publication = self.begin_disconnect_publication();
        // The connection index comes first. Instance retirement removes the
        // identity route only while this address is still empty or still
        // holds the retired connection. A successor that is already indexed
        // therefore keeps the route it publishes immediately afterward.
        let _ = self.connections_by_addr.upsert_sync(addr, connection);
        if let Some(peer_id) = peer_id {
            let _ = self.addr_to_peer_id.upsert_sync(addr, peer_id.clone());
        }
        drop(publication);
        true
    }

    /// Evict `evicted_addr`'s `connections_by_addr` alias for `peer_id`,
    /// called synchronously from `RoutingPublisher::
    /// set_configured_peer_addr` when a same-command pin decision moves
    /// `peer_id`'s pin away from `evicted_addr` -- otherwise traffic to a
    /// different identity that later claims `evicted_addr` would be
    /// delivered over this peer's still-live connection.
    ///
    /// Removes the alias unconditionally, with no exception for
    /// `evicted_addr == connection.addr` (the connection's own dial
    /// target): the correct question is not "is this a transport-source
    /// entry" but "may an address-keyed lookup still reach this connection
    /// after the address changed hands" -- and once evicted, the same
    /// atomic owner transaction already released `peer_id`'s ownership of
    /// `evicted_addr` too, so the answer is always no. `peer_id`'s
    /// connection remains reachable through the identity-aware path
    /// (`connections_by_peer`, untouched here).
    pub(crate) fn evict_pin_alias(&self, peer_id: &crate::PeerId, evicted_addr: SocketAddr) {
        let current = self
            .connections_by_peer
            .read_sync(peer_id, |_, connection| connection.clone());
        let _ = self
            .connections_by_addr
            .remove_if_sync(&evicted_addr, |connection| {
                connection.embedded_peer_id.as_ref() == Some(peer_id)
                    || current
                        .as_ref()
                        .is_some_and(|current| Arc::ptr_eq(connection, current))
            });
    }

    pub(crate) fn is_required_peer(&self, peer_id: &crate::PeerId) -> bool {
        self.peer_sessions
            .read_sync(peer_id, |_, session| session.is_required_peer())
            .unwrap_or(false)
    }

    /// Every peer that has a configured (desired) address — i.e. the "required
    /// peers" the p2p configured-peer supervisor must keep a direct connection
    /// to. Read-only snapshot; generates no network traffic.
    pub(crate) fn list_configured_peers(&self) -> Vec<(crate::PeerId, SocketAddr)> {
        let mut out = Vec::new();
        self.peer_sessions.iter_sync(|peer_id, session| {
            if session.is_required_peer()
                && let Some(addr) = session.required_addr()
            {
                out.push((peer_id.clone(), addr));
            }
            true
        });
        out
    }

    /// Recover the physical stream owner for an identified failure before its
    /// address index is retired. The owner lets the registry retain exactly
    /// one completion marker only for the stream's actual lifetime; callers
    /// arriving after retirement use the reconciled tombstone fallback.
    pub(crate) fn failure_lifecycle_owner_for_instance(
        &self,
        instance_id: u64,
    ) -> Option<Arc<crate::registry::FailureLifecycleOwner>> {
        let mut owner = None;
        self.connections_by_addr.iter_sync(|_, connection| {
            if let Some(handle) = connection.stream_handle.as_ref()
                && handle.instance_id() == instance_id
            {
                owner = Some(handle.failure_lifecycle_owner());
                return false;
            }
            true
        });
        owner
    }

    fn connection_peer_id_matches_target(
        &self,
        peer_id: &crate::PeerId,
        connection: &LockFreeConnection,
        op: &str,
    ) -> bool {
        if let Some(authed) = connection.authenticated_peer_id.as_ref()
            && authed != peer_id
        {
            error!(
                target_peer_id = %peer_id,
                authenticated_peer_id = %authed,
                addr = %connection.addr,
                op,
                "CONNECTION POOL: Refusing to publish connection with mismatched authenticated PeerId"
            );
            return false;
        }
        if let Some(embedded) = connection.embedded_peer_id.as_ref()
            && embedded != peer_id
        {
            error!(
                target_peer_id = %peer_id,
                embedded_peer_id = %embedded,
                addr = %connection.addr,
                op,
                "CONNECTION POOL: Refusing to publish connection with mismatched embedded PeerId"
            );
            return false;
        }
        true
    }

    pub(crate) fn publish_current_peer_connection(
        &self,
        peer_id: &crate::PeerId,
        connection: Arc<LockFreeConnection>,
    ) -> bool {
        if !self.connection_peer_id_matches_target(
            peer_id,
            &connection,
            "publish_current_peer_connection",
        ) {
            return false;
        }
        let Some(permit) = self.begin_publication() else {
            return false;
        };
        // Linearize publication against a notifier that has passed its final
        // identity check. This is an atomic claim, not a mutex: a callback
        // already entering user code does not block synchronous re-entry.
        let publication = self.begin_disconnect_publication();
        let session = self.get_or_create_peer_session(peer_id);
        let stream_instance_id = connection
            .stream_handle
            .as_ref()
            .map(|handle| handle.instance_id());
        // Publish before releasing the peer's retry reservation. Otherwise a
        // concurrent caller can observe neither a current connection nor an
        // active retry floor and start a redundant socket attempt.
        session.set_current_connection(Some(connection.clone()));
        session.reset_ask_timeout_streak();
        session.outbound_dial_retry.record_published_connection();
        let _ = self
            .connections_by_peer
            .upsert_sync(peer_id.clone(), connection.clone());
        self.mark_routing_changed();
        // User lifecycle observers are arbitrary application code and run
        // after the session commit; publication itself never holds a mutex
        // across observer or callback code.
        drop(publication);
        drop(permit);
        info!(
            peer_id = %peer_id,
            addr = %connection.addr,
            direction = ?connection.direction,
            stream_instance_id = ?stream_instance_id,
            "transport_session_published"
        );
        crate::lifecycle::record_transport_event(
            crate::lifecycle::TransportLifecycleEvent::SessionPublished {
                peer: peer_id.clone(),
                addr: connection.addr,
                direction: match connection.direction {
                    ConnectionDirection::Inbound => crate::lifecycle::TransportDirection::Inbound,
                    ConnectionDirection::Outbound => crate::lifecycle::TransportDirection::Outbound,
                },
            },
        );
        true
    }

    /// Compare-and-publish counterpart to `publish_current_peer_connection`:
    /// install `connection` as the peer's current session iff the session
    /// slot still holds exactly `expected` — the snapshot a caller's
    /// tie-break decision was computed against — via
    /// `PeerSession::compare_and_set_current_connection`.
    ///
    /// On success this performs the identical side effects as
    /// `publish_current_peer_connection` (lifecycle event + logging +
    /// `connections_by_peer` mirror). On failure it performs NONE of them
    /// and returns whatever is actually installed now, so the caller can
    /// re-resolve its conflict decision against reality instead of
    /// clobbering a concurrently published rival (e.g. a preferred inbound
    /// that landed between the caller's snapshot and this call).
    pub(crate) fn compare_and_publish_peer_connection(
        &self,
        peer_id: &crate::PeerId,
        expected: Option<&Arc<LockFreeConnection>>,
        connection: Arc<LockFreeConnection>,
    ) -> std::result::Result<(), Option<Arc<LockFreeConnection>>> {
        if !self.connection_peer_id_matches_target(
            peer_id,
            &connection,
            "compare_and_publish_peer_connection",
        ) {
            return Err(None);
        }
        // A terminally closed pool installs nothing. `Err(None)` is the
        // existing "slot is empty, nothing to re-resolve against" outcome, so
        // every caller already rejects its own candidate.
        let Some(permit) = self.begin_publication() else {
            return Err(None);
        };
        // Claim the publication-vs-delivery linearization before mutating the
        // current-session slot. An armed stale callback either wins entry
        // before this CAS or is suppressed; no mutex is held across user code.
        let publication = self.begin_disconnect_publication();
        let session = self.get_or_create_peer_session(peer_id);
        if let Err(current) =
            session.compare_and_set_current_connection(expected, connection.clone())
        {
            // ACTOR_REM_2 R10: the CAS failed because the slot already holds
            // exactly THIS connection — it was published out of band (e.g.
            // `get_connection_by_peer_id`'s address fallback adopting this
            // connection while it was provisionally indexed at its addr, before
            // this finalize decided its fate). The publish is already done, so
            // report idempotent success instead of handing our OWN candidate
            // back to the caller as a "rival", which made outbound finalize
            // re-resolve and abort its own uncontested connection. We do NOT
            // retire `expected` here — we did not displace it, whoever installed
            // `connection` did. Keep the `connections_by_peer` mirror consistent
            // (a plain idempotent upsert).
            if current
                .as_ref()
                .is_some_and(|cur| Arc::ptr_eq(cur, &connection))
            {
                session.outbound_dial_retry.record_published_connection();
                let _ = self
                    .connections_by_peer
                    .upsert_sync(peer_id.clone(), connection);
                self.mark_routing_changed();
                return Ok(());
            }
            return Err(current);
        }

        session.reset_ask_timeout_streak();
        session.outbound_dial_retry.record_published_connection();

        let stream_instance_id = connection
            .stream_handle
            .as_ref()
            .map(|handle| handle.instance_id());
        let direction = match connection.direction {
            ConnectionDirection::Inbound => crate::lifecycle::TransportDirection::Inbound,
            ConnectionDirection::Outbound => crate::lifecycle::TransportDirection::Outbound,
        };
        let _ = self
            .connections_by_peer
            .upsert_sync(peer_id.clone(), connection.clone());
        self.mark_routing_changed();

        // The CAS above just displaced `expected` (if `Some`) from the
        // peer's current-connection slot in favor of `connection`. The
        // `ReplaceExisting` call sites (`evict_before_replace`) already
        // fully retire a live rival's address aliases + `counted_instances`
        // marker via `disconnect_connection_instance` BEFORE calling here,
        // and pass `expected = None` once that succeeds — so there is
        // nothing left for this to do for them, and if that eviction
        // instead DECLINED (the rival was already superseded by some other
        // concurrent publish), the CAS above cannot succeed against a
        // stale `Some(rival)` either, so this is never reached in that
        // case. The AcceptIncoming shape — a known stale/dead `expected`
        // that was never separately evicted first (e.g.
        // `finalize_new_outbound_connection`'s eager `existing_before`
        // rival, or the nested re-resolve retries' `Some(rival)`) — relies
        // on THIS CAS success being the one place that retires it: without
        // this, the old session survived being displaced from the peer
        // slot but kept its address aliases and its `connection_counter`
        // contribution forever outstanding (reviewer finding). Keying the
        // retire on "the CAS just displaced a known, non-`None` `expected`"
        // closes every such call site through this single primitive
        // instead of a fix scattered across each one, and can never
        // double-retire for the reasons above.
        if let Some(expected) = expected {
            self.retire_displaced_expected(expected, &connection);
        }
        // The commit and any displaced-instance cleanup are complete before
        // invoking the user lifecycle recorder; recorder callbacks may publish
        // or re-enter the pool because no publication mutex is held.
        drop(publication);
        drop(permit);
        info!(
            peer_id = %peer_id,
            addr = %connection.addr,
            direction = ?connection.direction,
            stream_instance_id = ?stream_instance_id,
            "transport_session_published"
        );
        crate::lifecycle::record_transport_event(
            crate::lifecycle::TransportLifecycleEvent::SessionPublished {
                peer: peer_id.clone(),
                addr: connection.addr,
                direction,
            },
        );
        Ok(())
    }

    /// After [`Self::compare_and_publish_peer_connection`] succeeds
    /// displacing a known, live `expected` from the peer session slot in
    /// favor of `winner`, fully retire `expected` BY IDENTITY: sweep every
    /// `connections_by_addr`/`addr_to_peer_id` alias that still points at
    /// `expected` (never `winner`, which this must never touch) and release
    /// `expected`'s `counted_instances` marker exactly once — mirroring what
    /// [`Self::disconnect_connection_instance`] already does for the
    /// `ReplaceExisting` path via [`Self::evict_before_replace`], for the
    /// AcceptIncoming shape where the caller never separately evicted
    /// `expected` first.
    ///
    /// The peer_sessions/`connections_by_peer` slot itself needs no cleanup
    /// here: the compare-and-publish that already succeeded is what
    /// overwrote both of those with `winner`, atomically. Only `expected`'s
    /// OWN address aliases and `connection_counter` contribution are left
    /// outstanding, which is exactly what this closes.
    fn retire_displaced_expected(
        &self,
        expected: &Arc<LockFreeConnection>,
        winner: &Arc<LockFreeConnection>,
    ) {
        debug_assert!(
            !Arc::ptr_eq(expected, winner),
            "retire_displaced_expected must never be asked to retire the connection it was just \
             asked to publish"
        );
        let mut alias_addrs: Vec<SocketAddr> = Vec::new();
        self.connections_by_addr.iter_sync(|addr, v| {
            if Arc::ptr_eq(v, expected) {
                alias_addrs.push(*addr);
            }
            true
        });
        let mut routing_changed = false;
        for addr in alias_addrs {
            let removed = self
                .connections_by_addr
                .remove_if_sync(&addr, |v| Arc::ptr_eq(v, expected))
                .is_some();
            if removed {
                routing_changed = true;
                self.clear_address_route_if_retired(addr, expected);
            }
        }
        self.release_counted_connection(expected);
        // `expected.correlation` is a SESSION-level
        // tracker shared BY POINTER across reconnect instances for this
        // peer. `winner` is already published as the peer's current session
        // at this point, so if it shares that exact tracker Arc with
        // `expected` (the common case — both went through
        // `get_or_create_correlation_tracker`/`add_connection_by_peer_id`
        // for the same peer), an unconditional `expected.abort_tasks()`
        // would `cancel_all()` the tracker `winner` is actively using,
        // spuriously failing the winner's in-flight asks. Only cancel the
        // shared tracker when `winner` does NOT depend on it.
        if expected.shares_correlation_tracker(winner) {
            expected.abort_tasks_keep_correlation();
        } else {
            expected.abort_tasks();
        }
        if routing_changed {
            self.mark_routing_changed();
        }
    }

    /// Evict `rival` for a `ReplaceExisting` decision, and return the
    /// correct `expected` snapshot the FOLLOW-UP compare-and-publish must
    /// use to enact that decision — never `Some(rival)` unconditionally.
    ///
    /// `disconnect_connection_instance` is itself a self-validating,
    /// idempotent CAS: it either finds `rival` still installed and
    /// atomically clears + tears it down (`true`), or finds it already
    /// superseded by a concurrent publish and declines untouched (`false`).
    /// That boolean tells the caller exactly what the peer session slot
    /// looks like right now, without a second read that could itself race:
    ///   - eviction succeeded: the slot is now provably `None` (we just
    ///     cleared it ourselves) — `expected` for the follow-up publish
    ///     must be `None`, never the stale `Some(rival)`, or the publish
    ///     would spuriously "lose" to a clear that was actually our own.
    ///   - eviction declined: `rival` was already superseded by whatever is
    ///     actually current now, so `rival` remains the honest `expected`
    ///     snapshot — the follow-up compare-and-publish will (correctly)
    ///     also fail to match it and report the REAL current occupant for
    ///     re-resolution, exactly like the `AcceptIncoming` arm's own CAS
    ///     loss.
    ///
    /// This is the single evict-then-choose-expected step shared by every
    /// `ReplaceExisting` call site (outbound-finalize's eager decision, its
    /// own nested re-resolve, and inbound-accept) so none of them can revert
    /// to the "evict, then unconditionally publish" shape that clobbers a
    /// concurrently published fresh session.
    fn evict_before_replace(
        &self,
        peer_id: &crate::PeerId,
        rival: &Arc<LockFreeConnection>,
    ) -> Option<Arc<LockFreeConnection>> {
        if self.disconnect_connection_instance(peer_id, rival) {
            None
        } else {
            Some(rival.clone())
        }
    }

    /// Enact an `AcceptIncoming` outbound-finalize decision via
    /// compare-and-publish against the exact snapshot (`expected`) the
    /// decision was computed from, re-resolving against reality if a
    /// concurrent publish beat this call to the peer session slot.
    ///
    /// See the module-level `finalize_new_outbound_connection` commentary
    /// on the `existing_before` snapshot for why the decision and the
    /// publish that enacts it can never be a single non-atomic step: a
    /// PREFERRED inbound can be published for this peer in the gap between
    /// that snapshot and this call, and this is the fallback outbound's own
    /// publish attempt — it must never unconditionally overwrite whatever a
    /// concurrent publish already installed.
    ///
    /// Returns `true` if `connection_arc` ended up published/kept as a
    /// session candidate the caller should finalize as a live handle
    /// (`AcceptIncoming`'s happy path, `AcceptIncoming`'s bounded retry
    /// against a stale rival, or `ReplaceExisting`), and `false` when the
    /// re-resolve concluded the candidate must be rejected
    /// (`RejectIncoming` / `EvictStaleRejectIncoming`). On `false` the
    /// candidate has NOT been unpublished here — that is address-keyed
    /// cleanup the caller performs via `unpublish_rejected_outbound_candidate`,
    /// identical to the eager-reject call sites in
    /// `finalize_new_outbound_connection`, so a `false` return must never be
    /// treated as "safe to finalize" the way the earlier version of this
    /// function silently was.
    #[must_use = "a `false` return means the candidate lost its re-resolved \
                  tie-break and the caller MUST unpublish it and reject the \
                  finalize, exactly like the eager RejectIncoming/\
                  EvictStaleRejectIncoming call sites — silently discarding \
                  this result reproduces the reviewer finding where a \
                  rejected outbound candidate stayed indexed/counted and was \
                  handed back as a live Ok handle"]
    fn publish_outbound_or_reresolve(
        &self,
        peer_id: &crate::PeerId,
        connection_arc: &Arc<LockFreeConnection>,
        expected: Option<&Arc<LockFreeConnection>>,
        registry_weak: &std::sync::Weak<GossipRegistry>,
    ) -> bool {
        crate::lifecycle::record_transport_event(
            crate::lifecycle::TransportLifecycleEvent::OutboundFinalizePublishAttempt {
                peer: peer_id.clone(),
                addr: connection_arc.addr,
            },
        );
        let Err(rival) =
            self.compare_and_publish_peer_connection(peer_id, expected, connection_arc.clone())
        else {
            return true;
        };
        let rival = match rival {
            Some(rival) => rival,
            None => {
                // The CAS failed but the slot is empty now too: a concurrent
                // CLEAR (not a publish) raced us. Retry once against the
                // now-empty slot — instrumented so a test can deterministically
                // pin a further concurrent publish into this exact retry gap.
                crate::lifecycle::record_transport_event(
                    crate::lifecycle::TransportLifecycleEvent::OutboundFinalizeClearRaceRetry {
                        peer: peer_id.clone(),
                        addr: connection_arc.addr,
                    },
                );
                match self.compare_and_publish_peer_connection(
                    peer_id,
                    None,
                    connection_arc.clone(),
                ) {
                    Ok(()) => return true,
                    Err(Some(retry_rival)) => retry_rival,
                    Err(None) => {
                        // A second concurrent CLEAR raced the retry itself.
                        // Nested races beyond this single bounded retry are
                        // out of scope, matching the tolerance already
                        // documented elsewhere in this function — reject
                        // rather than loop indefinitely. The candidate was
                        // never actually installed as the session, so it
                        // must never be finalized as one.
                        debug!(
                            peer_id = %peer_id,
                            "outbound finalize compare-and-publish retry also lost to a second \
                             concurrent clear; rejecting our own candidate rather than retrying \
                             indefinitely"
                        );
                        return false;
                    }
                }
            }
        };
        // A rival is actually installed now (e.g. a fresh preferred inbound
        // published concurrently, either in the original CAS window or in
        // the clear-race retry window above). Re-resolve the identical,
        // address-blind tie-break the caller already computed, this time
        // against reality.
        self.resolve_and_act_on_outbound_rival(peer_id, connection_arc, &rival, registry_weak)
    }

    /// Re-resolve the address-blind tie-break for `connection_arc` against an
    /// actually-installed `rival` and act on the outcome exactly like the
    /// eager decision arms in `finalize_new_outbound_connection` do. Shared
    /// by both `publish_outbound_or_reresolve` CAS-loss shapes: a rival
    /// observed directly by the primary compare-and-publish, and a rival
    /// observed only after its bounded clear-race retry.
    ///
    /// Entry point for a bounded total of ONE nested re-resolve beyond this
    /// call's own `AcceptIncoming` retry (see
    /// `resolve_and_act_on_outbound_rival_bounded`) — nested races beyond
    /// that are rejected rather than chased indefinitely.
    fn resolve_and_act_on_outbound_rival(
        &self,
        peer_id: &crate::PeerId,
        connection_arc: &Arc<LockFreeConnection>,
        rival: &Arc<LockFreeConnection>,
        registry_weak: &std::sync::Weak<GossipRegistry>,
    ) -> bool {
        self.resolve_and_act_on_outbound_rival_bounded(
            peer_id,
            connection_arc,
            rival,
            registry_weak,
            1,
        )
    }

    /// Implementation of `resolve_and_act_on_outbound_rival` with an explicit
    /// `nested_retries_remaining` budget. The `AcceptIncoming` arm's own
    /// retry against `rival` can itself lose to a THIRD session — another
    /// publish landing in the window between this re-resolved decision and
    /// the retry's compare-and-publish. That loss must never be silently
    /// treated as success (the reviewer finding this closes): on
    /// `Err(Some(new_rival))` this re-resolves once more against the new
    /// rival (consuming the budget), and on exhaustion — or on `Err(None)`'s
    /// own single empty-slot retry also failing — rejects the candidate
    /// (`false`) instead of looping. The bool contract from
    /// `resolve_and_act_on_outbound_rival` holds on every path: `true` only
    /// when `connection_arc` is actually installed as the peer's current
    /// session.
    fn resolve_and_act_on_outbound_rival_bounded(
        &self,
        peer_id: &crate::PeerId,
        connection_arc: &Arc<LockFreeConnection>,
        rival: &Arc<LockFreeConnection>,
        registry_weak: &std::sync::Weak<GossipRegistry>,
        nested_retries_remaining: u8,
    ) -> bool {
        let decision = registry_weak
            .upgrade()
            .map(|registry| {
                let keep_existing = registry.should_keep_connection(
                    peer_id,
                    rival.direction == ConnectionDirection::Outbound,
                );
                let keep_incoming = registry.should_keep_connection(peer_id, true);
                resolve_authenticated_connection_conflict(
                    rival,
                    connection_arc,
                    keep_existing,
                    keep_incoming,
                    // `rival` was observed only after our candidate lost a
                    // compare-and-publish against its original snapshot. Its
                    // later publication is the newer session-generation
                    // boundary, regardless of which physical stream object
                    // happened to be allocated first. Never let a stale
                    // snapshot clobber that concurrent publication.
                    false,
                )
            })
            .unwrap_or(ConnectionConflictDecision::RejectIncoming);
        match decision {
            ConnectionConflictDecision::AcceptIncoming => {
                // The rival is stale/dead by the time we re-resolved and our
                // outbound is still preferred — retry the compare-and-publish
                // against it. This retry's own result MUST be checked: a
                // further concurrent publish can land in this exact window
                // and make the retry itself lose, in which case our
                // candidate was never installed and must not be reported as
                // if it were.
                crate::lifecycle::record_transport_event(
                    crate::lifecycle::TransportLifecycleEvent::OutboundFinalizeAcceptIncomingRetryAttempt {
                        peer: peer_id.clone(),
                        addr: connection_arc.addr,
                    },
                );
                match self.compare_and_publish_peer_connection(
                    peer_id,
                    Some(rival),
                    connection_arc.clone(),
                ) {
                    Ok(()) => true,
                    Err(Some(new_rival)) => {
                        // A THIRD session was published into the retry's own
                        // window. Re-resolve once more against reality
                        // (bounded by `nested_retries_remaining`) rather than
                        // reporting the stale-rival retry as a success it
                        // never was.
                        if nested_retries_remaining == 0 {
                            debug!(
                                peer_id = %peer_id,
                                "outbound finalize AcceptIncoming retry lost to yet another \
                                 concurrently published rival and the bounded nested-re-resolve \
                                 budget is exhausted; rejecting our own candidate rather than \
                                 retrying indefinitely"
                            );
                            return false;
                        }
                        self.resolve_and_act_on_outbound_rival_bounded(
                            peer_id,
                            connection_arc,
                            &new_rival,
                            registry_weak,
                            nested_retries_remaining - 1,
                        )
                    }
                    Err(None) => {
                        // A concurrent CLEAR raced this retry. One bounded
                        // retry against the now-empty slot; if that also
                        // fails, reject rather than loop.
                        if nested_retries_remaining == 0 {
                            debug!(
                                peer_id = %peer_id,
                                "outbound finalize AcceptIncoming retry lost to a concurrent \
                                 clear and the bounded nested-re-resolve budget is exhausted; \
                                 rejecting our own candidate rather than retrying indefinitely"
                            );
                            return false;
                        }
                        match self.compare_and_publish_peer_connection(
                            peer_id,
                            None,
                            connection_arc.clone(),
                        ) {
                            Ok(()) => true,
                            Err(_) => {
                                debug!(
                                    peer_id = %peer_id,
                                    "outbound finalize AcceptIncoming retry's own empty-slot \
                                     retry also lost; rejecting our own candidate rather than \
                                     retrying indefinitely"
                                );
                                false
                            }
                        }
                    }
                }
            }
            ConnectionConflictDecision::ReplaceExisting => {
                // Same defect, one level deeper: the re-resolved decision
                // against the ACTUALLY-installed `rival` can itself be
                // `ReplaceExisting` (a live but non-preferred rival). Evict
                // it, then compare-and-publish against the correct `expected`
                // `evict_before_replace` derives from that eviction's own
                // outcome — never an unconditional publish — and, on a CAS
                // loss to yet another concurrently published session, bound
                // the re-resolve exactly like the `AcceptIncoming` arm above
                // rather than looping indefinitely.
                let expected = self.evict_before_replace(peer_id, rival);
                crate::lifecycle::record_transport_event(
                    crate::lifecycle::TransportLifecycleEvent::OutboundFinalizeReplaceExistingRetryAttempt {
                        peer: peer_id.clone(),
                        addr: connection_arc.addr,
                    },
                );
                match self.compare_and_publish_peer_connection(
                    peer_id,
                    expected.as_ref(),
                    connection_arc.clone(),
                ) {
                    Ok(()) => true,
                    Err(Some(new_rival)) => {
                        if nested_retries_remaining == 0 {
                            debug!(
                                peer_id = %peer_id,
                                "outbound finalize ReplaceExisting retry lost to yet another \
                                 concurrently published rival and the bounded nested-re-resolve \
                                 budget is exhausted; rejecting our own candidate rather than \
                                 retrying indefinitely"
                            );
                            return false;
                        }
                        self.resolve_and_act_on_outbound_rival_bounded(
                            peer_id,
                            connection_arc,
                            &new_rival,
                            registry_weak,
                            nested_retries_remaining - 1,
                        )
                    }
                    Err(None) => {
                        if nested_retries_remaining == 0 {
                            debug!(
                                peer_id = %peer_id,
                                "outbound finalize ReplaceExisting retry lost to a concurrent \
                                 clear and the bounded nested-re-resolve budget is exhausted; \
                                 rejecting our own candidate rather than retrying indefinitely"
                            );
                            return false;
                        }
                        match self.compare_and_publish_peer_connection(
                            peer_id,
                            None,
                            connection_arc.clone(),
                        ) {
                            Ok(()) => true,
                            Err(_) => {
                                debug!(
                                    peer_id = %peer_id,
                                    "outbound finalize ReplaceExisting retry's own empty-slot \
                                     retry also lost; rejecting our own candidate rather than \
                                     retrying indefinitely"
                                );
                                false
                            }
                        }
                    }
                }
            }
            ConnectionConflictDecision::EvictStaleRejectIncoming => {
                let _ = self.disconnect_connection_instance(peer_id, rival);
                debug!(
                    peer_id = %peer_id,
                    "outbound finalize compare-and-publish lost to a concurrently published \
                     rival; evicted the now-stale rival and rejecting our own candidate — \
                     it was not the tie-break-preferred direction either"
                );
                false
            }
            ConnectionConflictDecision::RejectIncoming => {
                debug!(
                    peer_id = %peer_id,
                    "outbound finalize compare-and-publish lost to a concurrently published, \
                     tie-break-preferred rival; rejecting our own candidate"
                );
                false
            }
        }
    }

    /// Finish indexing + counting a connection that has ALREADY been
    /// successfully installed as the peer's current session via
    /// `compare_and_publish_peer_connection` (directly, or through
    /// `publish_inbound_or_reresolve`/`publish_outbound_or_reresolve`) — the
    /// address-index / `connection_counter` side effects
    /// `add_connection_by_peer_id` otherwise bundles together with its own
    /// unconditional publish. Callers that route their publish through
    /// compare-and-publish call this exactly once, and only after that
    /// compare-and-publish actually succeeded — never for a candidate that
    /// lost its tie-break re-resolution, mirroring
    /// `finalize_new_outbound_connection`'s own non-reject-path counting.
    ///
    /// Owns ALL address-alias writes for an accepted inbound connection:
    /// both `peer_state_addr` (the peer's configured/advertised bind
    /// address) and, when it differs, the ephemeral TCP source address
    /// (`ephemeral_addr`) that `handle_response_message` looks connections
    /// up by. Callers must never index either address themselves outside
    /// this function — see the review finding this closes below.
    ///
    /// The compare-and-publish this follows only proves `connection` won the
    /// peer-session slot AT THAT INSTANT; a concurrent evict/supersede of
    /// this exact instance (e.g. another accept/finalize's
    /// `disconnect_connection_instance` or a further compare-and-publish)
    /// can land in the window between that CAS win and this call, or even
    /// between this function's own two alias writes. Any such eviction's own
    /// `connections_by_addr` alias-sweep only finds whichever of this
    /// candidate's aliases has been written so far — a candidate that used
    /// to write the ephemeral alias as a separate, unconditional step
    /// *outside* this function (the reviewer finding) would have that
    /// eviction's sweep clean up `peer_state_addr` while the not-yet-written
    /// ephemeral alias survives the sweep, then get durably (and stalely)
    /// written moments later regardless of the eviction. Folding both writes
    /// into this one function closes that: without a recheck here, the
    /// writes below would durably index and count an already-evicted,
    /// already-aborted connection under one or both aliases (a stale address
    /// alias plus a zombie `connection_counter` contribution).
    ///
    /// After performing ALL the writes, this therefore RE-VALIDATES that the
    /// peer session slot still holds exactly `connection` (`Arc::ptr_eq`).
    /// If it no longer does — evicted or superseded by something else in the
    /// window above — every write just performed is undone across BOTH
    /// addresses: every `connections_by_addr`/`addr_to_peer_id` alias that is
    /// still `connection`'s own (via `remove_connection_instance_by_id`'s
    /// identity-scoped compare-and-remove and full-map alias sweep, so a
    /// different, already-current instance's alias is never touched) is
    /// removed, the `connection_counter` contribution just marked above is
    /// released exactly once through the same `counted_instances` ownership
    /// table every other teardown path uses, and `connection`'s tasks are
    /// aborted. Returns `false` in that case so the caller treats this
    /// exactly like a re-resolved tie-break rejection: never indexed,
    /// counted, or reported as the accepted session. Returns `true` when
    /// `connection` is still genuinely the peer's current session after the
    /// writes, in which case they are all durable.
    #[must_use = "a `false` return means a concurrent evict raced this connection out of the \
                  peer session in the window before it was durably indexed, and this function \
                  has already undone all of its own writes (both addresses) — the caller MUST \
                  treat the candidate as rejected exactly like a re-resolved tie-break loss, \
                  never report it as the accepted session, and must NEVER separately index \
                  either address itself"]
    pub(crate) fn finish_indexing_accepted_connection(
        &self,
        peer_id: &crate::PeerId,
        peer_state_addr: SocketAddr,
        ephemeral_addr: Option<SocketAddr>,
        connection: &Arc<LockFreeConnection>,
    ) -> bool {
        crate::lifecycle::record_transport_event(
            crate::lifecycle::TransportLifecycleEvent::InboundAcceptIndexAttempt {
                peer: peer_id.clone(),
                addr: peer_state_addr,
            },
        );
        self.set_discovered_peer_addr(peer_id, peer_state_addr);
        // A refused step means terminal close won the ordering point: the
        // candidate is rejected below exactly like a concurrent supersede,
        // and the undo path retires only this candidate's own writes.
        let mut refused =
            !self.publish_address_index(peer_state_addr, connection.clone(), Some(peer_id));

        // Dedupe: the ephemeral TCP source address and the peer's
        // configured/advertised bind address are frequently identical
        // (direct dial, no NAT/reverse-proxy in between) — never write the
        // same address twice.
        let distinct_ephemeral = ephemeral_addr.filter(|addr| *addr != peer_state_addr);
        if let Some(ephemeral_addr) = distinct_ephemeral {
            crate::lifecycle::record_transport_event(
                crate::lifecycle::TransportLifecycleEvent::InboundAcceptEphemeralAliasAttempt {
                    peer: peer_id.clone(),
                    addr: ephemeral_addr,
                },
            );
            refused |=
                !self.publish_address_index(ephemeral_addr, connection.clone(), Some(peer_id));
        }

        // Paired, insert-gated: `count_in_new_instance` only bumps
        // `connection_counter` if it is the call that newly creates this
        // instance's `counted_instances` marker, so a concurrent teardown
        // racing anywhere around this call nets to the correct total
        // regardless of interleaving — see that function's own comment. A
        // connection with no stream handle is never counted at all (nothing
        // to mark it by), mirroring the `None` arm's cleanup below.
        let instance_id = connection.stream_handle.as_ref().map(|h| h.instance_id());
        if let Some(instance_id) = instance_id {
            refused |= !self.count_in_new_instance(instance_id);
        }

        let still_current = !refused
            && self
                .peer_sessions
                .read_sync(peer_id, |_, session| {
                    session
                        .current_connection()
                        .is_some_and(|current| Arc::ptr_eq(&current, connection))
                })
                .unwrap_or(false);
        if still_current {
            #[cfg(feature = "test-helpers")]
            if let Some(instance_id) = instance_id {
                crate::lifecycle::record_test_helper_event(|sequence| {
                    crate::lifecycle::TransportTestHelperEvent::PublicationCommitted {
                        peer: peer_id.clone(),
                        addr: peer_state_addr,
                        instance_id,
                        direction: crate::lifecycle::TransportDirection::Inbound,
                        sequence,
                    }
                });
            }
            return true;
        }

        debug!(
            peer_id = %peer_id,
            peer_state_addr = %peer_state_addr,
            ephemeral_addr = ?distinct_ephemeral,
            "finish_indexing_accepted_connection: a concurrent evict/supersede raced this \
             connection out of the peer session before it was durably indexed; undoing every \
             address alias and the counter contribution just written and rejecting the \
             candidate"
        );
        match instance_id {
            Some(instance_id) => {
                // Whichever alias a concurrent mid-window evict's own sweep
                // missed (it ran before this candidate had that alias
                // written yet) is still present under `connection`'s
                // identity; try both addresses in turn so
                // `remove_connection_instance_by_id`'s identity-scoped
                // removal plus its full-map alias sweep runs regardless of
                // which one survived, guaranteeing neither is left stale.
                let removed_via_peer_state_addr = self
                    .remove_connection_instance_by_id(peer_state_addr, instance_id)
                    .is_some();
                let removed_via_ephemeral_addr = !removed_via_peer_state_addr
                    && distinct_ephemeral.is_some_and(|ephemeral_addr| {
                        self.remove_connection_instance_by_id(ephemeral_addr, instance_id)
                            .is_some()
                    });
                if !removed_via_peer_state_addr && !removed_via_ephemeral_addr {
                    // Neither address-keyed removal found this instance
                    // still indexed at all — a concurrent teardown (e.g.
                    // `disconnect_connection_instance` racing in the window
                    // between the counter/marker pairing above and this
                    // revalidation) already swept both aliases itself. That
                    // teardown's own `release_counted_connection` call can
                    // only have run BEFORE `count_in_new_instance` inserted
                    // the marker above (this candidate's aliases were still
                    // present for it to find at all, which is only possible
                    // pre-insert — see `count_in_new_instance`'s own
                    // comment), so it found no marker and released nothing.
                    // Fall back to a direct, instance-identity-scoped release
                    // so the marker/counter pairing just established above is
                    // never left permanently orphaned — the same
                    // `release_displaced_connection_count` idiom
                    // `retire_lost_cas_matched_instance` and the IO-exit
                    // superseded-exit fallback use for this exact shape. Safe
                    // even if some OTHER path already released it (e.g. one
                    // that raced AFTER the insert): `counted_instances`
                    // removal is idempotent, so this is then a no-op.
                    self.release_displaced_connection_count(instance_id);
                }
            }
            None => {
                // No stream handle to identify an instance by — fall back to
                // a direct identity-scoped removal at every address this
                // call wrote. Never counted above either (no `instance_id`
                // to mark), so there is nothing to release.
                for addr in std::iter::once(peer_state_addr).chain(distinct_ephemeral) {
                    let removed = self
                        .connections_by_addr
                        .remove_if_sync(&addr, |v| Arc::ptr_eq(v, connection))
                        .is_some();
                    if removed {
                        self.clear_address_route_if_retired(addr, connection);
                    }
                }
                self.abort_retired_connection(connection, Some(peer_id));
            }
        }
        false
    }

    /// Inbound-accept counterpart of `publish_outbound_or_reresolve`: enact
    /// an `AcceptIncoming`/`ReplaceExisting` inbound-accept decision via
    /// compare-and-publish against the exact snapshot (`expected`) the
    /// decision was computed from, re-resolving against reality if a
    /// concurrent publish (outbound OR inbound) beat this call to the peer
    /// session slot. Closes the inbound-side counterpart of the
    /// outbound-finalize publish gap: `handle_incoming_connection_tls`'s
    /// `existing_conn` snapshot can be superseded by a concurrent
    /// accept/finalize between that snapshot and this call, and this
    /// candidate's own publish must never unconditionally overwrite
    /// whatever that concurrent publish already installed.
    ///
    /// Returns `true` if `connection_arc` ended up published/kept as the
    /// peer's current session, `false` when the re-resolve concluded the
    /// candidate must be rejected. On `false` the candidate has NOT been
    /// indexed by address or counted here — the caller must not do so
    /// either, mirroring the pre-existing `RejectIncoming`/
    /// `EvictStaleRejectIncoming` arms that never called
    /// `add_connection_by_peer_id` in the first place.
    #[must_use = "a `false` return means the candidate lost its re-resolved \
                  tie-break and must never be indexed by address, counted, or \
                  reported as the accepted session — silently discarding this \
                  result reproduces the reviewer finding where a displaced \
                  fresh session was clobbered by an unconditional publish"]
    pub(crate) fn publish_inbound_or_reresolve(
        &self,
        peer_id: &crate::PeerId,
        connection_arc: &Arc<LockFreeConnection>,
        expected: Option<&Arc<LockFreeConnection>>,
        registry_weak: &std::sync::Weak<GossipRegistry>,
    ) -> bool {
        crate::lifecycle::record_transport_event(
            crate::lifecycle::TransportLifecycleEvent::InboundAcceptPublishAttempt {
                peer: peer_id.clone(),
                addr: connection_arc.addr,
            },
        );
        let Err(rival) =
            self.compare_and_publish_peer_connection(peer_id, expected, connection_arc.clone())
        else {
            return true;
        };
        let rival = match rival {
            Some(rival) => rival,
            None => {
                // The CAS failed but the slot is empty now too: a concurrent
                // CLEAR (not a publish) raced us. One bounded retry against
                // the now-empty slot, instrumented so a test can
                // deterministically pin a further concurrent publish into
                // this exact retry gap.
                crate::lifecycle::record_transport_event(
                    crate::lifecycle::TransportLifecycleEvent::InboundAcceptClearRaceRetry {
                        peer: peer_id.clone(),
                        addr: connection_arc.addr,
                    },
                );
                match self.compare_and_publish_peer_connection(
                    peer_id,
                    None,
                    connection_arc.clone(),
                ) {
                    Ok(()) => return true,
                    Err(Some(retry_rival)) => retry_rival,
                    Err(None) => {
                        debug!(
                            peer_id = %peer_id,
                            "inbound accept compare-and-publish retry also lost to a second \
                             concurrent clear; rejecting our own candidate rather than retrying \
                             indefinitely"
                        );
                        return false;
                    }
                }
            }
        };
        self.resolve_and_act_on_inbound_rival(peer_id, connection_arc, &rival, registry_weak)
    }

    /// Re-resolve the address-blind tie-break for an inbound `connection_arc`
    /// against an actually-installed `rival` and act on the outcome exactly
    /// like `handle_incoming_connection_tls`'s eager decision arms do — the
    /// inbound counterpart of `resolve_and_act_on_outbound_rival`.
    fn resolve_and_act_on_inbound_rival(
        &self,
        peer_id: &crate::PeerId,
        connection_arc: &Arc<LockFreeConnection>,
        rival: &Arc<LockFreeConnection>,
        registry_weak: &std::sync::Weak<GossipRegistry>,
    ) -> bool {
        self.resolve_and_act_on_inbound_rival_bounded(
            peer_id,
            connection_arc,
            rival,
            registry_weak,
            1,
        )
    }

    /// Implementation of `resolve_and_act_on_inbound_rival` with an explicit
    /// `nested_retries_remaining` budget — the inbound counterpart of
    /// `resolve_and_act_on_outbound_rival_bounded`, bounding nested re-resolve
    /// retries identically so a chain of concurrent publishes is rejected
    /// rather than chased indefinitely.
    fn resolve_and_act_on_inbound_rival_bounded(
        &self,
        peer_id: &crate::PeerId,
        connection_arc: &Arc<LockFreeConnection>,
        rival: &Arc<LockFreeConnection>,
        registry_weak: &std::sync::Weak<GossipRegistry>,
        nested_retries_remaining: u8,
    ) -> bool {
        let decision = registry_weak
            .upgrade()
            .map(|registry| {
                let keep_existing = registry.should_keep_connection(
                    peer_id,
                    rival.direction == ConnectionDirection::Outbound,
                );
                // The candidate here is always the freshly-accepted INBOUND
                // connection — `is_outbound == false`, mirroring
                // `handle_incoming_connection_tls`'s own `keep_new_inbound`.
                let keep_incoming = registry.should_keep_connection(peer_id, false);
                resolve_authenticated_connection_conflict(
                    rival,
                    connection_arc,
                    keep_existing,
                    keep_incoming,
                    // Same publication-order rule as outbound finalize: a
                    // rival discovered only after this candidate lost its
                    // original CAS is the newer generation and must win over
                    // the stale candidate snapshot.
                    false,
                )
            })
            .unwrap_or(ConnectionConflictDecision::RejectIncoming);
        match decision {
            ConnectionConflictDecision::AcceptIncoming => {
                crate::lifecycle::record_transport_event(
                    crate::lifecycle::TransportLifecycleEvent::InboundAcceptAcceptIncomingRetryAttempt {
                        peer: peer_id.clone(),
                        addr: connection_arc.addr,
                    },
                );
                match self.compare_and_publish_peer_connection(
                    peer_id,
                    Some(rival),
                    connection_arc.clone(),
                ) {
                    Ok(()) => true,
                    Err(Some(new_rival)) => {
                        if nested_retries_remaining == 0 {
                            debug!(
                                peer_id = %peer_id,
                                "inbound accept AcceptIncoming retry lost to yet another \
                                 concurrently published rival and the bounded nested-re-resolve \
                                 budget is exhausted; rejecting our own candidate rather than \
                                 retrying indefinitely"
                            );
                            return false;
                        }
                        self.resolve_and_act_on_inbound_rival_bounded(
                            peer_id,
                            connection_arc,
                            &new_rival,
                            registry_weak,
                            nested_retries_remaining - 1,
                        )
                    }
                    Err(None) => {
                        if nested_retries_remaining == 0 {
                            debug!(
                                peer_id = %peer_id,
                                "inbound accept AcceptIncoming retry lost to a concurrent clear \
                                 and the bounded nested-re-resolve budget is exhausted; rejecting \
                                 our own candidate rather than retrying indefinitely"
                            );
                            return false;
                        }
                        match self.compare_and_publish_peer_connection(
                            peer_id,
                            None,
                            connection_arc.clone(),
                        ) {
                            Ok(()) => true,
                            Err(_) => {
                                debug!(
                                    peer_id = %peer_id,
                                    "inbound accept AcceptIncoming retry's own empty-slot retry \
                                     also lost; rejecting our own candidate rather than retrying \
                                     indefinitely"
                                );
                                false
                            }
                        }
                    }
                }
            }
            ConnectionConflictDecision::ReplaceExisting => {
                let expected = self.evict_before_replace(peer_id, rival);
                crate::lifecycle::record_transport_event(
                    crate::lifecycle::TransportLifecycleEvent::InboundAcceptReplaceExistingRetryAttempt {
                        peer: peer_id.clone(),
                        addr: connection_arc.addr,
                    },
                );
                match self.compare_and_publish_peer_connection(
                    peer_id,
                    expected.as_ref(),
                    connection_arc.clone(),
                ) {
                    Ok(()) => true,
                    Err(Some(new_rival)) => {
                        if nested_retries_remaining == 0 {
                            debug!(
                                peer_id = %peer_id,
                                "inbound accept ReplaceExisting retry lost to yet another \
                                 concurrently published rival and the bounded nested-re-resolve \
                                 budget is exhausted; rejecting our own candidate rather than \
                                 retrying indefinitely"
                            );
                            return false;
                        }
                        self.resolve_and_act_on_inbound_rival_bounded(
                            peer_id,
                            connection_arc,
                            &new_rival,
                            registry_weak,
                            nested_retries_remaining - 1,
                        )
                    }
                    Err(None) => {
                        if nested_retries_remaining == 0 {
                            debug!(
                                peer_id = %peer_id,
                                "inbound accept ReplaceExisting retry lost to a concurrent clear \
                                 and the bounded nested-re-resolve budget is exhausted; rejecting \
                                 our own candidate rather than retrying indefinitely"
                            );
                            return false;
                        }
                        match self.compare_and_publish_peer_connection(
                            peer_id,
                            None,
                            connection_arc.clone(),
                        ) {
                            Ok(()) => true,
                            Err(_) => {
                                debug!(
                                    peer_id = %peer_id,
                                    "inbound accept ReplaceExisting retry's own empty-slot retry \
                                     also lost; rejecting our own candidate rather than retrying \
                                     indefinitely"
                                );
                                false
                            }
                        }
                    }
                }
            }
            ConnectionConflictDecision::EvictStaleRejectIncoming => {
                let _ = self.disconnect_connection_instance(peer_id, rival);
                debug!(
                    peer_id = %peer_id,
                    "inbound accept compare-and-publish lost to a concurrently published rival; \
                     evicted the now-stale rival and rejecting our own candidate — it was not \
                     the tie-break-preferred direction either"
                );
                false
            }
            ConnectionConflictDecision::RejectIncoming => {
                debug!(
                    peer_id = %peer_id,
                    "inbound accept compare-and-publish lost to a concurrently published, \
                     tie-break-preferred rival; rejecting our own candidate"
                );
                false
            }
        }
    }

    pub(crate) fn clear_current_peer_connection(&self, peer_id: &crate::PeerId) {
        let primary_removed = self
            .get_or_create_peer_session(peer_id)
            .take_current_connection()
            .is_some();
        let alias_removed = self.connections_by_peer.remove_sync(peer_id).is_some();
        if primary_removed || alias_removed {
            self.mark_routing_changed();
        }
    }

    /// Clear the peer's current-connection slot only if it still holds
    /// `candidate`. The compare-and-clear is the linearization point: lifecycle
    /// removal is reported only after that atomic mutation succeeds.
    pub(crate) fn clear_current_peer_connection_if_matches(
        &self,
        peer_id: &crate::PeerId,
        candidate: &Arc<LockFreeConnection>,
    ) {
        let cleared = self
            .peer_sessions
            .read_sync(peer_id, |_, session| {
                session.compare_and_clear_current_connection(candidate)
            })
            .unwrap_or(false);
        if !cleared {
            return;
        }

        let stream_instance_id = candidate
            .stream_handle
            .as_ref()
            .map(|handle| handle.instance_id());
        info!(
            peer_id = %peer_id,
            addr = %candidate.addr,
            direction = ?candidate.direction,
            stream_instance_id = ?stream_instance_id,
            reason = "current_connection_cleared",
            "transport_session_removed"
        );
        crate::lifecycle::record_transport_event(
            crate::lifecycle::TransportLifecycleEvent::SessionRemoved {
                peer: peer_id.clone(),
                addr: candidate.addr,
                direction: match candidate.direction {
                    ConnectionDirection::Inbound => crate::lifecycle::TransportDirection::Inbound,
                    ConnectionDirection::Outbound => crate::lifecycle::TransportDirection::Outbound,
                },
                reason: crate::lifecycle::SessionRemovalReason::CurrentConnectionCleared,
            },
        );
        let _ = self
            .connections_by_peer
            .remove_if_sync(peer_id, |value| Arc::ptr_eq(value, candidate));
        self.mark_routing_changed();
    }

    /// Atomic counterpart to [`Self::clear_current_peer_connection_if_matches`]:
    /// clears the peer's current-connection slot iff it still holds exactly
    /// `candidate` (`Arc::ptr_eq`), via a single CAS
    /// (`PeerSession::compare_and_clear_current_connection`) with no
    /// observable check-then-act gap. Used by `get_connection_by_peer_id`'s
    /// internal self-heal so a concurrent publish landing between "this
    /// session looks stale" and "clear it" can never be clobbered — it
    /// either finds `candidate` still installed and clears it, or finds the
    /// concurrent publish already there and declines, untouched.
    ///
    /// Mirrors `clear_current_peer_connection_if_matches`'s scope exactly:
    /// only the primary session slot and its `connections_by_peer` mirror
    /// are touched — no `connections_by_addr`/`addr_to_peer_id` cleanup, no
    /// counter release, no task abort. Callers that need full teardown of a
    /// specific instance want `disconnect_connection_instance` instead.
    fn compare_and_clear_current_peer_connection(
        &self,
        peer_id: &crate::PeerId,
        candidate: &Arc<LockFreeConnection>,
    ) -> bool {
        let cleared = self
            .peer_sessions
            .read_sync(peer_id, |_, session| {
                session.compare_and_clear_current_connection(candidate)
            })
            .unwrap_or(false);
        if cleared {
            let stream_instance_id = candidate
                .stream_handle
                .as_ref()
                .map(|handle| handle.instance_id());
            info!(
                peer_id = %peer_id,
                addr = %candidate.addr,
                direction = ?candidate.direction,
                stream_instance_id = ?stream_instance_id,
                reason = "current_connection_cleared",
                "transport_session_removed"
            );
            crate::lifecycle::record_transport_event(
                crate::lifecycle::TransportLifecycleEvent::SessionRemoved {
                    peer: peer_id.clone(),
                    addr: candidate.addr,
                    direction: match candidate.direction {
                        ConnectionDirection::Inbound => {
                            crate::lifecycle::TransportDirection::Inbound
                        }
                        ConnectionDirection::Outbound => {
                            crate::lifecycle::TransportDirection::Outbound
                        }
                    },
                    reason: crate::lifecycle::SessionRemovalReason::CurrentConnectionCleared,
                },
            );
            let _ = self
                .connections_by_peer
                .remove_if_sync(peer_id, |v| Arc::ptr_eq(v, candidate));
            self.mark_routing_changed();
        }
        cleared
    }

    fn is_usable_connection(&self, conn: &LockFreeConnection) -> bool {
        conn.has_live_stream()
    }

    /// Adopt a live address/alias fallback only while the peer session slot
    /// still matches the empty state observed by the caller. A fallback read
    /// is necessarily a snapshot: a newer connection may publish before this
    /// method resumes, and an unconditional publish would overwrite it.
    fn adopt_fallback_connection(
        &self,
        peer_id: &crate::PeerId,
        connection: Arc<LockFreeConnection>,
    ) -> Option<Arc<LockFreeConnection>> {
        #[cfg(test)]
        record_fallback_adoption_capture(&connection);

        // A fallback capture can race a stale session being published into the
        // primary slot. Do not turn that race into a spurious lookup miss:
        // an unusable occupant is conditionally cleared by identity, then the
        // same validated live fallback gets a bounded retry. If a replacement
        // wins either CAS, the next attempt returns it when usable and never
        // overwrites it.
        for _ in 0..3 {
            match self.compare_and_publish_peer_connection(peer_id, None, connection.clone()) {
                Ok(()) => return Some(connection),
                Err(Some(current)) if self.is_usable_connection(&current) => return Some(current),
                Err(Some(current)) => {
                    let _ = self.compare_and_clear_current_peer_connection(peer_id, &current);
                }
                Err(None) => {}
            }
        }
        None
    }

    /// PURE, non-mutating read of "what connection does this peer currently
    /// have" — the primary session slot, then (as fallbacks, purely as
    /// reads) the secondary `connections_by_peer` mirror, the
    /// configured-address index, and the ephemeral-address alias index.
    ///
    /// This performs NO self-heal clear of a stale/unusable session and NO
    /// publish of a fallback match into the peer session slot — unlike
    /// `get_connection_by_peer_id`, which does both as side effects of a
    /// primary-slot miss/staleness. That distinction is load-bearing for any
    /// caller using the result ONLY to compute a tie-break/keep-drop
    /// DECISION: taking this snapshot can never itself mutate pool state, so
    /// a fresh, concurrently-published preferred session can never be
    /// erased merely because something asked "what do you have for this
    /// peer right now?" (reviewer finding P1, the outbound-finalize
    /// `existing_before` snapshot calling the self-healing
    /// `get_connection_by_peer_id` instead of a pure lookup).
    ///
    /// Callers that need the self-healing "give me the usable current
    /// connection, repairing the index if needed" behavior for actual
    /// message routing/dialing must keep using `get_connection_by_peer_id`
    /// — that behavior is intentional there and is now itself race-free via
    /// a CAS-based self-heal (see its own doc).
    pub(crate) fn peer_current_connection_snapshot(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<Arc<LockFreeConnection>> {
        self.peer_sessions
            .read_sync(peer_id, |_, session| session.current_connection())
            .flatten()
            .or_else(|| {
                self.connections_by_peer
                    .read_sync(peer_id, |_, v| v.clone())
            })
            .or_else(|| {
                self.get_configured_peer_addr(peer_id).and_then(|addr| {
                    self.connections_by_addr
                        .read_sync(&addr, |_, v| v.clone())
                        .filter(|conn| {
                            self.connection_identity_compatible_with_peer(addr, conn, peer_id)
                        })
                })
            })
            .or_else(|| self.aliased_connection_by_peer_id(peer_id))
    }

    pub(crate) fn connection_identity_matches_peer(
        &self,
        conn: &LockFreeConnection,
        peer_id: &crate::PeerId,
    ) -> bool {
        if let Some(authenticated_peer_id) = conn.authenticated_peer_id.as_ref() {
            return authenticated_peer_id == peer_id;
        }
        conn.embedded_peer_id
            .as_ref()
            .is_some_and(|embedded_peer_id| embedded_peer_id == peer_id)
    }

    /// Identity compatibility check for configured/direct `connections_by_addr`
    /// lookups. Rejects any connection carrying a mismatched `authenticated_peer_id`
    /// (even if `embedded_peer_id` matches) or mismatched `embedded_peer_id`, and
    /// for unidentified synthetic connections checks that `addr_to_peer_id` does
    /// not name a different owner.
    fn connection_identity_compatible_with_peer(
        &self,
        addr: SocketAddr,
        conn: &LockFreeConnection,
        peer_id: &crate::PeerId,
    ) -> bool {
        if let Some(authenticated_peer_id) = conn.authenticated_peer_id.as_ref() {
            return authenticated_peer_id == peer_id;
        }
        if let Some(embedded_peer_id) = conn.embedded_peer_id.as_ref() {
            return embedded_peer_id == peer_id;
        }
        self.addr_to_peer_id
            .read_sync(&addr, |_, owner| owner == peer_id)
            .unwrap_or(true)
    }

    pub(crate) fn peer_id_for_correlation_tracker(
        &self,
        tracker: &CorrelationTracker,
    ) -> Option<crate::PeerId> {
        let target_ptr = tracker as *const CorrelationTracker;
        let mut found = None;
        self.peer_sessions.iter_sync(|peer_id, session| {
            if std::ptr::eq(Arc::as_ptr(&session.correlation), target_ptr) {
                found = Some(peer_id.clone());
                return false;
            }
            true
        });
        found
    }

    fn aliased_connection_by_peer_id(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<Arc<LockFreeConnection>> {
        let registry = self.registry.load().upgrade();
        let mut fallback = None;

        self.addr_to_peer_id.iter_sync(|addr, mapped_peer_id| {
            if mapped_peer_id != peer_id {
                return true;
            }

            let Some(conn) = self.connections_by_addr.read_sync(addr, |_, v| v.clone()) else {
                return true;
            };
            if !self.is_usable_connection(&conn) {
                return true;
            }
            if !self.connection_identity_matches_peer(&conn, peer_id) {
                warn!(
                    requested_peer_id = %peer_id,
                    actual_peer_id = ?conn.embedded_peer_id,
                    addr = %addr,
                    "CONNECTION POOL: Ignoring address alias with mismatched connection identity"
                );
                return true;
            }

            let is_preferred = registry
                .as_ref()
                .map(|registry| {
                    registry.should_keep_connection(
                        peer_id,
                        conn.direction == ConnectionDirection::Outbound,
                    )
                })
                .unwrap_or(true);

            if is_preferred {
                fallback = Some(conn);
                false
            } else {
                if fallback.is_none() {
                    fallback = Some(conn);
                }
                true
            }
        });

        fallback
    }

    fn session_peer_ids(&self) -> Vec<crate::PeerId> {
        let mut peer_ids = Vec::new();
        self.peer_sessions.iter_sync(|peer_id, _| {
            peer_ids.push(peer_id.clone());
            true
        });
        peer_ids
    }

    fn acquire_outbound_dial_gate(&self, addr: SocketAddr) -> OutboundDialLease {
        let candidate = Arc::new(OutboundDialGate::new());
        let gate = self
            .outbound_dial_gates
            .entry_sync(addr)
            .or_insert_with(|| candidate.clone())
            .get()
            .clone();
        if Arc::ptr_eq(&candidate, &gate) {
            OutboundDialLease::Leader(gate)
        } else {
            OutboundDialLease::Follower(gate)
        }
    }

    fn finish_outbound_dial_gate(
        &self,
        addr: SocketAddr,
        gate: &Arc<OutboundDialGate>,
        succeeded: bool,
    ) {
        gate.finish(succeeded);
        let _ = self
            .outbound_dial_gates
            .remove_if_sync(&addr, |current| Arc::ptr_eq(current, gate));
    }

    /// Shared pool for aligned receive buffers.
    pub fn aligned_bytes_pool(&self) -> Arc<crate::AlignedBytesPool> {
        self.aligned_bytes_pool.clone()
    }

    /// Allocate a pooled aligned buffer for streaming assembly.
    pub fn make_pooled_aligned_buffer(&self, len: usize) -> crate::PooledAlignedBuffer {
        crate::PooledAlignedBuffer::with_len(len, self.aligned_bytes_pool.clone())
    }

    fn clear_capabilities_for_addr(&self, addr: &SocketAddr) {
        if let Some(registry) = self.registry.load().upgrade() {
            registry.clear_peer_capabilities(addr);
        }
    }

    fn address_has_successor(&self, addr: SocketAddr, retired: &Arc<LockFreeConnection>) -> bool {
        self.connections_by_addr
            .read_sync(&addr, |_, current| !Arc::ptr_eq(current, retired))
            .unwrap_or(false)
    }

    /// Drop `addr`'s identity route after `retired` has already been removed
    /// from the address index. A successor published in that gap owns the
    /// address now; deleting its route leaves a live connection that
    /// `lookup_address` cannot name.
    fn clear_address_route_if_retired(&self, addr: SocketAddr, retired: &Arc<LockFreeConnection>) {
        #[cfg(test)]
        record_address_route_retire_gap(addr, retired);
        if self.address_has_successor(addr, retired) {
            return;
        }
        let _ = self
            .addr_to_peer_id
            .remove_if_sync(&addr, |_| !self.address_has_successor(addr, retired));
        if !self.address_has_successor(addr, retired) {
            self.clear_capabilities_for_addr(&addr);
        }
    }

    /// Reindex an existing connection under a new logical address for the peer.
    ///
    /// This is needed when a peer connects FROM an ephemeral TCP port but advertises
    /// a different bind address in gossip. We need to update `connections_by_addr` so
    /// that lookups by the advertised address find the connection.
    ///
    /// Called from `RoutingPublisher::set_configured_peer_addr`'s trait
    /// impl synchronously, from INSIDE the owner's serialized
    /// `install_pin`/`migrate` commands -- as well as directly by ordinary
    /// connection-establishment paths. A caller-side read of the pin
    /// followed by a separate call here can never be truly atomic with a
    /// concurrent owner command (the owner runs as its own task;
    /// `ConnectionPool`'s maps aren't protected by one lock spanning a
    /// whole owner command); doing the reindex in the SAME synchronous
    /// call that decides the pin removes that gap entirely.
    pub fn reindex_connection_addr(&self, peer_id: &crate::PeerId, new_addr: SocketAddr) {
        // First, check if this peer still has an active connection
        // This guards against race conditions where disconnect happens between checks
        let Some(connection) = self.get_connection_by_peer_id(peer_id) else {
            // Peer was disconnected, nothing to reindex.
            return;
        };

        // Reindexing is a derived connection projection, never an ownership
        // decision.  The caller must have published the address route first
        // (through the registry owner for gossip claims).  A delayed losing
        // FullSync must not remove or overwrite the successor's route.
        let published_owner = self
            .addr_to_peer_id
            .read_sync(&new_addr, |_, owner| owner.clone());
        if published_owner.as_ref() != Some(peer_id) {
            debug!(
                peer_id = %peer_id,
                new_addr = %new_addr,
                published_owner = ?published_owner,
                "skipping connection reindex for an address owned by another identity"
            );
            return;
        }

        let old_addr = connection.addr;

        // Short-circuit before `publish_address_index` (`begin_disconnect_publication`)
        // and INFO logging when `new_addr` already points to this exact connection
        // and `peer_id_to_addr` already maps `peer_id -> new_addr`.
        let already_indexed_new = self
            .connections_by_addr
            .read_sync(&new_addr, |_, existing| Arc::ptr_eq(existing, &connection))
            .unwrap_or(false);
        let already_mapped_peer = self
            .peer_id_to_addr
            .read_sync(peer_id, |_, addr| *addr == new_addr)
            .unwrap_or(false);
        let old_addr_needs_preserve = old_addr != new_addr
            && self
                .addr_to_peer_id
                .read_sync(&old_addr, |_, owner| owner == peer_id)
                .unwrap_or(false)
            && !self
                .connections_by_addr
                .read_sync(&old_addr, |_, existing| Arc::ptr_eq(existing, &connection))
                .unwrap_or(false);
        if already_indexed_new && already_mapped_peer && !old_addr_needs_preserve {
            tracing::trace!(
                old_addr = %old_addr,
                new_addr = %new_addr,
                peer_id = %peer_id,
                "Connection already indexed at target address"
            );
            return;
        }

        // Double-check peer still exists (guard against concurrent disconnect)
        if !self.has_connection_by_peer_id(peer_id) {
            return;
        }

        // Insert the connection under the new (advertised) address.  The
        // address-index publication is fenced against unresolved disconnect
        // callback entry just like current-session publication.
        self.publish_address_index(new_addr, connection.clone(), Some(peer_id));
        // Also update peer_id_to_addr so disconnect uses the correct address
        self.set_discovered_peer_addr(peer_id, new_addr);

        // IMPORTANT: Keep the old (ephemeral) address entry as well!
        // Inbound messages still arrive with the TCP source address (old_addr),
        // so we need both addresses to point to the same connection.
        // The old entry is NOT removed - both addresses are valid for this peer.
        if old_addr != new_addr {
            // Preserve an already-published transport alias, but never steal
            // an old socket address from another identity.
            let old_addr_is_this_peer = self
                .addr_to_peer_id
                .read_sync(&old_addr, |_, owner| owner == peer_id)
                .unwrap_or(false);
            if old_addr_is_this_peer {
                self.publish_address_index(old_addr, connection, None);
                debug!(
                    old_addr = %old_addr,
                    new_addr = %new_addr,
                    peer_id = %peer_id,
                    "📍 Preserved authenticated transport address mapping"
                );
            }
            info!(
                old_addr = %old_addr,
                new_addr = %new_addr,
                peer_id = %peer_id,
                "📍 Reindexed connection from ephemeral port to bind address"
            );
        } else {
            tracing::trace!(
                old_addr = %old_addr,
                new_addr = %new_addr,
                peer_id = %peer_id,
                "Refreshed same-address connection index"
            );
        }
    }

    /// Get a connection by peer ID
    ///
    /// This is a SELF-HEALING lookup, not a pure one: when the primary
    /// session slot holds a connection that is no longer usable, it clears
    /// that slot, and when a fallback (address/alias) lookup finds a live
    /// match, it publishes that match back into the primary slot. Both are
    /// intentional for callers that want "the live connection to route a
    /// message through / dial against, repairing the index along the way" —
    /// see `send_to_peer_id*`, `get_connection_to_peer`, and the various
    /// consumers listed at the bottom of this function.
    ///
    /// It must never be used to decide a tie-break/keep-drop conflict: the
    /// self-heal clear below is a real mutation, and callers that used it
    /// only to compute a decision (e.g. `finalize_new_outbound_connection`'s
    /// `existing_before`) could have that mutation race a concurrent publish
    /// and erase a fresh session before the decision even ran. Use the pure
    /// [`Self::peer_current_connection_snapshot`] for decision snapshots
    /// instead.
    pub(crate) fn get_connection_by_peer_id(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<Arc<LockFreeConnection>> {
        self.get_connection_by_peer_id_inner(peer_id, true)
    }

    /// Identical to [`Self::get_connection_by_peer_id`] (same self-heal, same
    /// events) except that it does not warn about an unusable primary slot.
    /// For the connection-failure handler only: there, the slot being unusable
    /// is the very event being handled (the IO task exited and marked its
    /// handle), already reported with its own cause-specific log, so a second
    /// "not usable" warning is redundant noise rather than a new fault.
    pub(crate) fn get_connection_by_peer_id_for_failure_handling(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<Arc<LockFreeConnection>> {
        self.get_connection_by_peer_id_inner(peer_id, false)
    }

    fn get_connection_by_peer_id_inner(
        &self,
        peer_id: &crate::PeerId,
        warn_unusable: bool,
    ) -> Option<Arc<LockFreeConnection>> {
        // PRIMARY: Look up live connection through the peer session.
        if let Some(conn) = self
            .peer_sessions
            .read_sync(peer_id, |_, session| session.current_connection())
            .flatten()
        {
            if self.is_usable_connection(&conn) {
                debug!("CONNECTION POOL: Found connection for peer '{}'", peer_id);
                return Some(conn);
            }
            if warn_unusable {
                warn!(
                    "CONNECTION POOL: Connection for peer '{}' is not usable",
                    peer_id
                );
            }
            // Self-heal the stale slot, but atomically at the source: a
            // check-then-unconditional-clear (the old
            // `clear_current_peer_connection_if_matches` shape) has a real
            // gap between the ptr_eq check above and the clear below, in
            // which a concurrent `publish_current_peer_connection` (e.g. a
            // fresh preferred inbound landing for this exact peer) can
            // install a new session that the unconditional clear would then
            // silently erase — this primitive being called from a
            // decision-only context is precisely how that reproduced the
            // tie-break reconnect thrash (reviewer finding P1). The
            // instrumentation event below fires unconditionally,
            // immediately before the attempt, so tests can pin a concurrent
            // publish into this exact gap; the CAS then either finds `conn`
            // still installed and clears it, or finds something else — the
            // concurrent publish — and declines untouched.
            crate::lifecycle::record_transport_event(
                crate::lifecycle::TransportLifecycleEvent::GetConnectionSelfHealClearAttempt {
                    peer: peer_id.clone(),
                    addr: conn.addr,
                },
            );
            let _ = self.compare_and_clear_current_peer_connection(peer_id, &conn);
        }

        // FALLBACK: Outbound connections may only be indexed by address.
        // Look up the configured address via peer session, then get the connection by address.
        if let Some(addr) = self.get_configured_peer_addr(peer_id) {
            if let Some(conn) = self.connections_by_addr.read_sync(&addr, |_, v| v.clone()) {
                if self.is_usable_connection(&conn)
                    && self.connection_identity_compatible_with_peer(addr, &conn, peer_id)
                {
                    debug!(
                        "CONNECTION POOL: Found connection for peer '{}' via address fallback ({})",
                        peer_id, addr
                    );
                    if let Some(conn) = self.adopt_fallback_connection(peer_id, conn) {
                        debug!(
                            "CONNECTION POOL: Adopted live configured-address fallback for peer '{}'",
                            peer_id
                        );
                        return Some(conn);
                    }
                }
            }
        }

        // FALLBACK: inbound connections are also indexed by the peer's ephemeral
        // socket address. If a non-preferred outbound connection overwrote the
        // current peer slot and then closed, this alias is still the live stream.
        if let Some(conn) = self.aliased_connection_by_peer_id(peer_id) {
            debug!(
                "CONNECTION POOL: Found connection for peer '{}' via address alias ({})",
                peer_id, conn.addr
            );
            if let Some(conn) = self.adopt_fallback_connection(peer_id, conn) {
                return Some(conn);
            }
        }

        // `get_connection_by_peer_id` is a pure lookup primitive: a
        // miss returns `None` and is *not* an error condition. It is
        // called from many hot paths (`send_to_peer_id*`,
        // `get_connection_to_peer`, control-plane refresh loops, gossip
        // FullSync responses, worker-stats delivery, network ingress
        // resolve, ...) and a miss is the normal case any time we are
        // asked about a peer we have never connected to or whose
        // connection has just dropped.
        //
        // The previous implementation logged a `warn!` pair on every
        // miss AND did an O(n) scan of `connections_by_peer` to build
        // the "Available node connections" list. On a stratum where one
        // configured backend was offline and gossip kept re-announcing
        // its interest entries, that fired at ~40 Hz × 2 lines = 80
        // log lines/sec and drowned every real warning in the system
        // (observed on stratum-devnet-a 2026-05-11).
        //
        // Diagnosing "peer X is down" belongs at the caller layer that
        // knows whether the absence is expected (refresh tick, gossip
        // sync) or actionable (a configured backend stayed down across
        // N retries). This primitive just returns `None`.
        None
    }

    /// Get a connection by socket address
    pub(crate) fn get_connection_by_addr(
        &self,
        addr: &SocketAddr,
    ) -> Option<Arc<LockFreeConnection>> {
        let conn = self.connections_by_addr.read_sync(addr, |_, v| v.clone())?;
        self.is_usable_connection(&conn).then_some(conn)
    }

    /// Get the peer ID for a given socket address
    pub fn get_peer_id_by_addr(&self, addr: &SocketAddr) -> Option<crate::PeerId> {
        self.addr_to_peer_id.read_sync(addr, |_, v| v.clone())
    }

    /// Identity for a connection lookup that already returned a live handle.
    ///
    /// The address route can be absent while that connection is still
    /// indexed: instance retirement may remove the route in the gap after
    /// the old connection is gone and before it notices the successor, and
    /// a reused session may be indexed at a different address than the one
    /// requested. The connection's authenticated identity still names it.
    pub(crate) fn peer_id_for_connected_addr(
        &self,
        requested: &SocketAddr,
        connection_addr: SocketAddr,
    ) -> Option<crate::PeerId> {
        self.get_peer_id_by_addr(requested)
            .or_else(|| {
                if connection_addr != *requested {
                    self.get_peer_id_by_addr(&connection_addr)
                } else {
                    None
                }
            })
            .or_else(|| {
                self.get_lock_free_connection(connection_addr)
                    .and_then(|connection| connection.embedded_peer_id.clone())
            })
    }

    /// Reverse-lookup a configured peer id by its configured dial address.
    ///
    /// Unlike [`get_peer_id_by_addr`](Self::get_peer_id_by_addr) — which only
    /// sees addresses we have already connected to (`addr_to_peer_id`) — this
    /// consults the *configured* peer map (`peer_id_to_addr`). It lets the very
    /// first TLS dial to a configured peer pin the expected GossipNodeId in its SNI
    /// rather than falling back to an unauthenticated placeholder.
    pub(crate) fn configured_peer_id_for_addr(&self, addr: &SocketAddr) -> Option<crate::PeerId> {
        let mut found = None;
        self.peer_sessions.iter_sync(|peer_id, session| {
            if session.required_addr().as_ref() == Some(addr) {
                found = Some(peer_id.clone());
                return false;
            }
            true
        });
        found
    }

    /// Add an additional address mapping for a peer ID.
    /// Used when a peer connects from an ephemeral port that differs from their bind address.
    pub fn add_addr_to_peer_id(&self, addr: SocketAddr, peer_id: crate::PeerId) {
        debug!(
            "CONNECTION POOL: Adding additional address {} -> peer_id {}",
            addr, peer_id
        );
        let _ = self.addr_to_peer_id.upsert_sync(addr, peer_id);
        self.mark_routing_changed();
    }

    /// Get the shared correlation tracker for a peer ID
    pub(crate) fn get_shared_correlation_tracker(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<Arc<CorrelationTracker>> {
        self.peer_sessions
            .read_sync(peer_id, |_, session| session.correlation.clone())
    }

    /// Get or create a correlation tracker for a peer
    pub(crate) fn get_or_create_correlation_tracker(
        &self,
        peer_id: &crate::PeerId,
    ) -> Arc<CorrelationTracker> {
        let tracker = self.get_or_create_peer_session(peer_id).correlation.clone();
        debug!(
            "CONNECTION POOL: Got correlation tracker for peer {}",
            peer_id
        );
        tracker
    }

    /// Add a connection indexed by peer ID
    pub fn add_connection_by_peer_id(
        &self,
        peer_id: crate::PeerId,
        addr: SocketAddr,
        mut connection: Arc<LockFreeConnection>,
    ) -> bool {
        // Only set correlation tracker if the connection doesn't already have one
        if connection.correlation.is_none() {
            // Get or create shared correlation tracker for this peer
            let correlation_tracker = self.get_or_create_correlation_tracker(&peer_id);

            // Set the correlation tracker on the connection
            // We need to make the connection mutable
            if let Some(conn_mut) = Arc::get_mut(&mut connection) {
                conn_mut.correlation = Some(correlation_tracker);
            } else {
                warn!(
                    "CONNECTION POOL: Cannot set correlation tracker - Arc has multiple references"
                );
            }
        } else {
            let _ = self.get_or_create_peer_session(&peer_id);
        }

        // Update the address mappings before publication so lifecycle observers
        // see the same address-index state they saw before this helper became
        // atomic.  The address row and connection index share the same
        // publication gate; this matters when a failure callback has no
        // resolved peer identity and fences only `connections_by_addr`.
        self.set_discovered_peer_addr(&peer_id, addr);
        // Each step is admitted (or refused) at the terminal-close ordering
        // point on its own. A refusal means the pool is terminally closed:
        // whatever earlier steps committed is covered by the close sweep, and
        // this candidate retires its own IO instead of being handed back as
        // an admitted session.
        if !self.publish_address_index(addr, connection.clone(), Some(&peer_id)) {
            connection.abort_tasks();
            return false;
        }

        debug!(
            "CONNECTION POOL: Added connection for peer '{}' (address: {})",
            peer_id, addr
        );

        if !self.publish_current_peer_connection(&peer_id, connection.clone()) {
            connection.abort_tasks();
            return false;
        }

        let instance_id = connection.stream_handle.as_ref().map(|h| h.instance_id());

        // Paired, insert-gated via `count_in_new_instance` — see its comment.
        // A connection with no stream handle is never counted (nothing to
        // mark it by).
        if let Some(instance_id) = instance_id
            && !self.count_in_new_instance(instance_id)
        {
            connection.abort_tasks();
            return false;
        }
        true
    }

    /// Index an existing connection by an additional address.
    ///
    /// This is useful for incoming connections where the ephemeral TCP address
    /// differs from the peer's configured bind address. By indexing both addresses,
    /// response delivery can find the connection by the ephemeral address.
    pub fn index_connection_by_addr(&self, addr: SocketAddr, connection: Arc<LockFreeConnection>) {
        debug!(
            "CONNECTION POOL: Indexing connection by additional address {}",
            addr
        );
        self.publish_address_index(addr, connection, None);
        self.mark_routing_changed();
    }

    /// Send header + payload to a peer by ID without concatenating payload bytes.
    pub fn send_to_peer_id_parts(
        &self,
        peer_id: &crate::PeerId,
        header: bytes::Bytes,
        payload: bytes::Bytes,
    ) -> Result<()> {
        debug!(
            "CONNECTION POOL: send_to_peer_id_parts called for peer '{}', pool has {} peer connections",
            peer_id,
            self.connections_by_peer.len()
        );
        if let Some(connection) = self.get_connection_by_peer_id(peer_id) {
            if let Some(ref stream_handle) = connection.stream_handle {
                return stream_handle.write_header_and_payload_nonblocking_checked(header, payload);
            } else {
                warn!(peer_id = %peer_id, "Connection found but no stream handle");
            }
        } else {
            // Caller already gets a `GossipError::Network(NotFound)`
            // below; logging here was redundant and turned every send
            // to an offline peer into a per-call warning (#root-cause).
            debug!(peer_id = %peer_id, "send: no connection for peer");
        }
        Err(crate::GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("Connection not found for peer {}", peer_id),
        )))
    }

    /// Get or create a lock-free connection - NO MUTEX NEEDED
    pub fn get_lock_free_connection(&self, addr: SocketAddr) -> Option<Arc<LockFreeConnection>> {
        self.connections_by_addr.read_sync(&addr, |_, v| v.clone())
    }

    /// Send header + payload without copying the payload.
    pub fn send_lock_free_parts(
        &self,
        addr: SocketAddr,
        header: bytes::Bytes,
        payload: bytes::Bytes,
    ) -> Result<()> {
        if let Some(connection) = self.get_lock_free_connection(addr) {
            if let Some(ref stream_handle) = connection.stream_handle {
                stream_handle.write_header_and_payload_nonblocking_checked(header, payload)?;
                return Ok(());
            } else {
                warn!(addr = %addr, "Connection found but no stream handle");
            }
        } else {
            warn!(addr = %addr, "No connection found for address");
        }
        Err(crate::GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            "Connection not found",
        )))
    }
}
