impl<T> ConnectionPool<T> {
    /// Remove a connection from the pool - lock-free operation
    pub fn remove_connection(&self, addr: SocketAddr) -> Option<Arc<LockFreeConnection>> {
        // First remove from address-based map
        if let Some((_, connection)) = self.connections_by_addr.remove_sync(&addr) {
            debug!(
                "CONNECTION POOL: Removed connection to {} - pool now has {} connections",
                addr,
                self.connections_by_addr.len()
            );

            let mut alias_addrs = Vec::new();
            self.connections_by_addr
                .iter_sync(|alias_addr, alias_conn| {
                    if Arc::ptr_eq(alias_conn, &connection) {
                        alias_addrs.push(*alias_addr);
                    }
                    true
                });

            let mut peer_ids = Vec::new();
            if let Some((_, node_id)) = self.addr_to_peer_id.remove_sync(&addr) {
                peer_ids.push(node_id);
            }
            let mut routing_changed = true;
            for alias_addr in alias_addrs {
                if self.connections_by_addr.remove_sync(&alias_addr).is_some() {
                    routing_changed = true;
                }
                if let Some((_, node_id)) = self.addr_to_peer_id.remove_sync(&alias_addr)
                    && !peer_ids.contains(&node_id)
                {
                    peer_ids.push(node_id);
                }
                self.clear_capabilities_for_addr(&alias_addr);
            }

            for peer_id in peer_ids {
                self.clear_current_peer_connection_if_matches(&peer_id, &connection);
                debug!(
                    "CONNECTION POOL: Also removed connection by node ID '{}'",
                    peer_id
                );
            }

            self.release_counted_connection(&connection);
            self.clear_capabilities_for_addr(&addr);

            // H-004: Abort background tasks (writer, reader) to prevent resource leaks
            connection.abort_tasks();
            if routing_changed {
                self.mark_routing_changed();
            }

            Some(connection)
        } else {
            None
        }
    }

    /// Instance id of the live transport session currently indexed for a peer.
    ///
    /// Consumers capture this *before* an ask so they can later request an
    /// instance-guarded eviction — see [`Self::note_peer_ask_streak_timeout`]
    /// and [`Self::note_peer_ask_hard_fault`].
    pub(crate) fn current_peer_connection_instance(&self, peer_id: &crate::PeerId) -> Option<u64> {
        self.get_connection_by_peer_id(peer_id).and_then(|conn| {
            conn.stream_handle
                .as_ref()
                .map(|handle| handle.instance_id())
        })
    }

    /// Evict the peer's cached session, but only if the session currently
    /// indexed is the same instance the caller's failing ask used. A `None`
    /// expectation evicts unconditionally (caller had no instance to pin).
    /// This is the instance guard that stops a timeout on an already-replaced
    /// session from tearing down the freshly reconnected, healthy session.
    ///
    /// The eviction itself is instance-scoped (`disconnect_connection_instance`),
    /// never `disconnect_connection_by_peer_id`: fetching the current
    /// connection to compare its instance id, then separately calling a
    /// peer-wide disconnect, would reopen exactly the check/act gap this
    /// guard exists to close — a fresh publish landing between the match and
    /// the peer-wide sweep would be collaterally destroyed. Re-validating by
    /// `Arc` identity via a single atomic compare-and-clear is the only way
    /// to make the guard itself race-free.
    fn evict_peer_session_if_instance(
        &self,
        peer_id: &crate::PeerId,
        expected_instance: Option<u64>,
    ) -> bool {
        match expected_instance {
            Some(expected) => {
                let Some(current) = self.get_connection_by_peer_id(peer_id) else {
                    return false;
                };
                let current_instance = current
                    .stream_handle
                    .as_ref()
                    .map(|handle| handle.instance_id());
                if current_instance != Some(expected) {
                    return false;
                }
                self.disconnect_connection_instance(peer_id, &current)
            }
            None => self.disconnect_connection_by_peer_id(peer_id).is_some(),
        }
    }

    /// Consumer-classified healthy ask outcome: reset the peer's streak.
    pub(crate) fn note_peer_ask_success(&self, peer_id: &crate::PeerId) {
        let _ = self
            .peer_sessions
            .read_sync(peer_id, |_, session| session.reset_ask_timeout_streak());
    }

    /// Consumer-classified streak-timeout: accrue toward the threshold and
    /// evict (instance-guarded) once it is reached. Returns whether a session
    /// was evicted. `threshold == 0` disables the mechanism.
    pub(crate) fn note_peer_ask_streak_timeout(
        &self,
        peer_id: &crate::PeerId,
        threshold: u8,
        expected_instance: Option<u64>,
    ) -> bool {
        if threshold == 0 {
            return false;
        }
        let session = self.get_or_create_peer_session(peer_id);
        let count = session.record_ask_timeout();
        if count < threshold {
            return false;
        }
        let evicted = self.evict_peer_session_if_instance(peer_id, expected_instance);
        if evicted {
            // Only clear the streak once we actually tore the session down. If
            // the instance guard blocked (the session was already replaced),
            // leave the count so the next timeout on the live session still
            // trips immediately.
            session.reset_ask_timeout_streak();
            warn!(
                target: "icanact_remote_lifecycle",
                peer_id = %peer_id,
                consecutive_timeouts = count,
                "ask_timeout_streak_evicting_peer_session"
            );
        }
        evicted
    }

    /// Consumer-classified hard transport fault: evict immediately
    /// (instance-guarded), bypassing the streak, and clear the counter.
    pub(crate) fn note_peer_ask_hard_fault(
        &self,
        peer_id: &crate::PeerId,
        expected_instance: Option<u64>,
    ) -> bool {
        let _ = self
            .peer_sessions
            .read_sync(peer_id, |_, session| session.reset_ask_timeout_streak());
        self.evict_peer_session_if_instance(peer_id, expected_instance)
    }

    /// Disconnect and remove a connection by peer ID
    pub fn disconnect_connection_by_peer_id(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<Arc<LockFreeConnection>> {
        if let Some(connection) = self.peer_current_connection_snapshot(peer_id) {
            let stream_instance_id = connection
                .stream_handle
                .as_ref()
                .map(|handle| handle.instance_id());
            info!(
                peer_id = %peer_id,
                addr = %connection.addr,
                direction = ?connection.direction,
                stream_instance_id = ?stream_instance_id,
                reason = "disconnect_by_peer_id",
                "transport_session_removed"
            );
            crate::lifecycle::record_transport_event(
                crate::lifecycle::TransportLifecycleEvent::SessionRemoved {
                    peer: peer_id.clone(),
                    addr: connection.addr,
                    direction: match connection.direction {
                        ConnectionDirection::Inbound => {
                            crate::lifecycle::TransportDirection::Inbound
                        }
                        ConnectionDirection::Outbound => {
                            crate::lifecycle::TransportDirection::Outbound
                        }
                    },
                    reason: crate::lifecycle::SessionRemovalReason::DisconnectByPeerId,
                },
            );
            self.clear_current_peer_connection(peer_id);
            self.get_or_create_peer_session(peer_id)
                .outbound_dial_retry
                .reset_after_explicit_disconnect();
            // Preserve the configured peer address so reconnect logic keeps a stable destination.

            // Remove every address alias for this peer. Do not rely only
            // on `addr_to_peer_id`: older/reindexed sessions may still be
            // reachable through `connections_by_addr` at the configured
            // bind address even if that alias row is missing.
            let mut addrs_to_remove: Vec<SocketAddr> = Vec::new();
            self.addr_to_peer_id.iter_sync(|addr, pid| {
                if pid == peer_id {
                    addrs_to_remove.push(*addr);
                }
                true
            });
            if !addrs_to_remove.contains(&connection.addr) {
                addrs_to_remove.push(connection.addr);
            }
            if let Some(configured_addr) = self.get_configured_peer_addr(peer_id)
                && !addrs_to_remove.contains(&configured_addr)
            {
                addrs_to_remove.push(configured_addr);
            }
            if let Some(required_addr) = self.get_required_peer_addr(peer_id)
                && !addrs_to_remove.contains(&required_addr)
            {
                addrs_to_remove.push(required_addr);
            }

            for addr in &addrs_to_remove {
                let removed_conn = self
                    .connections_by_addr
                    .remove_if_sync(addr, |current| {
                        Arc::ptr_eq(current, &connection)
                            || self.connection_identity_matches_peer(current, peer_id)
                    })
                    .is_some();
                let removed_alias = self
                    .addr_to_peer_id
                    .remove_if_sync(addr, |owner| owner == peer_id)
                    .is_some();
                if (removed_conn || removed_alias) && !self.connections_by_addr.contains_sync(addr)
                {
                    self.clear_capabilities_for_addr(addr);
                }
            }

            self.release_counted_connection(&connection);

            // H-004: Abort background tasks (writer, reader) to prevent resource leaks
            connection.abort_tasks();
            self.mark_routing_changed();

            Some(connection)
        } else {
            None
        }
    }

    /// Fully un-publish and tear down an outbound candidate that
    /// `resolve_connection_conflict` rejected in `finalize_new_outbound_connection`
    /// (`RejectIncoming` / `EvictStaleRejectIncoming`).
    ///
    /// The candidate is provisionally inserted into `connections_by_addr` /
    /// `addr_to_peer_id` *before* the tie-break decision is known (so
    /// `existing_before` can be snapshotted without racing the insert). When
    /// the decision comes back "reject", that provisional indexing must be
    /// fully undone by the exact `Arc` identity of the rejected candidate —
    /// never by a plain address removal, which could delete a different,
    /// legitimate connection a concurrent operation has since published at
    /// the same address. The rejected candidate was never published as
    /// anyone's current session (`publish_current_peer_connection` only runs
    /// on `AcceptIncoming`/`ReplaceExisting`), so there is no `peer_sessions`
    /// entry to clear here. This also deliberately never touches
    /// `connection_counter`: the counter increment for a finalized outbound
    /// happens later, only on the non-reject paths, so a rejected candidate
    /// has nothing to decrement.
    ///
    /// `existing_before` is the rival this candidate's caller snapshotted
    /// *before* the provisional upsert — i.e. whatever was legitimately
    /// indexed at `addr` immediately prior to that upsert, PROVIDED
    /// `existing_before` was actually indexed at THIS `addr` itself
    /// (`existing_before.addr == addr`). That last condition matters: the
    /// far more common reject shape is a rival that lives at some OTHER
    /// address entirely (this candidate dialed a different address than the
    /// rival's own), in which case the provisional upsert never displaced
    /// anything at `addr` and restoring `existing_before` here would
    /// incorrectly plant it at an address it was never indexed under. Only
    /// when the candidate's dial address is the exact SAME address the rival
    /// already owns (a concurrent preferred inbound at that address) did the
    /// provisional upsert genuinely displace it — and only then would
    /// clearing the slot on reject leave `connections_by_addr[addr]` /
    /// `addr_to_peer_id[addr]` empty even though the peer session still
    /// points at the live `existing_before`, letting address lookups and
    /// failure-canonicalization miss it and redial a duplicate. So when the
    /// slot still holds the candidate AND the rival was genuinely displaced
    /// from this exact address, restore its mapping instead of erasing it.
    /// Only ever restores a still-live rival: a dead/aborted
    /// `existing_before`, or one that never actually lived at `addr`, is
    /// discarded exactly as before (empty slot), never resurrected.
    fn unpublish_rejected_outbound_candidate(
        &self,
        addr: SocketAddr,
        candidate: &Arc<LockFreeConnection>,
        peer_id: &crate::PeerId,
        existing_before: Option<&Arc<LockFreeConnection>>,
    ) {
        let removed = self
            .connections_by_addr
            .remove_if_sync(&addr, |v| Arc::ptr_eq(v, candidate))
            .is_some();
        // `candidate` and a still-live `existing_before`
        // for the SAME peer share their `correlation` tracker BY POINTER
        // (both resolve through `get_or_create_correlation_tracker(peer_id)`
        // for this peer session) — restoring `existing` below does not stop
        // `candidate.abort_tasks()` from also cancelling every in-flight ask
        // on that live, restored connection. Only cancel the shared tracker
        // when `existing` does not depend on it.
        // Compute this independently of `removed`: a concurrent publisher
        // may replace/reindex `addr` before the identity-scoped removal, so
        // the removal can lose while the live rival still shares the
        // session-level correlation tracker.  Aborting the candidate's
        // tasks must not cancel that rival's in-flight asks.
        let keep_correlation = existing_before.is_some_and(|existing| {
            existing.has_live_stream() && candidate.shares_correlation_tracker(existing)
        });
        if removed {
            match existing_before {
                Some(existing) if existing.addr == addr && existing.has_live_stream() => {
                    self.publish_address_index(addr, existing.clone(), Some(peer_id));
                }
                _ => {
                    self.clear_address_route_if_retired(addr, candidate);
                }
            }
        }
        // Abort the writer/reader tasks regardless of whether the address
        // removal above found this exact instance still indexed — the
        // candidate is being discarded either way and its tasks must not be
        // left running unaccounted for.
        if keep_correlation {
            candidate.abort_tasks_keep_correlation();
        } else {
            candidate.abort_tasks();
        }
    }

    /// Reject an outbound candidate that lost a final compare-and-publish
    /// re-resolution. Keeping the unpublish and `ConnectionExists` error in
    /// one helper makes every bool-false caller obey the same contract: the
    /// candidate is removed before the losing finalize can count it, send
    /// FullSync, or return a successful handle.
    fn reject_outbound_candidate(
        &self,
        addr: SocketAddr,
        candidate: &Arc<LockFreeConnection>,
        peer_id: &crate::PeerId,
        existing_before: Option<&Arc<LockFreeConnection>>,
    ) -> Result<ConnectionHandle<T>> {
        self.unpublish_rejected_outbound_candidate(addr, candidate, peer_id, existing_before);
        if self.is_terminally_closed() {
            // Lost to terminal close, not to a surviving rival: there is no
            // existing session to report.
            return Err(crate::GossipError::Shutdown);
        }
        Err(crate::GossipError::ConnectionExists)
    }

    /// Disconnect a specific connection instance for `peer_id`, but only if
    /// it is still the instance actually indexed for that peer — matched by
    /// `Arc` identity, never merely by `peer_id`. A concurrent publish that
    /// has replaced the indexed connection since the caller captured
    /// `target` (e.g. `handle_incoming_connection_tls` publishing a fresh
    /// preferred inbound between an outbound-finalize tie-break decision and
    /// this call) is left untouched.
    ///
    /// This is the instance-scoped counterpart to
    /// [`Self::disconnect_connection_by_peer_id`], which tears down
    /// "whatever is currently indexed" for the peer and must never be called
    /// from a decision computed earlier without re-validating the target —
    /// see the outbound-finalize `EvictStaleRejectIncoming`/`ReplaceExisting`
    /// call sites, which is exactly the gap that reproduced the tie-break
    /// reconnect thrash from the outbound side.
    ///
    /// `target` need not have ever been the peer's "current" session:
    /// `peer_current_connection_snapshot` (the pure decision-snapshot
    /// lookup `finalize_new_outbound_connection`'s `existing_before` and
    /// `handle_incoming_connection_tls`'s inbound-accept decision use) can
    /// find a rival purely via the configured-address or ephemeral-alias
    /// fallback without ever promoting it to "current" — unlike the old
    /// self-healing `get_connection_by_peer_id`, which used to publish such
    /// a fallback match as a side effect of being read. So this
    /// distinguishes two DIFFERENT reasons the primary-slot CAS can decline:
    /// a genuinely different connection installed there (a real concurrent
    /// supersession — must decline, untouched) versus the slot being
    /// already empty (`target` simply was never promoted to "current" in
    /// the first place — nothing is being protected by declining, so the
    /// instance-scoped teardown below may still safely proceed by `target`'s
    /// own identity).
    pub(crate) fn disconnect_connection_instance(
        &self,
        peer_id: &crate::PeerId,
        target: &Arc<LockFreeConnection>,
    ) -> bool {
        // Atomic compare-and-take on the peer's PRIMARY current-connection
        // slot, by `Arc` identity, via `PeerSession::compare_and_take_current_connection`
        // (a single lock-free CAS on the underlying `ArcSwapOption`). This
        // IS the entire re-validation: it either finds `target` still
        // installed and clears it right here, atomically, or it finds
        // something else — a concurrent publish (e.g. a fresh preferred
        // inbound) has already superseded `target` — and declines. There is
        // deliberately no separate check-then-act pair here: a read
        // followed by an unconditional clear has a gap in which exactly
        // that concurrent publish can land and be clobbered.
        let mut routing_changed = false;
        match self
            .peer_sessions
            .read_sync(peer_id, |_, session| {
                session.compare_and_take_current_connection(target)
            })
            .unwrap_or(Err(None))
        {
            Ok(()) => routing_changed = true,
            Err(Some(_other)) => {
                debug!(
                    peer_id = %peer_id,
                    "declined instance-scoped disconnect: the connection currently indexed for \
                     this peer is no longer the expected instance (superseded by a concurrent \
                     publish)"
                );
                return false;
            }
            Err(None) => {
                // The primary slot is genuinely empty — `target` was never
                // promoted to "current" (e.g. found only via
                // `peer_current_connection_snapshot`'s address/alias
                // fallback). No concurrent publish superseded it (that would
                // show up as `Some(other)` above), so there is nothing to
                // protect by declining: proceed with `target`'s own
                // instance-scoped teardown below.
                debug!(
                    peer_id = %peer_id,
                    addr = %target.addr,
                    "instance-scoped disconnect target was never the peer's \"current\" \
                     session (found only via an address/alias fallback); proceeding with its \
                     own instance-scoped teardown"
                );
            }
        }

        let stream_instance_id = target
            .stream_handle
            .as_ref()
            .map(|handle| handle.instance_id());
        info!(
            peer_id = %peer_id,
            addr = %target.addr,
            direction = ?target.direction,
            stream_instance_id = ?stream_instance_id,
            reason = "disconnect_by_peer_id",
            "transport_session_removed"
        );
        crate::lifecycle::record_transport_event(
            crate::lifecycle::TransportLifecycleEvent::SessionRemoved {
                peer: peer_id.clone(),
                addr: target.addr,
                direction: match target.direction {
                    ConnectionDirection::Inbound => crate::lifecycle::TransportDirection::Inbound,
                    ConnectionDirection::Outbound => crate::lifecycle::TransportDirection::Outbound,
                },
                reason: crate::lifecycle::SessionRemovalReason::DisconnectByPeerId,
            },
        );

        // Mirror the clear onto the secondary `connections_by_peer` index —
        // again instance-scoped: only the entry that still points at
        // `target` is removed, via `remove_if_sync`'s single-bucket-lock
        // compare-and-remove, never a blanket peer-id-keyed removal that
        // could delete a newer instance already reinserted under the same
        // `peer_id`.
        routing_changed |= self
            .connections_by_peer
            .remove_if_sync(peer_id, |v| Arc::ptr_eq(v, target))
            .is_some();

        // Remove EVERY `connections_by_addr` alias of THIS instance. An
        // accepted inbound is commonly indexed under both its
        // advertised/bind address and its ephemeral socket address, and
        // both must go — leaving one behind is a zombie alias: a later
        // socket-failure cleanup that lands on it double-decrements
        // accounting, and direct lookups by that address observe a dead
        // connection. Each removal is its own atomic, per-key
        // compare-and-remove (`remove_if_sync` holds one bucket lock across
        // the identity check and the removal); a blanket peer-id-keyed
        // sweep (as `disconnect_connection_by_peer_id` does) is exactly
        // wrong here, since `target` and a brand-new candidate that has
        // already superseded it often share the same configured/dial
        // address, and a sweep keyed on peer identity would collaterally
        // delete the NEW connection's own, already-correct address entry.
        let mut candidate_addrs: Vec<SocketAddr> = Vec::new();
        self.connections_by_addr.iter_sync(|addr, v| {
            if Arc::ptr_eq(v, target) {
                candidate_addrs.push(*addr);
            }
            true
        });
        for addr in candidate_addrs {
            let removed = self
                .connections_by_addr
                .remove_if_sync(&addr, |v| Arc::ptr_eq(v, target))
                .is_some();
            if removed {
                routing_changed = true;
                self.clear_address_route_if_retired(addr, target);
            }
        }

        self.release_counted_connection(target);

        // H-004: Abort background tasks (writer, reader) to prevent resource leaks.
        self.abort_retired_connection(target, Some(peer_id));
        if routing_changed {
            self.mark_routing_changed();
        }
        true
    }

    /// Retire a specific, address-indexed connection INSTANCE identified by
    /// its stream-handle `instance_id`, without touching whatever is
    /// currently indexed for the peer.
    ///
    /// This exists for the socket-failure path
    /// (`GossipRegistry::handle_peer_connection_failure`): once a fresh
    /// connection has been reindexed under the same bind address as an older,
    /// now-superseded link, the caller cannot safely name the failed
    /// connection by address alone — a plain address relookup would return
    /// the NEW instance, not the one whose IO task actually exited. The
    /// caller instead threads through the `instance_id` captured directly
    /// from the failing stream handle, and this does a single atomic
    /// compare-and-remove keyed on that id: `connections_by_addr` is only
    /// cleared at `addr` if the entry found there is *still* the failed
    /// instance. If a newer connection has already taken that slot, the
    /// removal is declined and the newer connection is left completely
    /// untouched.
    pub(crate) fn remove_connection_instance_by_id(
        &self,
        addr: SocketAddr,
        instance_id: u64,
    ) -> Option<Arc<LockFreeConnection>> {
        let peer_id_at_addr = self.addr_to_peer_id.read_sync(&addr, |_, v| v.clone());

        let removed = self.connections_by_addr.remove_if_sync(&addr, |v| {
            v.stream_handle.as_ref().map(|handle| handle.instance_id()) == Some(instance_id)
        });
        let (_, connection) = removed?;

        self.clear_address_route_if_retired(addr, &connection);

        // The same instance may also be indexed under other aliases (e.g. an
        // inbound's ephemeral socket address alongside its bind address).
        // Sweep and remove every alias that still points at THIS Arc.
        let mut alias_addrs: Vec<SocketAddr> = Vec::new();
        self.connections_by_addr.iter_sync(|alias_addr, v| {
            if Arc::ptr_eq(v, &connection) {
                alias_addrs.push(*alias_addr);
            }
            true
        });
        for alias_addr in alias_addrs {
            let removed_alias = self
                .connections_by_addr
                .remove_if_sync(&alias_addr, |v| Arc::ptr_eq(v, &connection))
                .is_some();
            if removed_alias {
                self.clear_address_route_if_retired(alias_addr, &connection);
            }
        }

        // This instance is, by the caller's contract, already known to be
        // superseded — never the peer session's current connection. Clear
        // the session's current-connection slot ONLY in the defensive case
        // where it still literally points at this exact Arc. This MUST be a
        // single atomic compare-and-clear (the same
        // `PeerSession::compare_and_clear_current_connection` primitive
        // `disconnect_connection_instance` uses), never the
        // check-then-unconditional-clear idiom `clear_current_peer_connection_if_matches`
        // used to perform here: that idiom reads current, ptr_eq-compares it
        // to `connection`, and only afterward (past a log line and a
        // lifecycle-event construction — a real gap) stores `None`
        // unconditionally. A fresh publish for this peer landing in that gap
        // was clobbered — a collateral-teardown/reconnect-thrash race
        // reopened through this one call site. The CAS
        // closes the gap completely: it either finds `connection` still
        // installed and atomically clears it, or finds something else — a
        // concurrent publish already superseded it — and leaves the slot
        // untouched. The `connections_by_peer` removal is likewise mirrored
        // from `disconnect_connection_instance`: a conditional,
        // identity-scoped `remove_if_sync`, performed ONLY when the CAS
        // actually cleared the slot, never an unconditional
        // peer-id-keyed removal that could delete a newer instance already
        // reinserted under the same `peer_id`.
        if let Some(peer_id) = peer_id_at_addr.as_ref() {
            let cleared = self
                .peer_sessions
                .read_sync(peer_id, |_, session| {
                    session.compare_and_clear_current_connection(&connection)
                })
                .unwrap_or(false);
            if cleared {
                let stream_instance_id = connection
                    .stream_handle
                    .as_ref()
                    .map(|handle| handle.instance_id());
                info!(
                    peer_id = %peer_id,
                    addr = %connection.addr,
                    direction = ?connection.direction,
                    stream_instance_id = ?stream_instance_id,
                    reason = "current_connection_cleared",
                    "transport_session_removed"
                );
                crate::lifecycle::record_transport_event(
                    crate::lifecycle::TransportLifecycleEvent::SessionRemoved {
                        peer: peer_id.clone(),
                        addr: connection.addr,
                        direction: match connection.direction {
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
                    .remove_if_sync(peer_id, |v| Arc::ptr_eq(v, &connection));
            }
        }

        self.release_counted_connection(&connection);
        self.abort_retired_connection(&connection, peer_id_at_addr.as_ref());
        self.mark_routing_changed();
        Some(connection)
    }

    /// Peer-identity-aware variant of [`Self::remove_connection_instance_by_id`]
    /// for callers (ask-timeout recovery, ask-cancellation eviction) that
    /// already know which peer the failing instance belongs to, and so must
    /// not depend on `addr_to_peer_id[addr]` still holding that peer's alias
    /// to clear its current session.
    ///
    /// `remove_connection_instance_by_id` derives the peer id to clear
    /// `peer_sessions`/`connections_by_peer` for from `addr_to_peer_id[addr]`
    /// — read BEFORE the address-indexed removal even runs. If that alias
    /// row is missing or already stale (e.g. raced by an unrelated reindex,
    /// or simply never re-added after some earlier cleanup), current-session
    /// cleanup was silently skipped even when this instance genuinely was
    /// the peer's live session — leaving a dead current session published
    /// (`peer_sessions`/`connections_by_peer` still pointing at a
    /// disconnected/exited stream). Threading the caller's own `peer_id`
    /// closes that gap without reopening the address-vs-identity hole this
    /// whole file exists to close: it never trusts `peer_id` blindly to
    /// evict "whatever is currently indexed" — it only ever acts on the
    /// connection instance actually identified by `instance_id`.
    ///
    /// Resolution of the target `Arc` is itself alias-independent: it is
    /// whatever is indexed at `addr` if that still matches `instance_id`,
    /// OR — if `addr` no longer matches (e.g. the alias metadata is stale) —
    /// whatever is the peer's current session, but ONLY if THAT also matches
    /// `instance_id`. A concurrently reconnected FRESH session for the same
    /// peer is a different `Arc`/instance id and is therefore never matched,
    /// never touched, regardless of which branch resolves the target.
    ///
    /// Once resolved, teardown prefers the fully identity-scoped
    /// [`Self::disconnect_connection_instance`] (CAS-clears `peer_sessions`
    /// by `Arc` identity, mirrors into `connections_by_peer`, and sweeps
    /// every `connections_by_addr` alias by `Arc` identity — no
    /// `addr_to_peer_id` dependency at all). If the target was NOT (or is no
    /// longer) the peer's current session — e.g. already superseded before
    /// this call — that CAS declines harmlessly, and this falls back to the
    /// address-keyed [`Self::remove_connection_instance_by_id`] to retire
    /// the still address-indexed, non-current instance without touching the
    /// peer's actual current session.
    pub(crate) fn remove_connection_instance_for_peer(
        &self,
        peer_id: &crate::PeerId,
        addr: SocketAddr,
        instance_id: u64,
    ) -> Option<Arc<LockFreeConnection>> {
        let matches_instance = |conn: &Arc<LockFreeConnection>| {
            conn.stream_handle.as_ref().map(|h| h.instance_id()) == Some(instance_id)
        };

        let by_addr = self
            .connections_by_addr
            .read_sync(&addr, |_, v| v.clone())
            .filter(matches_instance);
        let target = match by_addr.or_else(|| {
            self.peer_sessions
                .read_sync(peer_id, |_, session| session.current_connection())
                .flatten()
                .filter(matches_instance)
        }) {
            Some(target) => target,
            None => {
                // `instance_id` is no longer reachable by `Arc` through
                // EITHER the addr index or the peer's current slot — it was
                // already displaced from both (e.g. a same-address reconnect
                // reindexed `addr` under a fresh instance and concurrently
                // published over the peer's current slot before this
                // ask-timeout/hard-fault eviction got here). Nothing above
                // can find it to run its own release, so its
                // `counted_instances` marker would otherwise be permanently
                // orphaned — a capacity leak. Release it directly by id,
                // mirroring the exact `release_displaced_connection_count`
                // idiom `retire_lost_cas_matched_instance` and the IO-exit
                // superseded-exit fallback already use for this shape. Safe
                // / idempotent: `release_counted_instance`'s
                // `counted_instances` removal only decrements if the marker
                // is still actually present, so this is a no-op if some
                // other path already released it, and never
                // double-decrements a live/current instance's own marker
                // (only `instance_id`'s own is ever touched here).
                self.release_displaced_connection_count(instance_id);
                return None;
            }
        };

        if self.disconnect_connection_instance(peer_id, &target) {
            return Some(target);
        }

        // `target` was not (or no longer) the current session for `peer_id`
        // — already superseded by the time we got here. It may still be
        // address-indexed (matched purely by `instance_id`, never merely by
        // `peer_id`); retire it there without touching whatever the peer's
        // actual current session now is.
        self.remove_connection_instance_by_id(addr, instance_id)
    }

    /// Release the `connection_counter` contribution of `instance_id`, an
    /// instance the caller has confirmed is superseded/displaced, in the one
    /// case `remove_connection_instance_by_id` itself cannot decrement for:
    /// when that call returns `None` because the instance is no longer the
    /// entry indexed at `addr` at all (e.g. a fresh reconnect already
    /// reindexed the same bind address before the failed instance's
    /// teardown could run).
    ///
    /// Routed through [`Self::release_counted_instance`] rather than an
    /// unconditional decrement: `instance_id` here is frequently ALSO
    /// reachable through a completely different teardown path racing this
    /// one (e.g. a `ReplaceExisting` tie-break already retired the very same
    /// instance via `disconnect_connection_instance` moments earlier, or a
    /// superseded IO-task exit is deciding this concurrently). The
    /// `counted_instances` table makes whichever caller notices first the
    /// one that actually decrements — a caller for an instance already
    /// released (or, for a rejected candidate, never counted at all) safely
    /// observes nothing to release.
    pub(crate) fn release_displaced_connection_count(&self, instance_id: u64) {
        self.release_counted_instance(instance_id);
    }

    /// Retire a FAILED connection instance identified directly by its own
    /// `Arc` (`current`) after `disconnect_connection_instance(peer_id,
    /// current)` has already declined (CAS loss): a fresh session for this
    /// peer was published between the caller's snapshot and that CAS, so
    /// `peer_sessions`/`connections_by_peer` already correctly point at the
    /// fresh winner and must NOT be touched here. `current` — the failed
    /// instance — was never retired by anything else, though: its address
    /// aliases and `connection_counter` contribution are still outstanding
    /// and must be released here, by `current`'s own identity, without going
    /// anywhere near the peer-keyed indices the fresh winner now occupies.
    ///
    /// First tries the address-keyed, single-alias-plus-sweep path
    /// (`remove_connection_instance_by_id`), which also decrements the
    /// counter when it succeeds. That call's own internal sweep can only run
    /// once it has found `current` still indexed at `current.addr` in the
    /// first place, though — if the fresh publish's own reindexing already
    /// displaced `current` from `current.addr` too (e.g. a same-bind-address
    /// takeover), that lookup finds nothing and returns `None` before ever
    /// reaching its alias sweep. In that case this falls back to an
    /// identity-only sweep of every `connections_by_addr` entry that still
    /// points at `current` by `Arc::ptr_eq`, then performs the compensating
    /// `release_displaced_connection_count(failed_instance_id)` release: if
    /// no other path has raced this one and already released `current`'s
    /// count, this is the one that does; if one has (e.g. a concurrent
    /// `ReplaceExisting` already retired the same instance by
    /// `disconnect_connection_instance`), this observes the count already
    /// released and is a safe no-op.
    ///
    /// Callers must invoke this exactly once per lost
    /// `disconnect_connection_instance` CAS — never when that CAS succeeded
    /// (it already released the counter and swept aliases itself).
    pub(crate) fn retire_lost_cas_matched_instance(
        &self,
        current: &Arc<LockFreeConnection>,
        failed_instance_id: u64,
    ) {
        if self
            .remove_connection_instance_by_id(current.addr, failed_instance_id)
            .is_some()
        {
            return;
        }

        let mut alias_addrs: Vec<SocketAddr> = Vec::new();
        self.connections_by_addr.iter_sync(|addr, v| {
            if Arc::ptr_eq(v, current) {
                alias_addrs.push(*addr);
            }
            true
        });
        let retired_peer_id = current
            .authenticated_peer_id
            .as_ref()
            .or(current.embedded_peer_id.as_ref());
        for addr in alias_addrs {
            let removed = self
                .connections_by_addr
                .remove_if_sync(&addr, |v| Arc::ptr_eq(v, current))
                .is_some();
            if removed && !self.address_has_successor(addr, current) {
                let _ = self.addr_to_peer_id.remove_if_sync(&addr, |owner| {
                    retired_peer_id.is_none_or(|peer| owner == peer)
                });
                if !self.connections_by_addr.contains_sync(&addr) {
                    self.clear_capabilities_for_addr(&addr);
                }
            }
        }

        self.release_displaced_connection_count(failed_instance_id);
        self.abort_retired_connection(current, None);
    }

    /// Retire a connection instance without cancelling a surviving live
    /// sibling's asks on the shared session `CorrelationTracker`.
    ///
    /// When a different live `current_connection` exists for the peer and
    /// shares `connection`'s tracker Arc, calls `abort_tasks_keep_correlation`
    /// (which still cancels asks tagged with *this* instance's `instance_id`
    /// so dead-socket `no_timeout` asks never hang). Otherwise falls through
    /// to `abort_tasks()` so final teardown cancels every slot.
    fn abort_retired_connection(
        &self,
        connection: &Arc<LockFreeConnection>,
        peer_id_hint: Option<&crate::PeerId>,
    ) {
        let peer_id = peer_id_hint
            .or(connection.authenticated_peer_id.as_ref())
            .or(connection.embedded_peer_id.as_ref());
        let shares_with_live_current = peer_id
            .and_then(|pid| {
                self.peer_sessions
                    .read_sync(pid, |_, session| session.current_connection())
                    .flatten()
            })
            .is_some_and(|current| {
                !Arc::ptr_eq(&current, connection)
                    && current.has_live_stream()
                    && current.shares_correlation_tracker(connection)
            });
        if shares_with_live_current {
            connection.abort_tasks_keep_correlation();
        } else {
            connection.abort_tasks();
        }
    }

    /// Choose the least-recently-used connection eligible for eviction when
    /// the pool is at capacity.
    ///
    /// Live healthy current peer sessions (and required cluster peers) are
    /// NEVER selected: only dead/closed entries or superseded stale aliases
    /// (whose peer already owns a different live `current_connection`) are
    /// eligible. Dead/closed entries are preferred ahead of superseded ones.
    /// When no eligible victim exists this returns `None` and the soft pool cap
    /// flexes rather than tearing down a healthy live session.
    fn select_lru_eviction_victim_instance(
        &self,
        allow_superseded: bool,
    ) -> Option<(SocketAddr, Arc<LockFreeConnection>)> {
        let mut oldest_dead: Option<(SocketAddr, Arc<LockFreeConnection>, usize)> = None;
        let mut oldest_superseded: Option<(SocketAddr, Arc<LockFreeConnection>, usize)> = None;
        self.connections_by_addr.iter_sync(|addr, conn| {
            let is_required = conn
                .authenticated_peer_id
                .as_ref()
                .is_some_and(|pid| self.is_required_peer(pid))
                || conn
                    .embedded_peer_id
                    .as_ref()
                    .is_some_and(|pid| self.is_required_peer(pid))
                || self
                    .addr_to_peer_id
                    .read_sync(addr, |_, pid| self.is_required_peer(pid))
                    .unwrap_or(false);
            if is_required {
                // Required cluster peer — not an eviction candidate.
                return true;
            }
            let last_used = conn.last_used.load(Ordering::Acquire);
            if !conn.has_live_stream() {
                match oldest_dead {
                    None => oldest_dead = Some((*addr, conn.clone(), last_used)),
                    Some((_, _, best_last_used)) if last_used < best_last_used => {
                        oldest_dead = Some((*addr, conn.clone(), last_used));
                    }
                    _ => {}
                }
                return true;
            }
            if !allow_superseded {
                return true;
            }
            // Live open connection: only eligible if it has been superseded by
            // a DIFFERENT live current session for the same peer.
            let peer_id = conn
                .authenticated_peer_id
                .as_ref()
                .or(conn.embedded_peer_id.as_ref())
                .cloned()
                .or_else(|| self.addr_to_peer_id.read_sync(addr, |_, pid| pid.clone()));
            let is_superseded = peer_id.is_some_and(|pid| {
                self.peer_sessions
                    .read_sync(&pid, |_, session| session.current_connection())
                    .flatten()
                    .is_some_and(|current| !Arc::ptr_eq(&current, conn) && current.has_live_stream())
            });
            if is_superseded {
                match oldest_superseded {
                    None => oldest_superseded = Some((*addr, conn.clone(), last_used)),
                    Some((_, _, best_last_used)) if last_used < best_last_used => {
                        oldest_superseded = Some((*addr, conn.clone(), last_used));
                    }
                    _ => {}
                }
            }
            true
        });
        oldest_dead
            .or(oldest_superseded)
            .map(|(addr, conn, _)| (addr, conn))
    }

    fn evict_lru_victim_instance(
        &self,
        addr: SocketAddr,
        victim: &Arc<LockFreeConnection>,
    ) -> bool {
        let victim_peer_id = victim
            .authenticated_peer_id
            .as_ref()
            .or(victim.embedded_peer_id.as_ref());
        let superseded = if let Some(peer_id) = victim_peer_id {
            if self.disconnect_connection_instance(peer_id, victim) {
                return true;
            }
            // The peer's primary session slot is already owned by a newer
            // connection instance, so `disconnect_connection_instance`
            // declined without removing this stale alias from
            // `connections_by_addr`. Fall through to retire only this exact
            // superseded instance at `addr`, preserving the newer active
            // session and its shared correlation tracker.
            true
        } else {
            false
        };
        let removed = self
            .connections_by_addr
            .remove_if_sync(&addr, |current| Arc::ptr_eq(current, victim))
            .is_some();
        if removed {
            if !self.address_has_successor(addr, victim) {
                let _ = self.addr_to_peer_id.remove_if_sync(&addr, |owner| {
                    !self.connections_by_addr.contains_sync(&addr)
                        && victim_peer_id.is_none_or(|peer_id| owner == peer_id)
                });
                if !self.connections_by_addr.contains_sync(&addr)
                    && !self.addr_to_peer_id.contains_sync(&addr)
                {
                    self.clear_capabilities_for_addr(&addr);
                }
            }
            self.release_counted_connection(victim);
            victim.set_state(ConnectionState::Disconnected);
            if superseded {
                victim.abort_tasks_keep_correlation();
            } else {
                victim.abort_tasks();
            }
            self.mark_routing_changed();
        }
        removed
    }

    #[cfg(test)]
    fn select_lru_eviction_victim(&self) -> Option<SocketAddr> {
        self.select_lru_eviction_victim_instance(true)
            .map(|(addr, _)| addr)
    }

    /// Decrement the connection counter by exactly one.
    ///
    /// Deliberately a plain, unconditional `fetch_sub` — NOT a `saturating`
    /// clamp at zero. Every decrement here is paired with exactly one prior
    /// or still-pending increment (see [`Self::count_in_new_instance`] /
    /// [`Self::release_counted_instance`]), but the increment and decrement
    /// of a given pair can observably land in either order under a
    /// concurrent teardown racing a fresh count-in for the same instance: a
    /// release that wins the race decrements before its counterpart's
    /// increment lands. At a baseline of zero that means this call must be
    /// able to drive the counter transiently negative — clamping that dip to
    /// zero (the previous behavior) silently swallows the paired decrement,
    /// so the counterpart's later increment leaks a permanent phantom count
    /// with no marker left to ever release it again. A plain `fetch_sub`
    /// nets the pair back to the correct total regardless of ordering,
    /// because addition and subtraction on `AtomicIsize` commute; the
    /// transient negative read is safe here because the only consumer of
    /// this counter (`add_lock_free_connection`'s `>= max_connections`
    /// admission check) only ever cares about the count being at or over
    /// capacity, never about it dipping below zero.
    fn decrement_connection_counter(&self) {
        self.connection_counter.fetch_sub(1, Ordering::AcqRel);
    }

    /// Claim `instance_id`'s ownership marker in `counted_instances`.
    /// Returns `true` only when this call is the one that newly created the
    /// entry (a plain `insert`, never an `upsert`) — the single
    /// linearization point every count-in site gates its
    /// `connection_counter` increment on, via [`Self::count_in_new_instance`].
    /// A caller that observes `false` (the entry already existed) must NEVER
    /// also increment: doing so would be the double-count this insert-gated
    /// design exists to prevent. In production every `instance_id` is
    /// generated fresh per stream handle, so this only ever returns `false`
    /// if this exact instance is (incorrectly) counted twice — a bug in the
    /// caller, not a race this function needs to tolerate silently.
    fn mark_instance_counted(&self, instance_id: u64) -> bool {
        self.counted_instances.insert_sync(instance_id, ()).is_ok()
    }

    /// Pair a newly-created instance's `connection_counter` contribution
    /// with its `counted_instances` ownership marker, race-free under any
    /// interleaving with a concurrent release.
    ///
    /// This is the ONLY way `connection_counter` is ever incremented in
    /// production (`add_connection_by_peer_id`, `finish_indexing_accepted_connection`,
    /// and `finalize_new_outbound_connection`'s non-reject paths all funnel
    /// through this): the marker insert is the linearization point, and the
    /// increment happens if-and-only-if this call's insert is the one that
    /// newly created it. `add_lock_free_connection` is the one exception —
    /// its increment is an eager admission-gate reservation taken before an
    /// `instance_id` even exists, so it cannot go through this helper; see
    /// its own comment for why that early reservation is still race-free.
    ///
    /// Fires [`crate::lifecycle::TransportLifecycleEvent::ConnectionCountMarkerAttempt`]
    /// immediately before the marker insert so tests can deterministically
    /// pin a concurrent release into the exact pairing point.
    ///
    /// Closes the review finding at its root: previously, sites bumped
    /// `connection_counter` first and inserted the marker afterward, so a
    /// concurrent teardown landing in that gap found no marker to release,
    /// and the marker inserted moments later over an already-evicted
    /// connection was orphaned — a permanent leak. With the marker as the
    /// gate, EVERY increment is paired with a `counted_instances` entry at
    /// the instant it happens: a release racing anywhere before or after
    /// this call either finds nothing yet (and correctly declines to
    /// decrement, since this call's `fetch_add` — which always follows a
    /// successful insert — has not landed yet either) or removes the entry
    /// this call just inserted and decrements to match. Either ordering
    /// nets to the same correct total, because `fetch_add`/`fetch_sub` are
    /// commutative and each is strictly gated on its own map mutation
    /// succeeding.
    ///
    /// Returns `false` when terminal close refused the count; the instance is
    /// then never counted, so there is nothing for any teardown to release.
    /// The permit spans marker insert and increment, so a close racing this
    /// pair either refuses it or sweeps (and releases) the finished pair.
    fn count_in_new_instance(&self, instance_id: u64) -> bool {
        let Some(_permit) = self.begin_publication() else {
            return false;
        };
        crate::lifecycle::record_transport_event(
            crate::lifecycle::TransportLifecycleEvent::ConnectionCountMarkerAttempt { instance_id },
        );
        if self.mark_instance_counted(instance_id) {
            crate::lifecycle::record_transport_event(
                crate::lifecycle::TransportLifecycleEvent::ConnectionCountIncrementAttempt {
                    instance_id,
                },
            );
            self.connection_counter.fetch_add(1, Ordering::AcqRel);
        }
        true
    }

    /// Release `instance_id`'s `connection_counter` contribution exactly
    /// once, no matter which teardown path ends up calling this for a given
    /// instance, and no matter whether that instance is still reachable
    /// through any index (`connections_by_addr`, `connections_by_peer`,
    /// `peer_sessions`) at all.
    ///
    /// A single `remove_sync` on `counted_instances` is the entire
    /// mechanism: it is one atomic remove-and-test-existence per key, so of
    /// any number of concurrent or sequential callers passing the same
    /// `instance_id` — a normal teardown path that found-and-removed the
    /// instance from its index, a compensating release for one that was
    /// already displaced from its index by something else, and a
    /// superseded-exit fallback that raced either of those — EXACTLY ONE
    /// observes the entry present and performs the compensating
    /// `decrement_connection_counter`; every other caller, including one for
    /// an instance that was never counted in the first place (a rejected
    /// outbound candidate), observes it already gone and does nothing. This
    /// is what makes releases exactly-once and closes both failure classes
    /// at once: no leaked count (whichever teardown path notices a counted
    /// instance first releases it) and no underflow (an instance that was
    /// never counted, or whose count was already released by a different
    /// path, can never be decremented a second — or first — time).
    pub(crate) fn release_counted_instance(&self, instance_id: u64) {
        if self.counted_instances.remove_sync(&instance_id).is_some() {
            self.decrement_connection_counter();
        }
    }

    /// Convenience wrapper over [`Self::release_counted_instance`] for
    /// connection-Arc-shaped callers (most pool-internal teardown paths):
    /// releases the exact instance identified by `connection`'s own stream
    /// handle, or does nothing if `connection` never had one (never counted).
    fn release_counted_connection(&self, connection: &Arc<LockFreeConnection>) {
        if let Some(instance_id) = connection.stream_handle.as_ref().map(|h| h.instance_id()) {
            self.release_counted_instance(instance_id);
        }
    }

    /// Raw admission-gate counter (`add_lock_free_connection`'s
    /// `connection_count >= max_connections` check), exposed read-only for
    /// tests that must observe it staying balanced across
    /// publish/teardown/failover cycles — see
    /// `superseded_same_addr_failover_does_not_leak_connection_counter`.
    ///
    /// Clamped to zero at the read boundary: the underlying counter is
    /// signed (see its field doc) so a concurrent, still-in-flight
    /// increment/decrement pairing can be transiently negative, but every
    /// steady-state read a test cares about — after all racing operations in
    /// that test have completed — is never negative in a correct
    /// implementation, so this conversion never masks a real bug in
    /// steady-state assertions.
    #[cfg(test)]
    pub(crate) fn raw_connection_counter(&self) -> usize {
        self.connection_counter.load(Ordering::Acquire).max(0) as usize
    }

    /// Unclamped, signed view of the same counter as
    /// [`Self::raw_connection_counter`], for tests whose steady-state
    /// baseline is itself zero (or otherwise cannot be distinguished from an
    /// unfixed underflow by the clamped `usize` view above): a genuine
    /// double-decrement/undercount regression leaves the counter at a
    /// negative steady-state value, which `raw_connection_counter`'s
    /// `.max(0)` clamp would silently present as an indistinguishable `0`.
    /// Tests asserting an exact steady-state count — especially a baseline
    /// of `0` — must assert against this signed value instead, so that a
    /// negative regression fails loudly rather than reading as a correct
    /// zero balance.
    #[cfg(test)]
    pub(crate) fn raw_connection_counter_signed(&self) -> isize {
        self.connection_counter.load(Ordering::Acquire)
    }

    /// Get connection count - lock-free operation
    pub fn connection_count(&self) -> usize {
        let mut count = 0usize;
        self.peer_sessions.iter_sync(|_, session| {
            if session
                .current_connection()
                .map(|conn| conn.is_connected())
                .unwrap_or(false)
            {
                count += 1;
            }
            true
        });
        count
    }

    /// Get all connected peers - lock-free operation
    pub fn get_connected_peers(&self) -> Vec<SocketAddr> {
        let mut peers: Vec<SocketAddr> = Vec::new();
        self.connections_by_addr.iter_sync(|addr, conn| {
            if conn.is_connected() {
                peers.push(*addr);
            }
            true
        });
        peers
    }

    /// Remove a connection observed dead at `addr` without deleting a
    /// successor published there after the observation.
    fn remove_observed_dead_connection(&self, addr: SocketAddr, conn: &Arc<LockFreeConnection>) {
        if let Some(instance_id) = conn.stream_handle.as_ref().map(|h| h.instance_id()) {
            let _ = self.remove_connection_instance_by_id(addr, instance_id);
        } else if self
            .connections_by_addr
            .remove_if_sync(&addr, |current| Arc::ptr_eq(current, conn))
            .is_some()
        {
            self.clear_address_route_if_retired(addr, conn);
            self.release_counted_connection(conn);
            conn.abort_tasks();
            self.mark_routing_changed();
        }
    }
}
