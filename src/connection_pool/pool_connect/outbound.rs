impl<T> ConnectionPool<T> {
    /// Get or create a persistent connection to a peer
    /// Fast path: Check for existing connection without creating new ones
    pub fn get_existing_connection(&self, addr: SocketAddr) -> Option<ConnectionHandle<T>> {
        let _current_time = current_timestamp();

        let conn = self
            .connections_by_addr
            .read_sync(&addr, |_, v| v.clone())?;
        let dead = if conn.stream_handle.is_some() {
            !conn.has_live_stream()
        } else {
            !conn.is_connected()
        };
        if dead {
            debug!(addr = %addr, "removing disconnected connection");
            conn.set_state(ConnectionState::Disconnected);
            self.remove_observed_dead_connection(addr, &conn);
            return None;
        }

        conn.update_last_used();
        debug!(addr = %addr, "using existing persistent connection (fast path)");

        // Look up peer_id to get shared correlation tracker.
        self.make_connection_handle(addr, &conn)
    }

    /// Get or create a connection to a peer by its ID
    pub(crate) async fn get_connection_to_peer(
        &self,
        peer_id: &crate::PeerId,
    ) -> Result<ConnectionHandle<T>> {
        debug!(
            "CONNECTION POOL: get_connection_to_peer called for peer '{}'",
            peer_id
        );

        let addr = self.get_configured_peer_addr(peer_id).ok_or_else(|| {
            crate::GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                format!("No address configured for peer '{}'", peer_id),
            ))
        })?;

        self.get_connection_to_peer_at(peer_id, addr).await
    }

    /// Resolves the peer's required/configured address and dials/reuses a
    /// connection to it, atomically -- both happen against the SAME lookup,
    /// with no `.await` between resolving `addr` and using it. The
    /// attempted address is always returned alongside the dial result,
    /// including on failure, so a caller never needs its own separate,
    /// independently re-resolved read of the same pool state to learn what
    /// was attempted: a concurrent repin between a caller's own pre-read
    /// and this call actually running used to leave the caller
    /// attributing the outcome to a since-superseded address. `None` only
    /// when no required/configured address exists for this peer at all --
    /// nothing was resolved, and nothing was attempted.
    pub(crate) async fn get_connection_to_required_peer(
        &self,
        peer_id: &crate::PeerId,
    ) -> (
        Option<crate::registry::AttemptedRoute>,
        Result<ConnectionHandle<T>>,
    ) {
        let Some(addr) = self
            .get_required_peer_addr(peer_id)
            .or_else(|| self.get_configured_peer_addr(peer_id))
        else {
            return (
                None,
                Err(crate::GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    format!("No required address configured for peer '{}'", peer_id),
                ))),
            );
        };

        let result = self.get_connection_to_peer_at(peer_id, addr).await;
        (Some(crate::registry::AttemptedRoute::new(addr)), result)
    }

    async fn get_connection_to_peer_at(
        &self,
        peer_id: &crate::PeerId,
        addr: SocketAddr,
    ) -> Result<ConnectionHandle<T>> {
        // First check if we already have any usable stream for this peer. This includes
        // inbound alias addresses, which are the preferred side for higher node IDs.
        if let Some(conn) = self.get_connection_by_peer_id(peer_id) {
            conn.update_last_used();
            let addr = conn.addr;
            if let Some(handle) = self.make_connection_handle(addr, &conn) {
                return Ok(handle);
            }
            return Err(crate::GossipError::Network(std::io::Error::other(
                "Connection exists but has no usable writer handle",
            )));
        }

        debug!(
            "CONNECTION POOL: Creating new connection to peer '{}' at {}",
            peer_id, addr
        );

        // Convert PeerId to GossipNodeId for TLS
        let node_id_for_tls = Some(peer_id.to_node_id());

        // Create the connection and store it by node ID
        // Pass the GossipNodeId so TLS can work even if gossip state doesn't have it yet
        let handle = self
            .get_connection_with_node_id(addr, node_id_for_tls)
            .await?;
        Ok(handle)
    }

    pub(crate) fn get_connected_connection_to_peer(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<ConnectionHandle<T>> {
        let conn = self.get_connection_by_peer_id(peer_id)?;
        let addr = conn.addr;
        conn.update_last_used();
        self.make_connection_handle(addr, &conn)
    }

    pub(crate) async fn get_connection(&self, addr: SocketAddr) -> Result<ConnectionHandle<T>> {
        self.get_connection_with_node_id_inner(addr, None, false)
            .await
    }

    /// Dial or reuse a connection to `addr` without re-pinning TLS SNI to a
    /// stale cached peer identity (`lookup_node_id` /
    /// `peer_capability_addr_to_node`) when no operator
    /// [`Self::configured_peer_id_for_addr`] pin exists.
    pub(crate) async fn get_connection_unpinned_address(
        &self,
        addr: SocketAddr,
    ) -> Result<ConnectionHandle<T>> {
        self.get_connection_with_node_id_inner(addr, None, true)
            .await
    }

    pub(crate) async fn get_connection_with_node_id(
        &self,
        addr: SocketAddr,
        node_id: Option<crate::GossipNodeId>,
    ) -> Result<ConnectionHandle<T>> {
        self.get_connection_with_node_id_inner(addr, node_id, false)
            .await
    }

    async fn get_connection_with_node_id_inner(
        &self,
        addr: SocketAddr,
        node_id: Option<crate::GossipNodeId>,
        skip_stale_addr_pin: bool,
    ) -> Result<ConnectionHandle<T>> {
        let _current_time = current_timestamp();
        // Debug logging removed for performance - these logs were too verbose
        // debug!("CONNECTION POOL: get_connection called on pool at {:p} for {}", self as *const _, addr);
        // debug!("CONNECTION POOL: This pool instance has {} connections stored", self.connections_by_addr.len());

        // Extract what we need before any await points to avoid Send issues
        let max_connections = self.max_connections;
        let connection_timeout = self.connection_timeout;
        let registry_weak = self.registry.load_full();

        let mut resolved_node_id = node_id;
        loop {
            if let Some(node_id) = resolved_node_id.as_ref() {
                let peer_id = crate::PeerId::from(node_id);
                if let Some(conn) = self.get_connection_by_peer_id(&peer_id) {
                    conn.update_last_used();
                    let addr = conn.addr;
                    if let Some(handle) = self.make_connection_handle(addr, &conn) {
                        return Ok(handle);
                    }
                    return Err(crate::GossipError::Network(std::io::Error::other(
                        "Connection exists but has no usable writer handle",
                    )));
                }
            }

            if let Some(conn) = self.connections_by_addr.read_sync(&addr, |_, v| v.clone()) {
                let identity_ok = match resolved_node_id.as_ref() {
                    Some(expected_node_id) => {
                        let expected_peer_id = crate::PeerId::from(expected_node_id);
                        self.connection_identity_compatible_with_peer(
                            addr,
                            &conn,
                            &expected_peer_id,
                        )
                    }
                    None => true,
                };
                if !identity_ok {
                    warn!(
                        addr = %addr,
                        expected_node_id = ?resolved_node_id.as_ref().map(|n| n.fmt_short()),
                        actual_authenticated = ?conn.authenticated_peer_id,
                        actual_embedded = ?conn.embedded_peer_id,
                        "CONNECTION POOL: Refusing to reuse address connection owned by a different peer"
                    );
                } else if conn.is_connected() {
                    if let Some(stream_handle) = conn.stream_handle.as_ref() {
                        if stream_handle.exit_flag.load(Ordering::Acquire) {
                            debug!(addr = %addr, "found closed stream handle, removing stale connection");
                            conn.set_state(ConnectionState::Disconnected);
                            self.remove_observed_dead_connection(addr, &conn);
                        } else {
                            conn.update_last_used();
                            debug!(addr = %addr, "found existing lock-free connection, reusing handle");

                            if let Some(handle) = self.make_connection_handle(addr, &conn) {
                                return Ok(handle);
                            }
                            return Err(crate::GossipError::Network(std::io::Error::other(
                                "Connection exists but has no usable writer handle",
                            )));
                        }
                    } else {
                        return Err(crate::GossipError::Network(std::io::Error::other(
                            "Connection exists but no stream handle",
                        )));
                    }
                } else {
                    debug!(addr = %addr, "removing disconnected connection");
                    self.remove_observed_dead_connection(addr, &conn);
                }
            }

            if resolved_node_id.is_none() {
                resolved_node_id = if skip_stale_addr_pin {
                    self.configured_peer_id_for_addr(&addr)
                        .map(|peer_id| peer_id.to_node_id())
                } else if let Some(registry_arc) = registry_weak.upgrade() {
                    registry_arc.lookup_node_id(&addr).await.or_else(|| {
                        registry_arc
                            .peer_capability_addr_to_node
                            .read_sync(&addr, |_, v| *v)
                    })
                } else {
                    None
                };
            }

            match self.acquire_outbound_dial_gate(addr) {
                OutboundDialLease::Leader(gate) => {
                    let mut gate_completion =
                        OutboundDialGateCompletion::new(self, addr, gate.clone());
                    let retry_session = resolved_node_id.as_ref().map(|node_id| {
                        self.get_or_create_peer_session(&crate::PeerId::from(node_id))
                    });
                    let retry_attempt = retry_session
                        .as_ref()
                        .map(|session| session.outbound_dial_retry.try_claim_attempt());
                    let claimed_attempt = retry_attempt.as_ref().and_then(|attempt| *attempt);
                    if retry_attempt.as_ref().is_some_and(Option::is_none) {
                        if let Some(handle) = retry_session
                            .as_ref()
                            .and_then(|session| self.reuse_published_connection(session))
                        {
                            gate_completion.finish(true);
                            return Ok(handle);
                        }
                        // This caller did not attempt a socket, so release the
                        // address ownership gate without extending the peer's
                        // failure streak/deadline.
                        gate_completion.finish(true);
                        return Err(crate::GossipError::Network(std::io::Error::new(
                            std::io::ErrorKind::WouldBlock,
                            "outbound retry floor active",
                        )));
                    }
                    if let (Some(session), Some(attempt)) =
                        (retry_session.as_ref(), claimed_attempt)
                    {
                        if let Some(handle) =
                            self.reuse_published_connection_after_retry_claim(session, attempt)
                        {
                            gate_completion.finish(true);
                            return Ok(handle);
                        }
                    }
                    let mut retry_completion =
                        retry_session
                            .as_ref()
                            .zip(claimed_attempt)
                            .map(|(session, attempt)| {
                                OutboundDialRetryGuard::new(Arc::clone(session), attempt)
                            });
                    let result = self
                        .connect_via_stream_with_options(
                            addr,
                            resolved_node_id,
                            max_connections,
                            connection_timeout,
                            registry_weak.clone(),
                            skip_stale_addr_pin,
                        )
                        .await;
                    if let (Some(session), Some(attempt)) = (retry_session, claimed_attempt) {
                        match &result {
                            Ok(_) => session.outbound_dial_retry.record_success(attempt),
                            Err(crate::GossipError::Network(error))
                                if matches!(
                                    error.kind(),
                                    std::io::ErrorKind::WouldBlock
                                        | std::io::ErrorKind::InvalidInput
                                ) =>
                            {
                                session.outbound_dial_retry.record_neutral(attempt)
                            }
                            Err(crate::GossipError::Shutdown) => {
                                session.outbound_dial_retry.record_neutral(attempt)
                            }
                            Err(_) => session.outbound_dial_retry.record_failure(attempt),
                        }
                    }
                    if let Some(completion) = retry_completion.as_mut() {
                        completion.disarm();
                    }
                    gate_completion.finish(result.is_ok());
                    return result;
                }
                OutboundDialLease::Follower(gate) => {
                    gate.wait().await;
                }
            }
        }
    }

    #[cfg(test)]
    async fn finalize_new_outbound_connection<S>(
        &self,
        addr: SocketAddr,
        stream: S,
        registry_weak: std::sync::Weak<GossipRegistry>,
        tofu_node_id: Option<crate::GossipNodeId>,
        local_session_addr: SocketAddr,
        fresh_session_node_id: Option<crate::GossipNodeId>,
    ) -> Result<ConnectionHandle<T>>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        self.finalize_new_outbound_connection_with_instance(
            addr,
            stream,
            registry_weak,
            tofu_node_id,
            local_session_addr,
            fresh_session_node_id,
            LockFreeStreamHandle::allocate_instance_id(),
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn finalize_new_outbound_connection_with_instance<S>(
        &self,
        addr: SocketAddr,
        stream: S,
        registry_weak: std::sync::Weak<GossipRegistry>,
        tofu_node_id: Option<crate::GossipNodeId>,
        // R-11: this specific outbound socket's own local ephemeral port --
        // unique per connection, unlike `addr` (the peer's fixed listening
        // port, shared by every connection we ever make to it). Threaded
        // into this connection's `ReadContext` so the receive path can tell
        // a redial's new connection apart from an old one still draining.
        local_session_addr: SocketAddr,
        // R-11: the identity this exact TLS handshake cryptographically
        // proved (derived from the live connection's own peer certificate
        // by the caller, before the stream was moved in here). `None` if
        // the handshake didn't yield one. Used to arm the sequence-reset
        // exemption, but ONLY once this candidate is confirmed below to be
        // the peer's live connection -- never for a candidate that loses
        // the tie-break, which would strand the exemption on a socket that
        // never becomes live.
        fresh_session_node_id: Option<crate::GossipNodeId>,
        connection_instance_id: u64,
        peer_caps: Option<crate::handshake::PeerCapabilities>,
    ) -> Result<ConnectionHandle<T>>
    where
        S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        // Determine peer ID (if known) before creating the stream handle.
        //
        // R2 (TLS identity binding): the identity the caller extracted from the
        // peer's signature-verified TLS certificate (`tofu_node_id`) is
        // cryptographic proof of who is actually on the wire, so it takes
        // precedence over the `addr -> peer` cache. That cache can be STALE after
        // a rekey/restart: if a different peer previously occupied this address,
        // an unpinned (placeholder-SNI) dial would otherwise bind the old
        // identity while the wire is cryptographically the new one, and the
        // per-message identity guard (which requires the frame's sender to equal
        // `embedded_peer_id`) would then black-hole every frame. The cached maps
        // are consulted only as a fallback for non-TLS paths that carry no cert
        // identity. The `addr -> peer` row is refreshed to the bound identity
        // below (see `addr_to_peer_id.upsert_sync`). Binding `embedded_peer_id`
        // is also what makes every subsequent per-message gossip frame on this
        // link cert-identity checked (the protocol guard requires
        // `embedded_peer_id.is_some()`); bootstrap dials previously left it
        // `None` and gossip on the link was never identity-checked.
        let peer_id_opt = tofu_node_id
            .as_ref()
            .map(crate::PeerId::from_public_key)
            .or_else(|| self.addr_to_peer_id.read_sync(&addr, |_, v| v.clone()))
            .or_else(|| {
                // Try reverse lookup: find peer ID that maps to this address.
                let mut found: Option<crate::PeerId> = None;
                self.peer_id_to_addr.iter_sync(|peer_id, peer_addr| {
                    if peer_addr == &addr {
                        found = Some(peer_id.clone());
                        return false;
                    }
                    true
                });
                found
            });

        let correlation_tracker = peer_id_opt
            .as_ref()
            .map(|peer_id| self.get_or_create_correlation_tracker(peer_id))
            .unwrap_or_else(CorrelationTracker::new);

        // Create lock-free connection for receiving
        let (buffer_config, schema_hash, read_context, response_writer) = registry_weak
            .upgrade()
            .map(|registry| {
                let response_writer = Arc::new(crate::ask_responder::ResponseWriter::new(addr));
                let read_context = ReadContext {
                    // Only the identity this exact TLS session's own peer
                    // certificate proved. `peer_id_opt` may come from an
                    // addr -> peer cache and is not evidence of who answers.
                    authenticated_peer_id: fresh_session_node_id
                        .as_ref()
                        .map(crate::PeerId::from_public_key)
                        .map(Arc::new),
                    streaming_state_handoff: None,
                    registry_weak: Arc::downgrade(&registry),
                    peer_addr: addr,
                    session_source: local_session_addr,
                    peer_id: peer_id_opt.clone(),
                    max_message_size: registry.config.max_message_size,
                    expected_schema_hash: registry.config.schema_hash,
                    aligned_pool: registry.connection_pool.aligned_bytes_pool(),
                    inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
                    response_correlation: Some(correlation_tracker.clone()),
                    response_writer: Some(response_writer.clone()),
                    tell_handler_sync: registry.actor_tell_handler_sync.load_full(),
                    tell_handler_sync_context: registry.actor_tell_handler_sync_context.load_full(),
                    ask_immediate_handler_sync: registry
                        .actor_ask_immediate_handler_sync
                        .load_full(),
                    ask_handler_sync: registry.actor_ask_handler_sync.load_full(),
                    sync_actor_handler: registry.actor_message_handler_sync.load_full(),
                };
                (
                    BufferConfig::default().with_ask_window(registry.config.ask_window),
                    registry.config.schema_hash,
                    Some(read_context),
                    Some(response_writer),
                )
            })
            .unwrap_or((BufferConfig::default(), None, None, None));
        let (stream_handle, writer_task_handle, reader_task_handle) =
            LockFreeStreamHandle::new_with_instance_id(
                stream,
                addr,
                ChannelId::Global,
                buffer_config,
                schema_hash,
                read_context,
                connection_instance_id,
                true,
            );
        let stream_handle = Arc::new(stream_handle);
        // Gate this handle's `write_routed_actor_ask` behind its own
        // identifying FullSync below (see `mark_identified`). Armed here,
        // before this handle is shared with anything else, so there is no
        // window in which a caller could observe the default "not gated"
        // state and enqueue a `RouteBind` ahead of the identify.
        stream_handle.begin_identify_gate();
        if let Some(response_writer) = response_writer.as_ref() {
            response_writer.bind_stream_handle(stream_handle.clone());
        }

        let mut conn = LockFreeConnection::new(addr, ConnectionDirection::Outbound);
        conn.peer_capabilities = peer_caps.or_else(|| {
            registry_weak
                .upgrade()
                .and_then(|registry| registry.peer_capabilities.read_sync(&addr, |_, caps| *caps))
        });
        conn.remote_boot_id = conn.peer_capabilities.map(|caps| caps.remote_boot_id);
        // R-11: outbound session_source is this socket's own local
        // ephemeral port (unique per connection), not the dial target
        // `addr` this instance was constructed with (the peer's fixed
        // listening port, shared by every connection ever made to it) --
        // see `ReadContext::session_source` and `LockFreeConnection::session_source`.
        conn.session_source = local_session_addr;
        conn.authenticated_peer_id = fresh_session_node_id
            .as_ref()
            .map(crate::PeerId::from_public_key);
        conn.stream_handle = Some(stream_handle.clone());
        conn.set_state(ConnectionState::Connected);
        conn.update_last_used();

        // Track the writer task handle (H-004).
        conn.task_tracker
            .set_writer(writer_task_handle.abort_handle());
        if let Some(reader_task_handle) = reader_task_handle {
            conn.task_tracker
                .set_reader(reader_task_handle.abort_handle());
        }

        // For outgoing connections, we might know the peer ID from configuration
        if let Some(peer_id) = peer_id_opt.clone() {
            // Use shared correlation tracker for this peer
            conn.correlation = Some(correlation_tracker.clone());
            conn.embedded_peer_id = Some(peer_id.clone());
            debug!(
                "CONNECTION POOL: Using shared correlation tracker for peer {:?} at {}",
                peer_id, addr
            );
        } else {
            // No peer ID yet, create a new correlation tracker
            // This will be replaced when we learn the peer ID from their FullSync message
            conn.correlation = Some(correlation_tracker.clone());
            debug!(
                "CONNECTION POOL: Created new correlation tracker for unknown peer at {}",
                addr
            );
        }

        let connection_arc = Arc::new(conn);

        // Snapshot any pre-existing rival for this peer BEFORE this candidate
        // is indexed by address/peer_id below, via the PURE
        // `peer_current_connection_snapshot` — never `get_connection_by_peer_id`.
        // Two independent reasons this must be a pure read:
        //
        // 1. (fixed earlier) `get_connection_by_peer_id`'s configured-address
        //    and alias fallbacks read straight out of `connections_by_addr` /
        //    `addr_to_peer_id`. Calling it *after* indexing this candidate
        //    risks it returning the brand new connection as its own
        //    "existing rival" — capturing the snapshot before the candidate
        //    is indexed closes that.
        // 2. `get_connection_by_peer_id` is ALSO not pure with respect to the
        //    candidate's own peer session: when the primary slot holds an
        //    unusable connection it self-heal-clears it as a side effect of
        //    being READ. A decision snapshot must never mutate — if a
        //    PREFERRED inbound is published for this peer in the internal
        //    check-then-clear gap of that self-heal, the unconditional clear
        //    erases the fresh session, `existing_before` comes back `None`,
        //    and the decision below proceeds as if there were no rival at
        //    all, recreating the exact collateral teardown this fixes. A
        //    pure snapshot can never trigger that clear in the first place,
        //    mutation or not.
        //
        // Capturing the rival here, while the candidate is still unindexed
        // and via a snapshot that cannot itself mutate anything, guarantees
        // the decision and any eviction below can only ever target the real
        // prior connection instance, never this new one and never a
        // concurrently published replacement destroyed by the snapshot
        // itself.
        let existing_before = peer_id_opt
            .as_ref()
            .and_then(|peer_id| self.peer_current_connection_snapshot(peer_id));

        if let Some(peer_id) = peer_id_opt.as_ref() {
            crate::lifecycle::record_transport_event(
                crate::lifecycle::TransportLifecycleEvent::OutboundFinalizeExistingSnapshotTaken {
                    peer: peer_id.clone(),
                    addr,
                },
            );
        }

        // P1-C: When a conflicting remote_boot_id incumbent exists, probe its
        // liveness BEFORE publishing this unaccepted candidate into
        // `connections_by_addr[addr]`. If the incumbent actively responds, we
        // reject this candidate without ever exposing it to address-keyed sends
        // or perturbing `connections_by_addr`.
        let boot_conflict_incumbent_alive: Option<bool> =
            match (peer_id_opt.as_ref(), existing_before.as_ref()) {
                (Some(_), Some(existing))
                    if has_conflicting_remote_boot(existing, &connection_arc) =>
                {
                    match registry_weak.upgrade() {
                        Some(registry) => {
                            Some(probe_incumbent_connection_liveness(&registry, existing).await)
                        }
                        None => None,
                    }
                }
                _ => None,
            };
        if boot_conflict_incumbent_alive == Some(true) {
            debug!(
                peer = %addr,
                peer_id = ?peer_id_opt,
                "outbound finalize rejected duplicate-boot candidate before address publication; live incumbent responded"
            );
            self.abort_retired_connection(&connection_arc, peer_id_opt.as_ref());
            return Err(crate::GossipError::ConnectionExists);
        }

        // Insert into the lock-free address index before spawning.  The
        // optional identity row and address index are one publication event;
        // in particular, an unresolved candidate must fence address-only
        // disconnect callback entry at this exact same-address write.
        if !self.publish_address_index(addr, connection_arc.clone(), peer_id_opt.as_ref()) {
            // Terminal close won the ordering point before this candidate was
            // ever indexed: nothing to unpublish, only its own IO to retire.
            connection_arc.abort_tasks();
            return Err(crate::GossipError::Shutdown);
        }
        if let Some(peer_id) = peer_id_opt.as_ref() {
            // Identity-keyed publish gate. This freshly-dialed OUTBOUND must not
            // displace an existing live session the tie-break says to keep. A
            // higher-NodeId node that fell back to dialing (its preferred-inbound
            // wait timed out) must not overwrite a preferred inbound that arrived
            // concurrently: publishing the outbound here, then evicting it as the
            // wrong direction on the next tick, collaterally tore down the good
            // inbound — the single-node-restart reconnect thrash. The decision is
            // identity-derived for direction (`should_keep_connection`) and
            // monotonic by authenticated stream epoch within that direction,
            // never keyed on `addr`. If the existing preferred, newer session
            // wins, we leave the
            // outbound indexed by address only (its FullSync/handle still work)
            // without making it the session; it is retired by its own IO
            // lifecycle, and the next outbound tie-break tick reuses the
            // preferred session.
            let decision = match existing_before.as_ref() {
                None => ConnectionConflictDecision::AcceptIncoming,
                Some(existing) => match registry_weak.upgrade() {
                    Some(registry) => {
                        if boot_conflict_incumbent_alive == Some(false) {
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                old_addr = %existing.addr,
                                new_addr = %addr,
                                "outbound_evict_half_open_incumbent_for_restarted_peer"
                            );
                            ConnectionConflictDecision::ReplaceExisting
                        } else {
                            let keep_existing = registry.should_keep_connection(
                                peer_id,
                                existing.direction == ConnectionDirection::Outbound,
                            );
                            let keep_incoming = registry.should_keep_connection(peer_id, true);
                            resolve_authenticated_connection_conflict(
                                existing,
                                &connection_arc,
                                keep_existing,
                                keep_incoming,
                                incoming_session_is_newer(&connection_arc, existing),
                            )
                        }
                    }
                    None => ConnectionConflictDecision::AcceptIncoming,
                },
            };
            match decision {
                ConnectionConflictDecision::AcceptIncoming => {
                    // Compare-and-publish against the exact `existing_before`
                    // snapshot this decision was computed from — never an
                    // unconditional publish. A PREFERRED inbound published
                    // for this peer in the gap between that snapshot and
                    // this call must never be overwritten by this fallback
                    // outbound; see `publish_outbound_or_reresolve`.
                    //
                    // A `false` return means the compare-and-publish lost to
                    // a concurrently published rival AND the re-resolved,
                    // address-blind tie-break rejected our own candidate
                    // (`RejectIncoming`/`EvictStaleRejectIncoming`). That is
                    // the SAME reject outcome as the eager decision arms
                    // below, so it gets the IDENTICAL cleanup: fully
                    // unpublish the provisionally-indexed candidate (never
                    // bump `connection_counter`, never send FullSync) and
                    // propagate the rejection to the caller. Before this
                    // fix, a `false` here was silently ignored and execution
                    // fell through to the counter bump / FullSync / `Ok`
                    // below for the LOSING candidate — leaving it indexed in
                    // `connections_by_addr` where it could shadow the
                    // preferred rival in address lookups.
                    if !self.publish_outbound_or_reresolve(
                        peer_id,
                        &connection_arc,
                        existing_before.as_ref(),
                        &registry_weak,
                    ) {
                        return self.reject_outbound_candidate(
                            addr,
                            &connection_arc,
                            peer_id,
                            existing_before.as_ref(),
                        );
                    }
                }
                ConnectionConflictDecision::ReplaceExisting => {
                    // Evict the *specific* rival the decision above was
                    // computed about — instance-scoped, so a rival already
                    // superseded by a concurrent publish (e.g. a fresh
                    // preferred inbound) is left alone. The follow-up publish
                    // must NOT be unconditional, though: the tie-break
                    // decided THIS outbound beats `existing_before`, not that
                    // it beats whatever might have superseded it in the gap
                    // between the eviction attempt above and this publish —
                    // that is exactly the reviewer finding (a fresh session
                    // already published for this peer left the eviction a
                    // harmless no-op, but the old unconditional publish still
                    // clobbered it). Route through the SAME compare-and-
                    // publish + bounded re-resolve `AcceptIncoming` uses,
                    // with `expected` derived from the eviction's own outcome
                    // via `evict_before_replace`, and treat a re-resolved
                    // loss identically to the eager reject arms below: fully
                    // unpublish this candidate and surface the error.
                    let expected = existing_before
                        .as_ref()
                        .and_then(|existing| self.evict_before_replace(peer_id, existing));
                    if !self.publish_outbound_or_reresolve(
                        peer_id,
                        &connection_arc,
                        expected.as_ref(),
                        &registry_weak,
                    ) {
                        return self.reject_outbound_candidate(
                            addr,
                            &connection_arc,
                            peer_id,
                            existing_before.as_ref(),
                        );
                    }
                }
                ConnectionConflictDecision::RejectIncoming => {
                    debug!(
                        peer = %addr,
                        peer_id = %peer_id,
                        "outbound finalize kept existing preferred session; not displacing it"
                    );
                    // The candidate was provisionally indexed by address
                    // above, before this decision was known. It lost the
                    // tie-break: fully un-publish it so `connections_by_addr`
                    // / `addr_to_peer_id` keep pointing at the preferred
                    // existing session, never silently overwritten by the
                    // rejected candidate. Do not bump `connection_counter`,
                    // do not send FullSync, and do not hand this candidate
                    // back to the caller as a live handle.
                    self.unpublish_rejected_outbound_candidate(
                        addr,
                        &connection_arc,
                        peer_id,
                        existing_before.as_ref(),
                    );
                    return Err(crate::GossipError::ConnectionExists);
                }
                ConnectionConflictDecision::EvictStaleRejectIncoming => {
                    // The rival was dead, but this freshly-dialed outbound is
                    // *also* not the tie-break-preferred direction (e.g. the
                    // higher-NodeId side's fallback dial after a
                    // preferred-inbound-wait timeout). Clean up the stale
                    // entry so it does not linger, but do not publish this
                    // outbound as the session either — a preferred inbound
                    // may still arrive and must not be pre-empted.
                    //
                    // Instance-scoped: only ever tears down the exact rival
                    // instance `existing_before` captured above. If a
                    // concurrent inbound accept has already published a
                    // fresh preferred inbound for this peer between that
                    // capture and this call, `disconnect_connection_instance`
                    // is a no-op — a peer-wide
                    // `disconnect_connection_by_peer_id` here would have torn
                    // that fresh inbound down instead, reproducing the
                    // reconnect thrash from the outbound-finalize side.
                    if let Some(existing) = existing_before.as_ref() {
                        let _ = self.disconnect_connection_instance(peer_id, existing);
                    }
                    debug!(
                        peer = %addr,
                        peer_id = %peer_id,
                        "outbound finalize evicted a stale rival but declined to publish a \
                         non-preferred outbound as the session"
                    );
                    // As with `RejectIncoming`, this candidate lost the
                    // tie-break and must not be left indexed or served —
                    // only the stale RIVAL was evicted above; the candidate
                    // itself still needs its own provisional indexing undone.
                    // `existing_before` here is the stale rival itself (dead
                    // by construction of this decision arm), so
                    // `unpublish_rejected_outbound_candidate`'s liveness check
                    // declines to "restore" it and simply clears the slot —
                    // but a fresh preferred inbound published concurrently at
                    // this exact address, between the `existing_before`
                    // snapshot and this candidate's provisional upsert, is a
                    // distinct (live) connection this call cannot see; that
                    // narrower race is out of scope here and shares the
                    // pre-existing address-reindex repair path.
                    self.unpublish_rejected_outbound_candidate(
                        addr,
                        &connection_arc,
                        peer_id,
                        existing_before.as_ref(),
                    );
                    return Err(crate::GossipError::ConnectionExists);
                }
            }
        }
        // Count this connection exactly once, mirroring `add_connection_by_peer_id`,
        // paired and insert-gated via `count_in_new_instance` — see its
        // comment. Without this the outbound path published a live
        // connection that the teardown paths later decremented, underflowing
        // `connection_counter`.
        if !self.count_in_new_instance(stream_handle.instance_id()) {
            // Terminal close refused the count after the candidate was
            // indexed. The close sweep covers anything it already committed;
            // retire this candidate's own aliases and IO by identity.
            drop(IdentifyGateGuard::new(
                self,
                addr,
                connection_arc.clone(),
                peer_id_opt.clone(),
            ));
            return Err(crate::GossipError::Shutdown);
        }
        #[cfg(feature = "test-helpers")]
        if let Some(peer_id) = peer_id_opt.as_ref() {
            crate::lifecycle::record_test_helper_event(|sequence| {
                crate::lifecycle::TransportTestHelperEvent::PublicationCommitted {
                    peer: peer_id.clone(),
                    addr,
                    instance_id: stream_handle.instance_id(),
                    direction: crate::lifecycle::TransportDirection::Outbound,
                    sequence,
                }
            });
        }
        debug!(
            "CONNECTION POOL: Added connection via get_connection to {} - pool now has {} connections",
            addr,
            self.connections_by_addr.len()
        );
        // Another task can observe and tear down the connection immediately after publication,
        // so publication must not assume the address entry remains present beyond this point.
        debug!("CONNECTION POOL: Published connection for {}", addr);

        // From here on, this candidate is published and counted. Guard the
        // window until its identify gate is resolved -- see
        // `IdentifyGateGuard`'s own doc comment for why this is needed even
        // beyond the explicit `identify_send_failed` check below.
        let identify_gate_guard =
            IdentifyGateGuard::new(self, addr, connection_arc.clone(), peer_id_opt.clone());

        // REMOTE-3 / REMOTE-4: publish negotiated peer capabilities and role
        // only after this outbound candidate won identity & tie-break acceptance.
        if let (Some(registry_arc), Some(caps)) = (registry_weak.upgrade(), peer_caps) {
            registry_arc.set_peer_capabilities(addr, caps);
            let associated_node_id = fresh_session_node_id.or(tofu_node_id);
            if let Some(node_id) = associated_node_id {
                let _ = registry_arc.note_remote_role(
                    &crate::PeerId::from_public_key(&node_id),
                    caps.remote_client_only,
                );
                registry_arc
                    .associate_peer_capabilities_with_node(addr, node_id)
                    .await;
            }
        }

        // R-11: arm the one-shot lower-sequence exemption for OUTBOUND
        // sessions too, not just inbound. Every early return above (a rival
        // won the tie-break, or a publish race) happens before this point,
        // so reaching here is the confirmation that THIS candidate WAS the
        // peer's live connection at publication time -- arming any earlier
        // could strand the exemption on a socket that never becomes live
        // while leaving the surviving connection's subsequent gossip
        // rejected (its source no longer matches this failed candidate).
        //
        // Publication and this arm are still two separate operations,
        // though: another task can supersede `connection_arc` between the
        // publish above and this `.await` completing. `connection_arc` is
        // passed through so `arm_sequence_reset_for_new_session` can
        // revalidate it is still the peer's current connection immediately
        // before mutating the registry, and decline to arm otherwise.
        if let (Some(registry_arc), Some(node_id)) =
            (registry_weak.upgrade(), fresh_session_node_id)
        {
            let arming_peer_id = crate::PeerId::from_public_key(&node_id);
            registry_arc
                .arm_sequence_reset_for_new_session(
                    addr,
                    node_id,
                    local_session_addr,
                    &arming_peer_id,
                    &connection_arc,
                )
                .await;
        }

        // Send initial FullSync message to identify ourselves. This MUST
        // stay after the arm above: the peer cannot possibly respond to a
        // frame we have not sent yet, so sequencing arm-then-identify (never
        // the reverse) is what guarantees the peer's own restart response
        // can never be processed by this connection's reader task before
        // the lower-sequence exemption exists (R-11). `mark_identified`
        // below is what actually unblocks a routed ask that raced the
        // connect and is parked in `wait_until_identified`, having
        // discovered this candidate via `connections_by_addr` right after
        // publication above -- it can only enqueue its `RouteBind` once
        // this send has already landed in the write queue.
        let mut identify_send_failed = false;
        match registry_weak.upgrade() {
            Some(registry_arc) => {
                let (local_actors, known_actors, sequence, sender_bind_addr, wall_clock_time) = {
                    let (local_actors, known_actors) = registry_arc.snapshot_actor_pairs();
                    let gossip_state = registry_arc.gossip_state.lock().await;
                    (
                        local_actors,
                        known_actors,
                        gossip_state.gossip_sequence,
                        registry_arc.advertised_bind_addr_for_wire(),
                        crate::current_timestamp(),
                    )
                };
                let identify_msg = RegistryMessage::FullSync {
                    local_actors,
                    known_actors,
                    sender_peer_id: registry_arc.peer_id.clone(),
                    sender_bind_addr,
                    sequence,
                    wall_clock_time,
                    extensions: None,
                };
                match registry_arc.encode_outbound_gossip_for_inline_limit(&identify_msg) {
                    Ok(payloads) => {
                        let conn_handle: ConnectionHandle<T> = ConnectionHandle::new_stream(
                            addr,
                            connection_arc.direction,
                            stream_handle.clone(),
                            connection_arc
                                .correlation
                                .clone()
                                .unwrap_or_else(CorrelationTracker::new),
                        )
                        .with_remote_boot_id(connection_arc.remote_boot_id);
                        let mut send_ok = true;
                        let identify_start = stream_handle.bytes_written();
                        let mut first_identify_end = None;
                        for (index, payload) in payloads.into_iter().enumerate() {
                            let send_result = if index == 0 {
                                first_identify_end = Some(identify_start.saturating_add(
                                    crate::framing::GOSSIP_FRAME_HEADER_LEN + payload.len(),
                                ));
                                let header =
                                    crate::framing::try_write_gossip_frame_prefix(payload.len());
                                match header {
                                    Ok(header) => {
                                        stream_handle
                                            .write_identifying_gossip_inline(
                                                header,
                                                crate::framing::GOSSIP_FRAME_HEADER_LEN as u8,
                                                payload,
                                            )
                                            .await
                                    }
                                    Err(error) => Err(error),
                                }
                            } else {
                                conn_handle.send_gossip_payload(payload).await
                            };
                            match send_result {
                                Ok(()) => {
                                    if conn_handle.is_closed() {
                                        warn!(
                                            peer = %addr,
                                            "identify FullSync enqueued but this connection's IO task \
                                             had already exited; treating identify as failed"
                                        );
                                        send_ok = false;
                                        break;
                                    }
                                }
                                Err(e) => {
                                    warn!(peer = %addr, error = %e, "Failed to send initial FullSync message");
                                    send_ok = false;
                                    break;
                                }
                            }
                        }
                        if send_ok {
                            stream_handle.mark_identified();
                            let written = match first_identify_end {
                                Some(minimum) => tokio::time::timeout(
                                    registry_arc.config.connection_timeout,
                                    stream_handle.wait_until_bytes_written(minimum),
                                )
                                .await
                                .map_err(|_| GossipError::Timeout)
                                .and_then(|result| result),
                                None => Err(GossipError::Network(std::io::Error::new(
                                    std::io::ErrorKind::InvalidData,
                                    "identifying FullSync produced no frames",
                                ))),
                            };
                            if let Err(error) = written {
                                warn!(peer = %addr, error = %error, "Identifying FullSync did not reach the physical stream");
                                identify_send_failed = true;
                            } else {
                                info!(peer = %addr, "Sent initial FullSync message to identify ourselves");
                            }
                        } else {
                            identify_send_failed = true;
                        }
                    }
                    Err(e) => {
                        warn!(peer = %addr, error = %e, "Failed to prepare identifying FullSync");
                        identify_send_failed = true;
                    }
                }
            }
            None => {
                // The registry is gone (shutting down): this candidate can
                // never be a live session, so treat it exactly like a
                // failed send rather than silently leaving it published,
                // counted, and permanently un-identified.
                warn!(
                    peer = %addr,
                    "registry gone while sending identify FullSync; aborting this candidate"
                );
                identify_send_failed = true;
            }
        }

        if identify_send_failed {
            // A preferred sibling can legitimately retire this published
            // candidate while it is building/sending identify. In that case
            // this attempt lost admission, not peer liveness: use the same
            // neutral outcome as a pre-publication tie-break rejection. Never
            // return the abandoned candidate as a handle, and keep the guard
            // armed so its identity-scoped cleanup still runs. A missing,
            // identical, or unusable current connection is a real failure.
            if let Some(peer_id) = peer_id_opt.as_ref()
                && self
                    .peer_current_connection_snapshot(peer_id)
                    .is_some_and(|current| {
                        !Arc::ptr_eq(&current, &connection_arc)
                            && self.is_usable_connection(&current)
                    })
            {
                return Err(crate::GossipError::ConnectionExists);
            }
            // Unlike a candidate that loses the outbound tie-break above,
            // this one WAS published (and counted): `connections_by_addr`,
            // `addr_to_peer_id`, the peer's session slot, and
            // `connection_counter` all need unwinding, not just its own IO
            // tasks. It can never actually identify itself, and left alone
            // it would suppress a redial forever with a dead "current"
            // connection nothing else can reap. `identify_gate_guard`,
            // still armed here, does exactly that unwinding on drop.
            return Err(crate::GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::ConnectionAborted,
                format!("failed to send identifying FullSync to {addr}"),
            )));
        }

        // A clean, successful identify: nothing left for the guard to
        // unwind.
        identify_gate_guard.disarm();

        // Reset failure state for this peer since we successfully connected.
        if let Some(registry) = registry_weak.upgrade() {
            let registry_clone = registry.clone();
            let peer_addr = addr;
            let expected_node_id =
                fresh_session_node_id.or_else(|| peer_id_opt.as_ref().map(|p| p.to_node_id()));
            let established_conn = connection_arc.clone();
            tokio::spawn(async move {
                if !established_conn.is_connected() {
                    return;
                }
                let mut gossip_state = registry_clone.gossip_state.lock().await;

                if let Some(peer_info) = gossip_state.peers.get_mut(&peer_addr) {
                    if let (Some(existing_node), Some(ours)) = (peer_info.node_id, expected_node_id)
                        && existing_node != ours
                    {
                        return;
                    }
                    let had_failures = peer_info.failures > 0;
                    peer_info.outbound_dial_success = true;
                    // We just independently proved this exact address is
                    // dialable (this function only ever runs after a
                    // fresh outbound dial completed, never for a reused
                    // inbound connection); a stale fallback attribution
                    // no longer applies.
                    peer_info.mark_dialability_confirmed();
                    if had_failures {
                        info!(peer = %peer_addr,
                                  prev_failures = peer_info.failures,
                                  "✅ Successfully established outgoing connection - resetting failure state");
                        peer_info.failures = 0;
                        peer_info.last_failure_time = None;
                        peer_info.last_failure_instant = None;
                    }
                    peer_info.last_success = crate::current_timestamp();
                }
            });
        }

        info!(peer = %addr, "successfully created new persistent connection");

        debug!(
            "CONNECTION POOL: After get_connection, pool has {} connections",
            self.connections_by_addr.len()
        );
        debug!(
            "CONNECTION POOL: Pool contains connection to {}? {}",
            addr,
            self.connections_by_addr.contains_sync(&addr)
        );

        Ok(ConnectionHandle::new_stream(
            addr,
            connection_arc.direction,
            stream_handle,
            connection_arc
                .correlation
                .clone()
                .unwrap_or_else(CorrelationTracker::new),
        )
        .with_remote_boot_id(connection_arc.remote_boot_id))
    }

    /// Mark a connection as disconnected
    pub fn mark_disconnected(&self, addr: SocketAddr) {
        if let Some(conn) = self.connections_by_addr.read_sync(&addr, |_, v| v.clone()) {
            conn.set_state(ConnectionState::Disconnected);
            info!(peer = %addr, "marked connection as disconnected");
        }
    }

    /// Check if we have a connection to a peer by address
    pub fn has_connection(&self, addr: &SocketAddr) -> bool {
        self.connections_by_addr
            .read_sync(addr, |_, v| self.is_usable_connection(v))
            .unwrap_or(false)
    }

    /// Check if we have a connection to a peer by peer ID
    pub fn has_connection_by_peer_id(&self, peer_id: &crate::PeerId) -> bool {
        self.peer_sessions
            .read_sync(peer_id, |_, session| {
                session
                    .current_connection()
                    .map(|conn| self.is_usable_connection(&conn))
                    .unwrap_or(false)
            })
            .unwrap_or(false)
            || self.aliased_connection_by_peer_id(peer_id).is_some()
    }

    /// Clean up stale connections
    pub fn cleanup_stale_connections(&self) {
        // Find disconnected peers and use instance-fenced removal so a
        // concurrently published replacement session is never torn down.
        let mut stale_connections: Vec<(crate::PeerId, Arc<LockFreeConnection>)> = Vec::new();
        self.peer_sessions.iter_sync(|peer_id, session| {
            if let Some(conn) = session.current_connection()
                && !self.is_usable_connection(&conn)
            {
                stale_connections.push((peer_id.clone(), conn));
            }
            true
        });

        for (peer_id, stale_conn) in stale_connections {
            if self.disconnect_connection_instance(&peer_id, &stale_conn) {
                debug!(peer_id = %peer_id, "cleaned up disconnected connection instance");
            }
        }

        self.prune_idle_peer_sessions();
    }

    fn evict_excess_idle_peer_sessions(&self, target_cap: usize) {
        if self.peer_sessions.len() <= target_cap {
            return;
        }
        let mut idle_candidates: Vec<(Instant, crate::PeerId)> = Vec::new();
        self.peer_sessions.iter_sync(|peer_id, session| {
            if !session.is_required_peer()
                && session.current_connection().is_none()
                && Arc::strong_count(session) == 1
                && Arc::strong_count(&session.correlation) == 1
                && Arc::strong_count(&session.live_remote_connection) == 1
            {
                let touched = *session
                    .last_touched
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                idle_candidates.push((touched, peer_id.clone()));
            }
            true
        });
        idle_candidates.sort_by_key(|(touched, _)| *touched);
        let to_evict = self.peer_sessions.len().saturating_sub(target_cap);
        for (_, peer_id) in idle_candidates.into_iter().take(to_evict) {
            let _ = self.peer_sessions.remove_if_sync(&peer_id, |session| {
                !session.is_required_peer()
                    && session.current_connection().is_none()
                    && Arc::strong_count(session) == 1
                    && Arc::strong_count(&session.correlation) == 1
                    && Arc::strong_count(&session.live_remote_connection) == 1
            });
        }
    }

    /// Bound restart-churn state without racing a reconnect. `remove_if_sync`
    /// holds the map bucket across the final eligibility check and removal;
    /// a concurrent `get_or_create_peer_session` therefore either holds an
    /// extra Arc (making this predicate false) or observes the removal and
    /// creates a fresh session. The correlation Arc check keeps an in-flight
    /// ask's tracker routable even after its connection has gone away.
    fn prune_idle_peer_sessions(&self) {
        const SESSION_IDLE_TTL: Duration = Duration::from_secs(300);
        let mut candidates = Vec::new();
        self.peer_sessions.iter_sync(|peer_id, session| {
            if !session.is_required_peer()
                && session.current_connection().is_none()
                && session.idle_for(SESSION_IDLE_TTL)
            {
                candidates.push(peer_id.clone());
            }
            true
        });

        for peer_id in candidates {
            let removed = self.peer_sessions.remove_if_sync(&peer_id, |session| {
                !session.is_required_peer()
                    && session.current_connection().is_none()
                    && session.idle_for(SESSION_IDLE_TTL)
                    && Arc::strong_count(session) == 1
                    && Arc::strong_count(&session.correlation) == 1
                    && Arc::strong_count(&session.live_remote_connection) == 1
            });
            if removed.is_some() {
                // `peer_id_to_addr` is an independent route authority and
                // may already be serving a freshly-created replacement
                // session. Do not couple its lifecycle to a best-effort
                // cache eviction from a separate map.
                debug!(peer_id = %peer_id, "pruned idle peer session");
            }
        }

        self.evict_excess_idle_peer_sessions(self.max_idle_peer_sessions());

        // ACTOR_REM_2 R7: also reclaim route entries whose address has been
        // taken over by a different identity, so the (session-independent)
        // route index stays bounded under identity churn.
        self.reconcile_route_index();
    }

    /// ACTOR_REM_2 R7: bound `peer_id_to_addr`. It is deliberately an
    /// independent route authority that outlives sessions (see
    /// `prune_idle_peer_sessions`), but a peer that restarts with a NEW identity
    /// at the same address leaves its old `peer_id -> addr` entry orphaned for
    /// the process lifetime — an unbounded leak under identity churn (e.g.
    /// Kubernetes pods restarting with fresh keys). Drop any entry whose address
    /// is now owned by a DIFFERENT peer_id in the bounded, address-keyed
    /// `addr_to_peer_id` index. Entries whose address is unclaimed (or still
    /// self-owned) are retained, preserving the route-authority invariant.
    fn reconcile_route_index(&self) {
        let mut entries: Vec<(crate::PeerId, SocketAddr)> = Vec::new();
        self.peer_id_to_addr.iter_sync(|peer_id, addr| {
            entries.push((peer_id.clone(), *addr));
            true
        });
        for (peer_id, addr) in entries {
            let superseded = self
                .addr_to_peer_id
                .read_sync(&addr, |_, owner| *owner != peer_id)
                .unwrap_or(false);
            if superseded {
                let _ = self
                    .peer_id_to_addr
                    .remove_if_sync(&peer_id, |cur| *cur == addr);
            }
        }
    }

    /// Orderly variant of [`Self::close_all_connections`] for explicit
    /// shutdown: ask every live IO task to close its TLS session with
    /// `close_notify` and wait for them (at most `bound` overall, never for the
    /// peers' reciprocal alerts), then run the forced teardown, which aborts
    /// whatever has not exited and releases all pool state.
    pub async fn close_all_connections_gracefully(&self, bound: std::time::Duration) {
        // Publications that arrive during the graceful window are refused
        // rather than raced against the final sweep; existing sessions are
        // left alone so they can close with `close_notify`.
        self.refuse_new_publications();
        let mut handles: Vec<Arc<LockFreeStreamHandle>> = Vec::new();
        self.connections_by_addr.iter_sync(|_, connection| {
            handles.extend(connection.stream_handle.clone());
            true
        });
        for peer_id in self.session_peer_ids() {
            if let Some(connection) = self.peer_current_connection_snapshot(&peer_id) {
                handles.extend(connection.stream_handle.clone());
            }
        }
        handles.sort_by_key(|handle| handle.instance_id());
        handles.dedup_by_key(|handle| handle.instance_id());
        for handle in &handles {
            handle.shutdown();
        }
        let exited = futures::future::join_all(handles.iter().map(|handle| handle.wait_for_exit()));
        if tokio::time::timeout(bound, exited).await.is_err() {
            warn!(
                connections = handles.len(),
                ?bound,
                "graceful connection close timed out; aborting the remaining IO tasks"
            );
        }
        self.close_terminal();
    }

    /// Close all connections (for shutdown)
    pub fn close_all_connections(&self) {
        // Use peer-id-based removal to properly clean up all address aliases
        // This avoids double-decrement of connection_counter when a connection
        // has both ephemeral and bind addresses after reindexing
        let peer_ids = self.session_peer_ids();
        let count = peer_ids.len();
        for peer_id in peer_ids {
            self.disconnect_connection_by_peer_id(&peer_id);
        }
        // Also remove any remaining connections that were not indexed by peer_id
        // (e.g., outbound connections established before peer_id mapping exists).
        let mut addrs: Vec<SocketAddr> = Vec::new();
        self.connections_by_addr.iter_sync(|addr, _| {
            addrs.push(*addr);
            true
        });
        let mut addr_count = 0usize;
        for addr in addrs {
            if self.remove_connection(addr).is_some() {
                addr_count += 1;
            }
        }
        info!(
            "closed all {} connections ({} by peer_id, {} by addr-only)",
            count + addr_count,
            count,
            addr_count
        );
    }
}

/// Resolve the peer state address for a sender.
async fn resolve_peer_state_addr(
    registry: &GossipRegistry,
    sender_peer_id: Option<&crate::PeerId>,
    socket_addr: SocketAddr,
) -> SocketAddr {
    if let Some(peer_id) = sender_peer_id {
        if let Some(addr) = {
            let pool = &registry.connection_pool;
            pool.peer_id_to_addr
                .read_sync(peer_id, |_, v| *v)
                .filter(|addr| addr.port() != 0)
        } {
            return addr;
        }

        if let Some(addr) = registry.lookup_advertised_addr(&peer_id.to_node_id()).await {
            return addr;
        }
    }

    if let Some(node_id) = registry
        .peer_capability_addr_to_node
        .read_sync(&socket_addr, |_, v| *v)
    {
        if let Some(addr) = registry.lookup_advertised_addr(&node_id).await {
            return addr;
        }
    }

    socket_addr
}

/// R16i: answer an inbound-only / NAT'd peer's clock probe inline on the
/// connection it arrived on. Such a peer is never dialed outbound, so the owed
/// echo would otherwise never be flushed by a scheduled gossip round. The
/// carrier is an empty-changes `DeltaGossipResponse`; the receiver processes
/// its `extensions` (the echo) exactly as it does for any delta response, and
/// the empty change set is a no-op for actor state.
async fn answer_inbound_clock_probe(
    registry: &Arc<GossipRegistry>,
    peer_id: &crate::PeerId,
    peer_addr: SocketAddr,
    extensions: crate::registry::GossipExtensionsV1,
) {
    let current_sequence = {
        let gossip_state = registry.gossip_state.lock().await;
        gossip_state.gossip_sequence
    };
    let response = RegistryMessage::DeltaGossipResponse {
        delta: crate::registry::RegistryDelta {
            since_sequence: current_sequence,
            current_sequence,
            changes: Vec::new(),
            sender_peer_id: registry.peer_id.clone(),
            wall_clock_time: crate::current_timestamp(),
            precise_timing_nanos: crate::current_timestamp_nanos(),
        },
        extensions: Some(extensions),
    };
    let response_data = match rkyv::to_bytes::<rkyv::rancor::Error>(&response) {
        Ok(data) => data,
        Err(e) => {
            warn!(error = %e, "R16i: failed to serialize inline clock-echo response");
            return;
        }
    };
    let payload = bytes::Bytes::from_owner(response_data);
    // Locally generated, not gated by any caller: reject here rather than
    // let `framing` panic (>= 2^27 bytes) or hand the peer a frame it will
    // hard-reject as MessageTooLarge, tearing the whole connection down.
    // Goes through the same helper every other inline-send gate uses so the
    // admission check and `write_gossip_frame_prefix`'s own
    // `GOSSIP_HEADER_LEN` overhead can't drift apart.
    if let Err(e) = framing::reject_oversize_for_inline_send(
        framing::GOSSIP_HEADER_LEN,
        payload.len(),
        registry.config.max_message_size,
    ) {
        debug!(peer = %peer_addr, error = %e, "inline clock-echo response too large to frame");
        return;
    }
    let header = match framing::try_write_gossip_frame_prefix(payload.len()) {
        Ok(header) => bytes::Bytes::copy_from_slice(&header),
        Err(e) => {
            debug!(peer = %peer_addr, error = %e, "clock-echo response too large to frame");
            return;
        }
    };
    let pool = &registry.connection_pool;
    let send_result = match pool.send_to_peer_id_parts(peer_id, header.clone(), payload.clone()) {
        Ok(()) => Ok(()),
        Err(_) => pool.send_lock_free_parts(peer_addr, header, payload),
    };
    if let Err(e) = send_result {
        debug!(peer = %peer_addr, error = %e, "R16i: could not answer inbound clock probe inline");
    }
}

/// Bind FullSync address-keyed state to evidence this process observed.
/// A peer-authenticated `sender_bind_addr` is still only a self-report, so a
/// rejected provisional advertisement falls back to the raw address of this
/// authenticated transport. The fallback is verified and session-scoped by
/// construction; an arbitrary advertised address never receives an exclusive
/// route merely because it appeared in a frame.
async fn claim_authenticated_gossip_addr(
    registry: &GossipRegistry,
    advertised_addr: Option<SocketAddr>,
    observed_addr: SocketAddr,
    peer_id: &crate::PeerId,
    session_source: SocketAddr,
    connection_instance_id: Option<u64>,
) -> Option<(SocketAddr, crate::registry_owner::CommitSeq)> {
    if let Some(advertised_addr) = advertised_addr {
        let should_claim_advertised = advertised_addr == observed_addr
            || registry.registry_owner.routes_to(&advertised_addr).as_ref() == Some(peer_id)
            || !{
                let state = registry.gossip_state.lock().await;
                state.peers.get(&observed_addr).is_some_and(|peer| {
                    peer.transport_source_keyed && peer.node_id == Some(peer_id.to_node_id())
                })
            };
        if should_claim_advertised {
            let claim_kind = if advertised_addr == observed_addr {
                crate::addr_ownership::ClaimKind::Verified
            } else {
                crate::addr_ownership::ClaimKind::Provisional
            };
            let commit = registry
                .add_connection_scoped_peer_claim_with_instance(
                    advertised_addr,
                    peer_id.to_node_id(),
                    claim_kind,
                    session_source,
                    connection_instance_id,
                )
                .await;
            if let Some(receipt) = commit.1 {
                return Some((advertised_addr, receipt.generation()));
            }
            if advertised_addr == observed_addr {
                return None;
            }

            debug!(
                peer = %peer_id,
                advertised_addr = %advertised_addr,
                observed_addr = %observed_addr,
                "provisional gossip address was not admitted; binding frame to authenticated transport source"
            );
        }
    }

    let (_, receipt) = registry
        .add_connection_scoped_peer_claim_with_instance(
            observed_addr,
            peer_id.to_node_id(),
            crate::addr_ownership::ClaimKind::Verified,
            session_source,
            connection_instance_id,
        )
        .await;
    let receipt = receipt?;
    {
        let mut state = registry.gossip_state.lock().await;
        if let Some(peer) = state.peers.get_mut(&observed_addr) {
            peer.mark_transport_source_keyed_fallback(receipt.created_ownership());
        }
    }
    Some((observed_addr, receipt.generation()))
}

impl<T> Drop for ConnectionPool<T> {
    fn drop(&mut self) {
        crate::connection_pool::remove_pool_disconnect_delivery_state(
            self.disconnect_delivery_key(),
        );
    }
}
