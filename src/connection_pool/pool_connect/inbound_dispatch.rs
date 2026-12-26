/// Handle an incoming message on a bidirectional connection
#[cfg(test)]
pub(crate) fn handle_incoming_message(
    registry: Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    session_source: SocketAddr,
    authenticated_peer_id: Option<crate::PeerId>,
    msg: RegistryMessage,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> {
    handle_incoming_message_with_instance(
        registry,
        peer_addr,
        session_source,
        None,
        authenticated_peer_id,
        msg,
    )
}

/// Handle an incoming message while retaining the exact transport instance
/// that authenticated it. The instance id is the receipt identity used by
/// connection-scoped ownership; the socket source remains diagnostic only.
pub(crate) fn handle_incoming_message_with_instance(
    registry: Arc<GossipRegistry>,
    _peer_addr: SocketAddr,
    // R-11: this connection's own session discriminator -- see
    // `ReadContext::session_source`. For inbound connections this equals
    // `_peer_addr`; for outbound connections it is this specific socket's
    // own local ephemeral port, not the (shared, non-unique) dial target.
    // Passed to `merge_full_sync_from` so the restart-sequence exemption is
    // scoped to the exact connection that armed it.
    session_source: SocketAddr,
    // Identity bound to this transport by the authenticated handshake.  Wire
    // payloads are not an authority for address ownership: FullSync claims
    // below are constructed from this value after checking that the claimed
    // sender agrees with it.
    connection_instance_id: Option<u64>,
    authenticated_peer_id: Option<crate::PeerId>,
    msg: RegistryMessage,
) -> Pin<Box<dyn Future<Output = Result<()>> + Send>> {
    Box::pin(async move {
        match msg {
            RegistryMessage::DeltaGossip { delta, extensions } => {
                debug!(
                    sender = %delta.sender_peer_id,
                    since_sequence = delta.since_sequence,
                    changes = delta.changes.len(),
                    "received delta gossip message on bidirectional connection"
                );

                // Unlike `FullSync` below, this arm didn't verify
                // `delta.sender_peer_id` -- a self-reported wire field --
                // against the connection's actual authenticated identity:
                // an authenticated peer could claim another identity and
                // get that victim's address's failure-bookkeeping reset,
                // manufacturing arbitrary liveness signal for any address
                // of its choosing. Fixed with the same equality check
                // `FullSync` performs, moved to the very top of this arm --
                // before anything at all keyed on the claimed identity.
                let Some(authenticated_sender_peer_id) = authenticated_peer_id.as_ref() else {
                    warn!(
                        tcp_source = %_peer_addr,
                        claimed_sender = %delta.sender_peer_id,
                        "Ignoring DeltaGossip without an authenticated transport identity"
                    );
                    return Ok(());
                };
                if authenticated_sender_peer_id != &delta.sender_peer_id {
                    warn!(
                        tcp_source = %_peer_addr,
                        authenticated_sender = %authenticated_sender_peer_id,
                        claimed_sender = %delta.sender_peer_id,
                        "Ignoring DeltaGossip whose claimed sender does not match the \
                         authenticated transport"
                    );
                    return Ok(());
                }

                let sender_socket_addr =
                    resolve_peer_state_addr(&registry, Some(&delta.sender_peer_id), _peer_addr)
                        .await;
                registry.record_inbound_gossip_extensions(
                    sender_socket_addr,
                    extensions,
                    crate::current_timestamp_nanos(),
                );

                // Captured alongside session validation below so
                // `apply_delta_from` can atomically recheck it under its
                // own lock, immediately before applying any change --
                // collecting `delta` for that call (and releasing the lock
                // acquired just below first) leaves a gap a newer session
                // can arm in.
                let mut captured_epoch: Option<u64> = None;

                // OPTIMIZATION: Do all peer management in one lock acquisition
                {
                    let mut gossip_state = registry.gossip_state.lock().await;

                    // Add the sender as a peer (inlined to avoid separate lock)
                    if delta.sender_peer_id != registry.peer_id {
                        if let std::collections::hash_map::Entry::Vacant(e) =
                            gossip_state.peers.entry(sender_socket_addr)
                        {
                            let current_time = crate::current_timestamp();
                            let current_time_ms = crate::current_timestamp_millis();
                            e.insert(crate::registry::PeerInfo {
                                address: sender_socket_addr,
                                peer_address: None,
                                inbound_observed: true,
                                outbound_dial_success: false,
                                node_id: None,
                                dns_name: None,
                                failures: 0,
                                last_attempt: current_time,
                                last_success: current_time,
                                last_sequence: 0,
                                last_sent_sequence: 0,
                                consecutive_deltas: 0,
                                last_failure_time: None,
                                last_failure_instant: None,
                                last_dns_refresh_attempt: None,
                                last_response_received_ms: current_time_ms,
                                accept_lower_sequence_from: None,
                                current_session_source: None,
                                current_session_connection: None,
                                current_session_epoch: 0,
                                session_restart_confirmed: false,
                                identity_verified: false,
                                transport_source_keyed: false,
                            });
                        }
                    }

                    // Update peer info and check if we need to clear pending failures.
                    // Gated the same way `merge_full_sync_from` gates FullSync:
                    // once a session is armed for this peer, only its own
                    // connection may advance `last_sequence` (or feed changes
                    // into `apply_delta_from` below) -- an old, still-draining
                    // connection's in-flight delta must not be able to restore
                    // a pre-restart high-water mark after the new session's
                    // reset, which would make the new session's own
                    // low-sequence syncs look stale again with the one-shot
                    // exemption already spent. This also covers ALL
                    // failure/health bookkeeping below (including the
                    // "previously failed peer" pending-failure clear, folded
                    // in here rather than checked unconditionally before
                    // this gate): none of it may be attributable to a
                    // connection that isn't the peer's current session.
                    let mut from_current_session = true;
                    let mut clear_pending_outbound = false;
                    if let Some(peer_info) = gossip_state.peers.get_mut(&sender_socket_addr) {
                        from_current_session = registry.peer_info_is_from_current_session(
                            &delta.sender_peer_id,
                            peer_info,
                            Some(session_source),
                        );
                        captured_epoch = Some(peer_info.current_session_epoch);
                        if !from_current_session {
                            // The post-lock guard below rejects stale sessions.
                        } else {
                            let was_failed =
                                peer_info.failures >= registry.config.max_peer_failures;
                            if was_failed {
                                info!(
                                    peer = %delta.sender_peer_id,
                                    "✅ Received delta from previously failed peer - connection restored!"
                                );
                            }
                            // Always reset failure state when we receive messages from the peer
                            // This proves the peer is alive and communicating
                            let had_failures = peer_info.failures > 0;
                            if had_failures {
                                info!(peer = %delta.sender_peer_id,
                              prev_failures = peer_info.failures,
                              "🔄 Resetting failure state after receiving DeltaGossip");
                                peer_info.failures = 0;
                                peer_info.last_failure_time = None;
                                peer_info.last_failure_instant = None;
                            }
                            peer_info.last_success = crate::current_timestamp();
                            // Preserve the inbound response high-water mark for
                            // diagnostics and direct address-ownership evidence.
                            // Registry gossip does not derive a failure verdict
                            // from it; SWIM owns application-level liveness.
                            peer_info.last_response_received_ms = crate::current_timestamp_millis();

                            let armed_for_this_connection = peer_info
                                .accept_lower_sequence_from
                                .is_some_and(|armed| armed == session_source);
                            if armed_for_this_connection
                                && delta.current_sequence > 0
                                && delta.current_sequence < peer_info.last_sequence
                            {
                                if !peer_info.session_restart_confirmed {
                                    peer_info.session_restart_confirmed = true;
                                    clear_pending_outbound = true;
                                }
                            } else {
                                peer_info.last_sequence =
                                    std::cmp::max(peer_info.last_sequence, delta.current_sequence);
                            }
                        }
                    }
                    if clear_pending_outbound {
                        gossip_state.reset_peer_outbound_sync(sender_socket_addr);
                    }

                    if !from_current_session {
                        debug!(
                            peer = %sender_socket_addr,
                            "ignoring delta gossip from a connection that is not this \
                             peer's current authenticated session"
                        );
                        return Ok(());
                    }

                    gossip_state.delta_exchanges += 1;
                }

                // A DeltaGossip on the authenticated current session is
                // direct application-level liveness even though it does not
                // create a new ownership receipt. Publish that evidence to
                // the same owner serialization used by response handling;
                // otherwise a selected dead-peer reap can miss this frame
                // and destroy actors while the gossip state has already
                // recovered the peer.
                let evidence_at = std::time::Instant::now();
                registry
                    .registry_owner
                    .note_liveness_evidence(sender_socket_addr, evidence_at)
                    .await;

                // Apply the delta using the canonical registry logic (vector clocks +
                // deterministic tiebreakers). The previous "inline apply" fast-path had
                // multiple conflict-resolution implementations depending on lock contention,
                // which could cause nodes to diverge.
                //
                // `_peer_addr` is the verified socket address of the
                // connection this delta arrived on — the §1.6 trust anchor
                // for advertised-address repair (outranks configured/
                // discovered route state, which may be stale).
                let sender_peer_id = delta.sender_peer_id.clone();
                registry
                    .apply_delta_from(
                        delta,
                        Some(_peer_addr),
                        captured_epoch.map(|generation| (sender_socket_addr, generation)),
                    )
                    .await?;

                // R16i: An inbound-only / NAT'd peer we never dial outbound will
                // never receive a scheduled gossip round from us, so a clock echo
                // owed from its probe (recorded above) would wait forever. Answer
                // it inline on the connection it arrived on. `take_clock_echo_*`
                // returns `None` for peers we do dial, so normal peers still flush
                // the echo on their next outbound round (no extra traffic).
                if let Some(extensions) = registry
                    .take_clock_echo_for_undialable_peer(
                        sender_socket_addr,
                        crate::current_timestamp_nanos(),
                    )
                    .await
                {
                    answer_inbound_clock_probe(
                        &registry,
                        &sender_peer_id,
                        sender_socket_addr,
                        extensions,
                    )
                    .await;
                }

                // Note: the actor-state response is sent during regular gossip rounds
                Ok(())
            }
            RegistryMessage::FullSync {
                local_actors,
                known_actors,
                sender_peer_id,
                sender_bind_addr,
                sequence,
                wall_clock_time,
                extensions,
            } => {
                let Some(authenticated_sender_peer_id) = authenticated_peer_id.as_ref() else {
                    warn!(
                        tcp_source = %_peer_addr,
                        claimed_sender = %sender_peer_id,
                        "Ignoring FullSync without an authenticated transport identity"
                    );
                    return Ok(());
                };
                if authenticated_sender_peer_id != &sender_peer_id {
                    warn!(
                        tcp_source = %_peer_addr,
                        authenticated_sender = %authenticated_sender_peer_id,
                        claimed_sender = %sender_peer_id,
                        "Ignoring FullSync whose claimed sender does not match the authenticated transport"
                    );
                    return Ok(());
                }

                // Use the peer's advertised listening address when it is dialable.
                // Remote loopback binds are local-only and must not be rewritten into
                // remote-ip:ephemeral-port peer entries.
                let advertised_sender_addr =
                    resolve_peer_addr_checked(sender_bind_addr.as_deref(), _peer_addr);
                if advertised_sender_addr.is_none() {
                    warn!(
                        tcp_source = %_peer_addr,
                        sender = %sender_peer_id,
                        sender_bind_addr = ?sender_bind_addr,
                        "Ignoring non-dialable FullSync bind hint; binding authenticated payload to transport source"
                    );
                }

                // Claim before ANY address-keyed mutation. A mismatched
                // advertised bind is only a self-report; if it cannot create
                // ownership, bind this frame to the authenticated transport's
                // observed source instead.
                let Some((sender_socket_addr, commit_seq)) = claim_authenticated_gossip_addr(
                    &registry,
                    advertised_sender_addr,
                    _peer_addr,
                    authenticated_sender_peer_id,
                    session_source,
                    connection_instance_id,
                )
                .await
                else {
                    warn!(
                        tcp_source = %_peer_addr,
                        sender = %sender_peer_id,
                        claimed_addr = ?advertised_sender_addr,
                        "Rejecting FullSync address claim: ownership conflict"
                    );
                    return Ok(());
                };

                // Note: sender_peer_id is now a PeerId (e.g., "node_a"), not an address
                debug!(
                    "Received FullSync from node '{}' at bind_addr {} (tcp_source={})",
                    sender_peer_id, sender_socket_addr, _peer_addr
                );

                // OPTIMIZATION: Do all peer management in one lock acquisition
                {
                    let mut gossip_state = registry.gossip_state.lock().await;

                    // The claim was accepted, but this handler resumes long
                    // after the owner actor replied, and a newer claim can
                    // have taken the address in between. Every mutation keyed
                    // on `sender_socket_addr` below therefore runs in the same
                    // critical section as the check that authorizes it — the
                    // watermark lives inside `GossipState` precisely so the
                    // two cannot be split. Extension/clock state is recorded
                    // here, under the same guard, for the same reason: it is
                    // address-keyed and would otherwise be attributed to the
                    // losing claimant.
                    if !gossip_state.admit_ownership_projection(sender_socket_addr, commit_seq) {
                        drop(gossip_state);
                        debug!(
                            tcp_source = %_peer_addr,
                            sender = %sender_peer_id,
                            claimed_addr = %sender_socket_addr,
                            commit_seq,
                            "address ownership advanced past this FullSync claim; dropping it"
                        );
                        return Ok(());
                    }

                    registry.record_inbound_gossip_extensions(
                        sender_socket_addr,
                        extensions,
                        crate::current_timestamp_nanos(),
                    );

                    // If the resolved bind address differs from the TCP source address,
                    // migrate the peer entry without overwriting state already
                    // established at the bind key.
                    if sender_socket_addr != _peer_addr && _peer_addr != registry.bind_addr {
                        if let Some(node_id) = gossip_state
                            .peers
                            .get(&_peer_addr)
                            .and_then(|peer| peer.node_id)
                        {
                            info!(
                                old_addr = %_peer_addr,
                                new_addr = %sender_socket_addr,
                                node_id = ?node_id,
                                "🔄 Migrating peer info from ephemeral TCP source to bind address from FullSync"
                            );
                        }
                        gossip_state.migrate_peer_entry(_peer_addr, sender_socket_addr);
                    }

                    // Add the sender as a peer if not already present (inlined to avoid separate lock)
                    if sender_socket_addr != registry.bind_addr {
                        if let std::collections::hash_map::Entry::Vacant(e) =
                            gossip_state.peers.entry(sender_socket_addr)
                        {
                            info!(peer = %sender_socket_addr, "Adding new peer from FullSync");
                            let current_time = crate::current_timestamp();
                            let current_time_ms = crate::current_timestamp_millis();
                            e.insert(crate::registry::PeerInfo {
                                address: sender_socket_addr,
                                peer_address: Some(_peer_addr), // Remember the actual connection address
                                inbound_observed: true,
                                outbound_dial_success: false,
                                node_id: None,
                                dns_name: None,
                                failures: 0,
                                last_attempt: current_time,
                                last_success: current_time,
                                last_sequence: 0,
                                last_sent_sequence: 0,
                                consecutive_deltas: 0,
                                last_failure_time: None,
                                last_failure_instant: None,
                                last_dns_refresh_attempt: None,
                                last_response_received_ms: current_time_ms,
                                accept_lower_sequence_from: None,
                                current_session_source: None,
                                current_session_connection: None,
                                current_session_epoch: 0,
                                session_restart_confirmed: false,
                                identity_verified: false,
                                transport_source_keyed: false,
                            });
                        }
                    }

                    // Failure/health bookkeeping (failures, last_failure_time,
                    // last_success, last_response_received_ms,
                    // consecutive_deltas) is deliberately NOT reset here.
                    // Resetting it proves peer liveness, which must only be
                    // attributable to the CURRENT authenticated session --
                    // an old, still-draining connection's in-flight FullSync
                    // must not be able to mask real unresponsiveness or
                    // perturb `should_use_delta_state`'s strategy choice.
                    // Moved to after `merge_full_sync_from` below, gated on
                    // its return value (the same `from_current_session`
                    // verdict the actor/sequence state is already gated on).
                }

                debug!(
                    sender = %sender_peer_id,
                    sequence = sequence,
                    local_actors = local_actors.len(),
                    known_actors = known_actors.len(),
                    "📨 INCOMING: Received full sync message on bidirectional connection"
                );

                // Only remaining async operation. Peer bookkeeping keys on
                // the bind-derived address; address REPAIR anchors on the
                // verified TCP source (§1.6).
                let mut rejected_by_compact_cap = 0usize;
                let from_current_session = registry
                    .merge_full_sync_from_owned_tracking_compact_cap(
                        local_actors.into_iter().collect(),
                        known_actors.into_iter().collect(),
                        sender_peer_id.clone(),
                        sender_socket_addr,
                        Some(_peer_addr),
                        Some(session_source),
                        sequence,
                        wall_clock_time,
                        commit_seq,
                        &mut rejected_by_compact_cap,
                    )
                    .await;

                if from_current_session {
                    let mut gossip_state = registry.gossip_state.lock().await;
                    // Same guard, same check: peer/session bookkeeping is
                    // address-keyed and must not be applied on behalf of a
                    // claim the address has since moved past. Only the
                    // bookkeeping is skipped here; the response below is
                    // addressed to the sender's identity, not to the
                    // contested address, and still goes out.
                    let admitted =
                        gossip_state.admit_ownership_projection(sender_socket_addr, commit_seq);
                    if admitted
                        && registry.registry_owner.routes_to(&sender_socket_addr)
                            == Some(sender_peer_id.clone())
                    {
                        let pool = &registry.connection_pool;
                        let _ = pool
                            .peer_id_to_addr
                            .upsert_sync(sender_peer_id.clone(), sender_socket_addr);
                        debug!(
                            "BIDIRECTIONAL: Registered incoming connection - peer_id={} addr={}",
                            sender_peer_id, sender_socket_addr
                        );
                    }
                    if let Some(peer_info) = gossip_state
                        .peers
                        .get_mut(&sender_socket_addr)
                        .filter(|_| admitted)
                    {
                        let prev_failures = peer_info.failures;
                        if peer_info.failures > 0 {
                            info!(peer = %sender_socket_addr,
                              prev_failures = prev_failures,
                              "🔄 Resetting failure state after receiving FullSync");
                            peer_info.failures = 0;
                            peer_info.last_failure_time = None;
                            peer_info.last_failure_instant = None;
                        }
                        peer_info.last_success = crate::current_timestamp();
                        // Inbound payload from peer — proves app-level liveness.
                        // See `handle_incoming_message::DeltaGossip` for the
                        // full rationale.
                        peer_info.last_response_received_ms = crate::current_timestamp_millis();
                    }
                    if admitted {
                        gossip_state.full_sync_exchanges += 1;
                    }
                }

                // Send back our state as a response so the sender can receive our actors
                // This is critical for late-joining nodes (like Node C) to get existing state
                {
                    // Get our current state
                    let (our_local_actors, our_known_actors, our_sequence) = {
                        let (local_actors, known_actors) = registry.snapshot_actor_pairs();
                        let gossip_state = registry.gossip_state.lock().await;
                        (local_actors, known_actors, gossip_state.gossip_sequence)
                    };

                    // Calculate sizes before moving
                    let local_actors_count = our_local_actors.len();
                    let known_actors_count = our_known_actors.len();

                    // Create a FullSyncResponse message
                    let response = RegistryMessage::FullSyncResponse {
                        local_actors: our_local_actors,
                        known_actors: our_known_actors,
                        sender_peer_id: registry.peer_id.clone(), // Use peer ID
                        sender_bind_addr: registry.advertised_bind_addr_for_wire(), // reachable advertised address (NAT-aware); None for client-only
                        sequence: our_sequence,
                        wall_clock_time: crate::current_timestamp(),
                        extensions: registry
                            .gossip_extensions_for_outbound(
                                sender_socket_addr,
                                crate::current_timestamp_nanos(),
                            )
                            .await,
                    };

                    if rejected_by_compact_cap > 0 {
                        warn!(
                            peer = %sender_socket_addr,
                            rejected_by_compact_cap,
                            max = registry.config.max_message_size,
                            "Skipping FullSyncResponse after incoming FullSync exceeded compact frame budget"
                        );
                        return Ok(());
                    }

                    // Send the response back through existing connection.
                    // Split oversized snapshots the same way periodic gossip
                    // does; a truncated FullSyncResponse would omission-prune.
                    let payloads = match registry.encode_outbound_gossip_for_inline_limit(&response)
                    {
                        Ok(payloads) => payloads,
                        Err(e) => {
                            warn!(error = %e, "Failed to encode FullSync response");
                            return Ok(());
                        }
                    };

                    // Try to send immediately on existing connection
                    {
                        debug!(
                            "FULLSYNC RESPONSE: Node {} is about to acquire connection pool lock",
                            registry.bind_addr
                        );
                        let pool = &registry.connection_pool;
                        debug!(
                            "FULLSYNC RESPONSE: Node {} got pool lock, pool has {} total entries",
                            registry.bind_addr,
                            pool.connection_count()
                        );
                        debug!("FULLSYNC RESPONSE: Pool instance address: {:p}", &*pool);

                        // Log details about each connection.
                        pool.connections_by_addr.iter_sync(|addr, conn| {
                            debug!(
                                "FULLSYNC RESPONSE: Connection to {} - state={:?}",
                                addr,
                                conn.get_state()
                            );
                            true
                        });

                        // Debug: Log what connections we have
                        let mut available_addrs: Vec<SocketAddr> = Vec::new();
                        pool.connections_by_addr.iter_sync(|addr, _| {
                            available_addrs.push(*addr);
                            true
                        });
                        debug!(
                            "FULLSYNC RESPONSE DEBUG: Available connections by addr: {:?}",
                            available_addrs
                        );
                        debug!("FULLSYNC RESPONSE DEBUG: Available node mappings: {:?}", {
                            let mut mappings: Vec<(crate::PeerId, SocketAddr)> = Vec::new();
                            pool.peer_id_to_addr.iter_sync(|peer_id, addr| {
                                mappings.push((peer_id.clone(), *addr));
                                true
                            });
                            mappings
                        });
                        debug!(
                            "FULLSYNC RESPONSE DEBUG: Looking for connection to sender_peer_id: {}",
                            sender_peer_id
                        );
                        debug!(
                            "FULLSYNC RESPONSE DEBUG: sender_socket_addr={}",
                            sender_socket_addr
                        );

                        let mut send_result = Ok(());
                        for payload in payloads {
                            let header = bytes::Bytes::copy_from_slice(
                                &framing::try_write_gossip_frame_prefix(payload.len())?,
                            );
                            send_result = match pool.send_to_peer_id_parts(
                                &sender_peer_id,
                                header.clone(),
                                payload.clone(),
                            ) {
                                Ok(()) => Ok(()),
                                Err(e) => {
                                    warn!("Failed to send via peer ID {}: {}", sender_peer_id, e);
                                    pool.send_lock_free_parts(sender_socket_addr, header, payload)
                                }
                            };
                            if send_result.is_err() {
                                break;
                            }
                        }

                        if send_result.is_err() {
                            warn!(
                                "Primary send failed for peer {}, no fallback available",
                                sender_peer_id
                            );
                        }

                        match send_result {
                            Ok(()) => {
                                debug!(peer = %sender_socket_addr,
                                  peer_id = %sender_peer_id,
                                  local_actors = local_actors_count,
                                  known_actors = known_actors_count,
                                  bind_addr = %registry.bind_addr,
                                  "📤 RESPONSE: Successfully sent FullSync response with our state");
                            }
                            Err(e) => {
                                // If we can't send immediately, queue it for the next gossip round
                                warn!(peer = %sender_socket_addr,
                                  peer_id = %sender_peer_id,
                                  error = %e,
                                  "Could not send FullSync response immediately - will be sent in next gossip round");

                                // Store in gossip state to be sent during next gossip round.
                                // Gated on `from_current_session`: `sender_socket_addr` is a
                                // bind address, not a connection instance, so a stale/draining
                                // connection's inbound traffic resolves to the SAME PeerInfo
                                // entry the current session owns. Without this gate, a
                                // superseded connection could force the legitimate session's
                                // gossip strategy into full-sync-every-round by repeatedly
                                // failing this send path.
                                if from_current_session {
                                    let mut gossip_state = registry.gossip_state.lock().await;

                                    // Mark that we need to send a full sync to this peer
                                    if let Some(peer_info) =
                                        gossip_state.peers.get_mut(&sender_socket_addr)
                                    {
                                        // Force a full sync on the next gossip round
                                        peer_info.consecutive_deltas = peer_info
                                            .consecutive_deltas
                                            .max(registry.config.full_sync_interval);
                                        info!(peer = %sender_socket_addr,
                                          "Marked peer for full sync in next gossip round");
                                    }
                                }
                            }
                        }
                    }
                }

                Ok(())
            }
            RegistryMessage::FullSyncRequest {
                sender_peer_id,
                sender_bind_addr: _, // Not used for requests, but must be present
                sequence: _,
                wall_clock_time: _,
            } => {
                debug!(
                    sender = %sender_peer_id,
                    "received full sync request on bidirectional connection"
                );

                {
                    let mut gossip_state = registry.gossip_state.lock().await;
                    gossip_state.full_sync_exchanges += 1;
                }

                // Note: Response will be sent during regular gossip rounds
                Ok(())
            }
            // Handle response messages (these can arrive on incoming connections too)
            RegistryMessage::DeltaGossipResponse { delta, extensions } => {
                let Some(authenticated_sender_peer_id) = authenticated_peer_id.as_ref() else {
                    warn!(
                        tcp_source = %_peer_addr,
                        claimed_sender = %delta.sender_peer_id,
                        "Ignoring DeltaGossipResponse without an authenticated transport identity"
                    );
                    return Ok(());
                };
                if authenticated_sender_peer_id != &delta.sender_peer_id {
                    warn!(
                        tcp_source = %_peer_addr,
                        authenticated_sender = %authenticated_sender_peer_id,
                        claimed_sender = %delta.sender_peer_id,
                        "Ignoring DeltaGossipResponse whose claimed sender does not match the authenticated transport"
                    );
                    return Ok(());
                }
                debug!(
                    sender = %delta.sender_peer_id,
                    changes = delta.changes.len(),
                    "received delta gossip response on bidirectional connection"
                );
                let sender_socket_addr =
                    resolve_peer_state_addr(&registry, Some(&delta.sender_peer_id), _peer_addr)
                        .await;
                registry.record_inbound_gossip_extensions(
                    sender_socket_addr,
                    extensions,
                    crate::current_timestamp_nanos(),
                );

                // Gated the same way the DeltaGossip branch above is: once a
                // session is armed for this peer, only its own connection's
                // deltas may be applied. The captured generation is
                // rechecked atomically inside `apply_delta_from`, under its
                // own lock, immediately before applying any change -- this
                // lock is released before that call, leaving a gap a newer
                // session can arm in.
                let (from_current_session, captured_epoch) = {
                    let mut gossip_state = registry.gossip_state.lock().await;
                    if let Some(peer_info) = gossip_state.peers.get_mut(&sender_socket_addr) {
                        let allowed = registry.peer_info_is_from_current_session(
                            &delta.sender_peer_id,
                            peer_info,
                            Some(session_source),
                        );
                        (allowed, Some(peer_info.current_session_epoch))
                    } else {
                        (true, None)
                    }
                };
                if !from_current_session {
                    debug!(
                        peer = %sender_socket_addr,
                        "ignoring delta gossip response from a connection that is not \
                         this peer's current authenticated session"
                    );
                    return Ok(());
                }

                // Same §1.6 trust anchor as the DeltaGossip branch above:
                // responses also carry actor additions, and repair must use
                // the verified socket address of this connection.
                if let Err(err) = registry
                    .apply_delta_from(
                        delta,
                        Some(_peer_addr),
                        captured_epoch.map(|generation| (sender_socket_addr, generation)),
                    )
                    .await
                {
                    warn!(error = %err, "failed to apply delta from response");
                } else {
                    let mut gossip_state = registry.gossip_state.lock().await;
                    gossip_state.delta_exchanges += 1;
                }
                Ok(())
            }
            RegistryMessage::FullSyncResponse {
                local_actors,
                known_actors,
                sender_peer_id,
                sender_bind_addr,
                sequence,
                wall_clock_time,
                extensions,
            } => {
                let Some(authenticated_sender_peer_id) = authenticated_peer_id.as_ref() else {
                    warn!(
                        tcp_source = %_peer_addr,
                        claimed_sender = %sender_peer_id,
                        "Ignoring FullSyncResponse without an authenticated transport identity"
                    );
                    return Ok(());
                };
                if authenticated_sender_peer_id != &sender_peer_id {
                    warn!(
                        tcp_source = %_peer_addr,
                        authenticated_sender = %authenticated_sender_peer_id,
                        claimed_sender = %sender_peer_id,
                        "Ignoring FullSyncResponse whose claimed sender does not match the authenticated transport"
                    );
                    return Ok(());
                }

                let advertised_sender_addr =
                    resolve_peer_addr_checked(sender_bind_addr.as_deref(), _peer_addr);
                if advertised_sender_addr.is_none() {
                    warn!(
                        tcp_source = %_peer_addr,
                        sender = %sender_peer_id,
                        sender_bind_addr = ?sender_bind_addr,
                        "Ignoring non-dialable FullSyncResponse bind hint; binding authenticated payload to transport source"
                    );
                }

                let Some((sender_socket_addr, commit_seq)) = claim_authenticated_gossip_addr(
                    &registry,
                    advertised_sender_addr,
                    _peer_addr,
                    authenticated_sender_peer_id,
                    session_source,
                    connection_instance_id,
                )
                .await
                else {
                    warn!(
                        tcp_source = %_peer_addr,
                        sender = %sender_peer_id,
                        claimed_addr = ?advertised_sender_addr,
                        "Rejecting FullSyncResponse address claim: ownership conflict"
                    );
                    return Ok(());
                };

                {
                    // Extension/clock state is address-keyed, so it is
                    // admitted and written under the same `gossip_state`
                    // guard, exactly like the FullSync arm: a claim the
                    // address has already moved past must record nothing.
                    let mut gossip_state = registry.gossip_state.lock().await;
                    if !gossip_state.admit_ownership_projection(sender_socket_addr, commit_seq) {
                        drop(gossip_state);
                        debug!(
                            tcp_source = %_peer_addr,
                            sender = %sender_peer_id,
                            claimed_addr = %sender_socket_addr,
                            commit_seq,
                            "address ownership advanced past this FullSyncResponse claim; \
                             dropping it"
                        );
                        return Ok(());
                    }
                    registry.record_inbound_gossip_extensions(
                        sender_socket_addr,
                        extensions,
                        crate::current_timestamp_nanos(),
                    );
                }

                debug!(
                    sender = %sender_peer_id,
                    bind_addr = %sender_socket_addr,
                    tcp_source = %_peer_addr,
                    local_actors = local_actors.len(),
                    known_actors = known_actors.len(),
                    "RECEIVED: FullSyncResponse from peer (using bind_addr)"
                );

                let mut rejected_by_compact_cap = 0usize;
                let from_current_session = registry
                    .merge_full_sync_from_owned_tracking_compact_cap(
                        local_actors.into_iter().collect(),
                        known_actors.into_iter().collect(),
                        sender_peer_id.clone(),
                        sender_socket_addr,
                        Some(_peer_addr),
                        Some(session_source),
                        sequence,
                        wall_clock_time,
                        commit_seq,
                        &mut rejected_by_compact_cap,
                    )
                    .await;

                // Reset failure state when receiving response
                let mut gossip_state = registry.gossip_state.lock().await;

                // Same guard, same check: the peer-entry migration and the
                // failure/health bookkeeping below are both keyed on the
                // claimed address and must not be applied on behalf of a
                // claim that has since been displaced.
                if !gossip_state.admit_ownership_projection(sender_socket_addr, commit_seq) {
                    drop(gossip_state);
                    debug!(
                        sender = %sender_peer_id,
                        claimed_addr = %sender_socket_addr,
                        commit_seq,
                        "address ownership advanced past this FullSyncResponse claim; \
                         skipping peer-state update"
                    );
                    return Ok(());
                }

                if registry.registry_owner.routes_to(&sender_socket_addr)
                    == Some(sender_peer_id.clone())
                {
                    let pool = &registry.connection_pool;
                    let _ = pool
                        .peer_id_to_addr
                        .upsert_sync(sender_peer_id.clone(), sender_socket_addr);
                    debug!(
                        "BIDIRECTIONAL: Updated connection mapping from FullSyncResponse - peer_id={} addr={}",
                        sender_peer_id, sender_socket_addr
                    );
                }

                // If the resolved bind address differs from the TCP source address,
                // migrate the peer entry without overwriting state already
                // established at the bind key.
                if sender_socket_addr != _peer_addr && _peer_addr != registry.bind_addr {
                    if let Some(node_id) = gossip_state
                        .peers
                        .get(&_peer_addr)
                        .and_then(|peer| peer.node_id)
                    {
                        info!(
                            old_addr = %_peer_addr,
                            new_addr = %sender_socket_addr,
                            node_id = ?node_id,
                            "🔄 Migrating peer info from ephemeral TCP source to bind address from FullSyncResponse"
                        );
                    }
                    gossip_state.migrate_peer_entry(_peer_addr, sender_socket_addr);
                }

                // Failure/health bookkeeping must only be attributable to
                // the CURRENT authenticated session -- see the FullSync arm
                // above for the full rationale. Gated on the same
                // `from_current_session` verdict `merge_full_sync_from`
                // already computed for the actor/sequence state.
                if from_current_session {
                    if let Some(peer_info) = gossip_state.peers.get_mut(&sender_socket_addr) {
                        if peer_info.failures > 0 {
                            info!(peer = %sender_socket_addr,
                                prev_failures = peer_info.failures,
                                "resetting failure state after receiving FullSyncResponse");
                            peer_info.failures = 0;
                            peer_info.last_failure_time = None;
                            peer_info.last_failure_instant = None;
                        }
                        peer_info.last_success = crate::current_timestamp();
                        // Inbound payload from peer — proves app-level liveness.
                        peer_info.last_response_received_ms = crate::current_timestamp_millis();
                    }
                }

                if from_current_session {
                    gossip_state.full_sync_exchanges += 1;
                }
                Ok(())
            }
            RegistryMessage::PeerListGossip {
                peers,
                timestamp,
                // The wire `sender_addr` is an unauthenticated, sender-chosen
                // string. Never use it for attribution — bind everything to the
                // authenticated connection address (`peer_state_addr`) instead so
                // logs/merge cannot be misattributed to another peer.
                sender_addr: _wire_sender_addr,
            } => {
                let peer_state_addr = resolve_peer_state_addr(&registry, None, _peer_addr).await;
                let authenticated_sender = peer_state_addr.to_string();
                debug!(
                    peer_count = peers.len(),
                    timestamp = timestamp,
                    sender = %authenticated_sender,
                    "received peer list gossip message"
                );

                // Accept peer list only from connected peers
                if !registry.has_active_connection(&peer_state_addr).await {
                    debug!(
                        peer = %peer_state_addr,
                        "ignoring peer list gossip from non-connected peer"
                    );
                    return Ok(());
                }

                if !registry.peer_supports_peer_list(&peer_state_addr).await {
                    debug!(
                        peer = %peer_state_addr,
                        "ignoring peer list gossip from peer without capability"
                    );
                    return Ok(());
                }

                let candidates = registry
                    .on_peer_list_gossip_from(
                        peers,
                        &authenticated_sender,
                        authenticated_peer_id.as_ref(),
                        timestamp,
                    )
                    .await;

                if candidates.is_empty() {
                    return Ok(());
                }

                let candidates_for_tracker = candidates.clone();
                let registry_weak = std::sync::Arc::downgrade(&registry);
                let discovery_handle = tokio::spawn(async move {
                    for (addr, _claim_generation) in candidates {
                        let Some(registry_clone) = registry_weak.upgrade() else {
                            break;
                        };
                        if registry_clone.is_shutdown().await {
                            break;
                        }
                        // PeerListGossip is only a discovery hint. Keep its
                        // claimed identity in `known_peers` (where
                        // `on_peer_list_gossip` put it), but create no
                        // exclusive owner/route until a TLS dial or accept
                        // verifies the address itself.
                        registry_clone.add_peer(addr).await;

                        match registry_clone.get_connection(addr).await {
                            Ok(_) => {
                                registry_clone.mark_peer_connected(addr).await;
                                debug!(peer = %addr, "connected to discovered peer");
                            }
                            Err(e) => {
                                registry_clone.mark_peer_failed(addr).await;
                                warn!(peer = %addr, error = %e, "failed to connect to discovered peer");
                            }
                        }
                    }
                });

                // Track the discovery task (H-004): keep at most one dial
                // task alive and release generations stranded by its abort.
                registry
                    .track_discovery_task(discovery_handle.abort_handle(), candidates_for_tracker)
                    .await;

                Ok(())
            }
        }
    })
}
