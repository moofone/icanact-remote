use std::{net::SocketAddr, sync::Arc};

use tokio::{net::TcpStream, time::Instant};
use tracing::{debug, info, instrument, warn};

use super::v5_parser::{MessageReadResult, read_message_from_tls_reader};
use crate::{
    GossipNodeId,
    registry::{GossipRegistry, RegistryMessage},
};

pub(super) fn resolve_inbound_peer_state_addr(
    sender_bind_addr: Option<&str>,
    peer_addr: SocketAddr,
    configured_addr: Option<SocketAddr>,
) -> SocketAddr {
    let Some(sender_bind_addr) = sender_bind_addr else {
        return configured_addr.unwrap_or(peer_addr);
    };

    let resolved_sender_addr = sender_bind_addr.parse::<SocketAddr>().ok().and_then(|_| {
        crate::registry::resolve_peer_addr_checked(Some(sender_bind_addr), peer_addr)
    });

    if let Some(resolved_sender_addr) = resolved_sender_addr {
        return resolved_sender_addr;
    }

    if let Some(configured_addr) = configured_addr {
        warn!(
            sender_bind_addr,
            peer_addr = %peer_addr,
            configured_addr = %configured_addr,
            "ignoring non-dialable inbound advertised bind; using configured peer address"
        );
        return configured_addr;
    }

    warn!(
        sender_bind_addr,
        peer_addr = %peer_addr,
        "ignoring non-dialable inbound advertised bind; using observed source address"
    );
    peer_addr
}

pub(super) fn inbound_addr_claim_kind(
    peer_state_addr: SocketAddr,
    observed_addr: SocketAddr,
    required_addr: Option<SocketAddr>,
) -> crate::addr_ownership::ClaimKind {
    if peer_state_addr == observed_addr || required_addr == Some(peer_state_addr) {
        crate::addr_ownership::ClaimKind::Verified
    } else {
        crate::addr_ownership::ClaimKind::Provisional
    }
}

/// Attach Hello capabilities only after address arbitration accepted an
/// attribution for this authenticated connection. The observed-source entry
/// is safe to associate when any claim succeeds, but a fully rejected
/// handshake must not mutate the capability projections of an existing owner.
pub(super) async fn associate_inbound_capabilities_after_claim(
    registry: &GossipRegistry,
    observed_addr: SocketAddr,
    node_id: GossipNodeId,
    effective_addr: Option<SocketAddr>,
) {
    let Some(effective_addr) = effective_addr else {
        return;
    };
    registry
        .associate_peer_capabilities_with_node(observed_addr, node_id)
        .await;
    if effective_addr != observed_addr {
        registry
            .associate_peer_capabilities_with_node(effective_addr, node_id)
            .await;
    }
}

/// Undo ownership created solely for an inbound candidate that subsequently
/// loses the connection tie-break. The owner actor's claim receipt proves
/// that this exact command created ownership from an unowned address; the
/// generation-pinned release cannot withdraw an incumbent or a later refresh.
async fn rollback_rejected_inbound_claim(
    registry: &GossipRegistry,
    addr: SocketAddr,
    peer_id: &crate::PeerId,
    claim_generation: crate::registry_owner::CommitSeq,
    prior_projection: crate::registry::InboundClaimProjectionSnapshot,
    rejected_instance_id: u64,
) {
    let Some(release_seq) = registry
        .registry_owner
        .release(addr, peer_id.clone(), claim_generation)
        .await
    else {
        return;
    };

    {
        let mut state = registry.gossip_state.lock().await;
        state.tombstone_ownership_projection(addr, release_seq);
    }

    let _ = registry
        .restore_inbound_claim_projection_for_instance(
            addr,
            peer_id,
            &prior_projection,
            Some(rejected_instance_id),
        )
        .await;
}

/// RAII reservation for an unallowlisted inbound connection slot so concurrent
/// bursts cannot bypass `max_pooled_connections` across `.await` points.
struct UnallowlistedInboundReservation {
    counter: Arc<std::sync::atomic::AtomicUsize>,
}

impl UnallowlistedInboundReservation {
    fn try_acquire(registry: &GossipRegistry, active_cap: usize) -> Option<Self> {
        let counter = registry.reserved_unallowlisted_inbound.clone();
        loop {
            let reserved = counter.load(std::sync::atomic::Ordering::Acquire);
            let current = registry.connection_pool.connection_count();
            if current.saturating_add(reserved) >= active_cap {
                return None;
            }
            if counter
                .compare_exchange_weak(
                    reserved,
                    reserved.saturating_add(1),
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                )
                .is_ok()
            {
                return Some(Self { counter });
            }
        }
    }
}

impl Drop for UnallowlistedInboundReservation {
    fn drop(&mut self) {
        self.counter
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Clear address-keyed peer capabilities ONLY when `addr` does not currently
/// hold a different live connection instance (e.g. a concurrent winning
/// outbound session).
fn clear_peer_capabilities_if_not_other_live(
    registry: &GossipRegistry,
    addr: &SocketAddr,
    rejected_instance_id: u64,
) {
    let other_live = registry
        .connection_pool
        .connections_by_addr
        .read_sync(addr, |_, conn| {
            conn.stream_handle
                .as_ref()
                .is_some_and(|handle| handle.instance_id() != rejected_instance_id)
        })
        .unwrap_or(false);
    if !other_live {
        registry.clear_peer_capabilities(addr);
    }
}

/// Handle incoming TCP connections - immediately set up bidirectional communication
#[instrument(skip(stream, registry, handshake_permit), fields(peer = %peer_addr))]
pub(super) async fn handle_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    registry: Arc<GossipRegistry>,
    // Inbound-handshake admission permit (R6). Dropped on any early return
    // here (TLS accept / hello failure) and handed to the TLS handler on
    // success so it can be released the moment the peer is identified.
    handshake_permit: tokio::sync::OwnedSemaphorePermit,
) {
    let Some(tls_config) = registry.tls_config.clone() else {
        warn!(peer = %peer_addr, "stream connection received without TLS config");
        return;
    };

    let acceptor = tls_config.acceptor();
    let tls_accept_started = Instant::now();
    info!(
        target: "icanact_remote_lifecycle",
        peer = %peer_addr,
        timeout_ms = registry.config.connection_timeout.as_millis(),
        "inbound_tls_accept_start"
    );
    match tokio::time::timeout(registry.config.connection_timeout, acceptor.accept(stream)).await {
        Err(_) => {
            warn!(
                target: "icanact_remote_lifecycle",
                peer = %peer_addr,
                timeout_ms = registry.config.connection_timeout.as_millis(),
                elapsed_ms = tls_accept_started.elapsed().as_millis(),
                "TLS accept timed out"
            );
        }
        Ok(Err(err)) if crate::tls::allowlist::peer_not_allowed(&err).is_some() => {
            // Typed allowlist rejection: the verifier already emitted one
            // rate-limited line for this identity; stay quiet here so
            // repeated attempts cannot storm the log.
            debug!(
                target: "icanact_remote_lifecycle",
                peer = %peer_addr,
                error = %err,
                "inbound TLS handshake rejected by peer allowlist"
            );
        }
        Ok(Err(err)) => {
            // `UnexpectedEof` here means the peer closed the raw TCP socket
            // before completing (often before *starting*) the TLS record
            // exchange — rustls surfaces this as "tls handshake eof" even
            // though no TLS negotiation (cert, cipher, protocol version) was
            // ever attempted. Logging this under the same "TLS accept
            // failed" label as a genuine cert/crypto rejection sends
            // diagnosis toward the wrong layer (misdiagnosed as a TLS/cert
            // problem during the 2026-06 devnet incident, when the actual
            // cause was connection-lifecycle churn: the dialer's own
            // duplicate-connection tie-break or supervisor retry closing the
            // TCP connection pre-ClientHello). Label it distinctly so a
            // sustained burst of these points at reconnect/tie-break churn,
            // not at TLS configuration.
            let is_pre_handshake_eof = err.kind() == std::io::ErrorKind::UnexpectedEof;
            if is_pre_handshake_eof {
                warn!(
                    target: "icanact_remote_lifecycle",
                    peer = %peer_addr,
                    elapsed_ms = tls_accept_started.elapsed().as_millis(),
                    error = %err,
                    "inbound_pre_handshake_eof (peer closed TCP before/without sending TLS handshake bytes - likely reconnect/tie-break churn on the dialer, not a TLS/cert failure)"
                );
            } else {
                warn!(
                    target: "icanact_remote_lifecycle",
                    peer = %peer_addr,
                    elapsed_ms = tls_accept_started.elapsed().as_millis(),
                    error = %err,
                    "TLS accept failed"
                );
            }
        }
        Ok(Ok(mut tls_stream)) => {
            info!(
                target: "icanact_remote_lifecycle",
                peer = %peer_addr,
                elapsed_ms = tls_accept_started.elapsed().as_millis(),
                "inbound_tls_accept_ok"
            );
            let negotiated_alpn = tls_stream
                .get_ref()
                .1
                .alpn_protocol()
                .map(|proto| proto.to_vec());
            let peer_node_id = tls_stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .and_then(|cert| crate::tls::extract_node_id_from_cert(cert).ok());

            let hello_started = Instant::now();
            let capabilities = match tokio::time::timeout(
                registry.config.connection_timeout,
                crate::handshake::perform_hello_handshake_with_role(
                    &mut tls_stream,
                    negotiated_alpn.as_deref(),
                    registry.config.enable_peer_discovery,
                    registry.config.schema_hash,
                    registry.boot_id,
                    registry.config.client_only,
                ),
            )
            .await
            {
                Ok(Ok(caps)) => {
                    info!(
                        target: "icanact_remote_lifecycle",
                        peer = %peer_addr,
                        peer_node_id = %peer_node_id
                            .as_ref()
                            .map(|node_id| node_id.fmt_short())
                            .unwrap_or_else(|| "unknown".to_string()),
                        elapsed_ms = hello_started.elapsed().as_millis(),
                        "inbound_hello_handshake_ok"
                    );
                    caps
                }
                Ok(Err(err)) => {
                    warn!(
                        target: "icanact_remote_lifecycle",
                        peer = %peer_addr,
                        elapsed_ms = hello_started.elapsed().as_millis(),
                        error = %err,
                        "Hello handshake failed, closing inbound TLS connection"
                    );
                    return;
                }
                Err(_) => {
                    warn!(
                        target: "icanact_remote_lifecycle",
                        peer = %peer_addr,
                        timeout_ms = registry.config.connection_timeout.as_millis(),
                        elapsed_ms = hello_started.elapsed().as_millis(),
                        "Hello handshake timed out, closing inbound TLS connection"
                    );
                    return;
                }
            };

            // REMOTE-3 / REMOTE-4: defer publishing peer capabilities and remote
            // client-only role until `handle_incoming_connection_tls_with_capabilities`
            // confirms authenticated identity, address arbitration, and tie-break acceptance.
            let registry_weak = Arc::downgrade(&registry);
            match handle_incoming_connection_tls_with_capabilities(
                tls_stream,
                peer_addr,
                registry,
                Some(registry_weak),
                peer_node_id,
                Some(handshake_permit),
                Some(capabilities),
            )
            .await
            {
                ConnectionCloseOutcome::Normal { node_id } => {
                    debug!(peer = %peer_addr, ?node_id, "stream connection closed");
                }
                ConnectionCloseOutcome::DroppedByTieBreaker => {
                    debug!(peer = %peer_addr, "stream connection dropped by tie-breaker");
                }
            }
        }
    }
}

#[allow(dead_code)]
pub(super) enum ConnectionCloseOutcome {
    Normal { node_id: Option<String> },
    DroppedByTieBreaker,
}

pub(super) fn inbound_tls_sender_is_authenticated(
    peer_node_id: Option<crate::GossipNodeId>,
    claimed_node_id: crate::GossipNodeId,
) -> bool {
    peer_node_id.is_some_and(|authenticated_node_id| authenticated_node_id == claimed_node_id)
}

/// Handle an incoming TLS connection - processes all messages over encrypted stream
#[allow(dead_code)]
pub(super) async fn handle_incoming_connection_tls<S>(
    stream: S,
    peer_addr: SocketAddr,
    registry: Arc<GossipRegistry>,
    registry_weak: Option<std::sync::Weak<GossipRegistry>>,
    peer_node_id: Option<crate::GossipNodeId>,
    handshake_permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> ConnectionCloseOutcome
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    handle_incoming_connection_tls_with_capabilities(
        stream,
        peer_addr,
        registry,
        registry_weak,
        peer_node_id,
        handshake_permit,
        None,
    )
    .await
}

#[allow(dead_code)]
async fn handle_incoming_connection_tls_with_capabilities<S>(
    mut stream: S,
    peer_addr: SocketAddr,
    registry: Arc<GossipRegistry>,
    _registry_weak: Option<std::sync::Weak<GossipRegistry>>,
    peer_node_id: Option<crate::GossipNodeId>,
    // Inbound-handshake admission permit (R6). Released once the peer is
    // identified below so it bounds only the half-open handshake window, not
    // the lifetime of the established connection. `None` for non-admission
    // call paths (tests).
    mut handshake_permit: Option<tokio::sync::OwnedSemaphorePermit>,
    inbound_capabilities: Option<crate::handshake::PeerCapabilities>,
) -> ConnectionCloseOutcome
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let max_message_size = registry.config.max_message_size;
    let aligned_pool = registry.connection_pool.aligned_bytes_pool();
    // Allocate the physical connection identity before the first
    // certificate-backed claim. The same id is installed on the stream
    // handle below and carried by teardown, so a reused TCP source cannot
    // alias a replacement session's receipt.
    let connection_instance_id =
        crate::connection_pool::LockFreeStreamHandle::allocate_instance_id();

    // First, read the initial message to identify the sender.
    //
    // R6: bound ONLY this initial read. A peer that completes the TLS handshake
    // but never sends a first frame would otherwise hold the half-open
    // connection (and its handshake task slot) open indefinitely. We do NOT add
    // a timeout to the steady-state read loop below — that would tax the message
    // hot path; this guard applies only to connection setup.
    let connection_timeout = registry.config.connection_timeout;
    let msg_result = match tokio::time::timeout(
        connection_timeout,
        read_message_from_tls_reader(&mut stream, max_message_size, Some(&aligned_pool)),
    )
    .await
    {
        Ok(result) => result,
        Err(_elapsed) => {
            warn!(
                peer_addr = %peer_addr,
                timeout_ms = connection_timeout.as_millis(),
                "⚠️ Inbound first-read timed out before any frame arrived - dropping connection"
            );
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
    };
    let known_node_id = match peer_node_id {
        Some(node_id) => Some(node_id),
        None => registry.lookup_node_id(&peer_addr).await,
    };

    let (sender_node_id, _initial_correlation_id, sender_bind_addr_opt) = match &msg_result {
        Ok(MessageReadResult::RouteBound) => {
            warn!(peer_addr = %peer_addr, "RouteBind arrived before connection setup");
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
        Ok(MessageReadResult::Gossip(msg, correlation_id)) => {
            let (node_id, bind_addr) = match msg {
                RegistryMessage::DeltaGossip { delta, .. } => (delta.sender_peer_id.to_hex(), None),
                RegistryMessage::FullSync {
                    sender_peer_id,
                    sender_bind_addr,
                    ..
                } => (sender_peer_id.to_hex(), sender_bind_addr.clone()),
                RegistryMessage::FullSyncRequest {
                    sender_peer_id,
                    sender_bind_addr,
                    ..
                } => (sender_peer_id.to_hex(), sender_bind_addr.clone()),
                RegistryMessage::FullSyncResponse {
                    sender_peer_id,
                    sender_bind_addr,
                    ..
                } => (sender_peer_id.to_hex(), sender_bind_addr.clone()),
                RegistryMessage::DeltaGossipResponse { delta, .. } => {
                    (delta.sender_peer_id.to_hex(), None)
                }
                RegistryMessage::PeerListGossip { sender_addr, .. } => (sender_addr.clone(), None),
            };
            (node_id, *correlation_id, bind_addr)
        }
        Ok(MessageReadResult::AskRaw { correlation_id, .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), Some(*correlation_id), None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Ask request arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::Response { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Response arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::AskNack { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "AskNack arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::DirectAsk { correlation_id, .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), Some(*correlation_id), None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "DirectAsk arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::DirectResponse { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Response arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::PubSub { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "PubSub frame arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::Actor { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Actor frame arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::Streaming { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Streaming frame arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::StreamAbort { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(peer_addr = %peer_addr, "StreamAbort arrived before peer GossipNodeId is known");
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::Raw(_)) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Raw message arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Err(e) => {
            if crate::connection_pool::is_orderly_peer_close(&e) {
                debug!(peer_addr = %peer_addr, "peer closed the TLS stream cleanly before its first frame");
            } else {
                warn!(error = %e, peer_addr = %peer_addr, "⚠️ Failed to read initial message from TLS stream - early exit");
            }
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
    };

    info!(
        target: "icanact_remote_lifecycle",
        peer_addr = %peer_addr,
        node_id = %sender_node_id,
        sender_bind_addr = sender_bind_addr_opt
            .as_ref()
            .map(|addr| addr.as_str())
            .unwrap_or("none"),
        "inbound_identified"
    );

    // Hold `handshake_permit` through session admission
    // (`finish_indexing_accepted_connection` / rejection) so half-open/unadmitted
    // bursts remain strictly bounded by `max_inflight_inbound_handshakes`.

    // Update the gossip state with the GossipNodeId for this peer
    // This is critical for bidirectional TLS connections
    let peer_id = match crate::PeerId::from_hex(&sender_node_id) {
        Ok(peer_id) => peer_id,
        Err(err) => {
            warn!(
                peer_addr = %peer_addr,
                error = %err,
                "Invalid peer id in first message; dropping connection"
            );
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
    };
    if peer_id == registry.peer_id {
        warn!(
            peer_addr = %peer_addr,
            peer_id = %peer_id,
            "dropping inbound connection from local registry identity"
        );
        return ConnectionCloseOutcome::Normal { node_id: None };
    }
    let sender_node_id_from_message = match peer_id.try_to_node_id() {
        Some(node_id) => node_id,
        None => {
            warn!(
                peer_addr = %peer_addr,
                peer_id = %peer_id,
                "Peer id in first message is not a valid Ed25519 curve point; dropping connection"
            );
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
    };
    if !inbound_tls_sender_is_authenticated(peer_node_id, sender_node_id_from_message) {
        match peer_node_id {
            Some(authenticated_node_id) => {
                warn!(
                    peer_addr = %peer_addr,
                    authenticated_node_id = %authenticated_node_id.fmt_short(),
                    claimed_node_id = %sender_node_id_from_message.fmt_short(),
                    "TLS client certificate GossipNodeId does not match first message sender; \
                     dropping connection"
                );
            }
            None => {
                warn!(
                    peer_addr = %peer_addr,
                    claimed_node_id = %sender_node_id_from_message.fmt_short(),
                    "TLS client certificate GossipNodeId missing for inbound connection; \
                     dropping connection"
                );
            }
        }
        return ConnectionCloseOutcome::Normal { node_id: None };
    }
    let node_id_opt = Some(sender_node_id_from_message);

    // REMOTE-5 / C-06b: atomically reserve an unallowlisted active-connection
    // slot before allocating per-peer session state so concurrent bursts cannot
    // bypass `max_pooled_connections` across `.await` points.
    let unallowlisted_reservation = if registry.config.inbound_peer_allowlist.is_none()
        && !registry.connection_pool.is_required_peer(&peer_id)
        && !registry.connection_pool.has_connection_by_peer_id(&peer_id)
    {
        let active_cap = registry.config.max_pooled_connections.max(1);
        match UnallowlistedInboundReservation::try_acquire(&registry, active_cap) {
            Some(reservation) => Some(reservation),
            None => {
                warn!(
                    peer_addr = %peer_addr,
                    peer_id = %peer_id,
                    active_cap,
                    "rejecting unallowlisted inbound connection at active connection cap"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
    } else {
        None
    };

    // Early tie-break / RemoteBootId conflict pre-check BEFORE creating any
    // ownership claim or mutating `PeerInfo`/`PeerDiscovery` for duplicates.
    let is_client_only = inbound_capabilities.is_some_and(|caps| caps.remote_client_only);
    let has_live_incumbent = registry
        .connection_pool
        .peer_current_connection_snapshot(&peer_id)
        .is_some_and(|existing_conn| existing_conn.has_live_stream());

    // Prefer the sender's advertised bind address only after validation. If it
    // is rejected, preserve any configured stable address instead of letting an
    // ephemeral TCP source address replace the peer's dial target.
    let sender_bind_addr = sender_bind_addr_opt.as_deref();
    let (route_addr, required_addr) = {
        let pool = &registry.connection_pool;
        let is_valid = |addr: SocketAddr| addr.port() != 0 && !addr.ip().is_unspecified();
        (
            pool.get_configured_peer_addr(&peer_id)
                .filter(|addr| is_valid(*addr)),
            pool.get_required_peer_addr(&peer_id)
                .filter(|addr| is_valid(*addr)),
        )
    };
    let mut peer_state_addr =
        resolve_inbound_peer_state_addr(sender_bind_addr, peer_addr, route_addr);
    let inbound_claim_projection = registry
        .snapshot_inbound_claim_projection(peer_state_addr, peer_addr, &peer_id)
        .await;
    let observed_claim_projection = if peer_state_addr != peer_addr {
        Some(
            registry
                .snapshot_inbound_claim_projection(peer_addr, peer_state_addr, &peer_id)
                .await,
        )
    } else {
        None
    };
    #[cfg(test)]
    crate::lifecycle::record_transport_event(
        crate::lifecycle::TransportLifecycleEvent::InboundOwnershipSnapshotTaken {
            peer: peer_id.clone(),
            addr: peer_state_addr,
        },
    );
    let mut rollback_claim: Option<(
        SocketAddr,
        crate::registry_owner::CommitSeq,
        crate::registry::InboundClaimProjectionSnapshot,
    )> = None;
    let mut deferred_inbound_observation = false;

    if let Some(node_id) = node_id_opt {
        // TLS authenticates `node_id`, but that alone does not prove
        // ownership of `peer_state_addr`: it usually comes straight from
        // the peer's own self-reported `sender_bind_addr`, which the peer
        // fully controls. Only treat the address claim itself as Verified
        // when it is independently corroborated — it matches the raw
        // observed TCP source of this connection, or it matches an address
        // we ourselves configured for this peer. Otherwise the identity is
        // authenticated but the address is merely self-reported:
        // Provisional, and subject to displacement by a genuinely verified
        // claim for the same address (see `addr_ownership::arbitrate`).
        let addr_claim_kind = inbound_addr_claim_kind(peer_state_addr, peer_addr, required_addr);

        let (claim_outcome, claim_receipt) = registry
            .add_connection_scoped_peer_claim_with_instance(
                peer_state_addr,
                node_id,
                addr_claim_kind,
                peer_addr,
                Some(connection_instance_id),
            )
            .await;

        // The address this connection is actually attributed to after
        // arbitration. On rejection, fall back to the raw observed TCP
        // source instead of abandoning bookkeeping outright: that claim is
        // inherently Verified (it depends on nothing the peer can forge),
        // so it is always safe to retry there.
        //
        // `fell_back_to_observed_source` records that this specific claim
        // took that fallback, so the resulting entry can be marked
        // `PeerInfo::transport_source_keyed` further down. It must not be
        // reconstructed later from `effective_addr == peer_addr`: a peer
        // that legitimately dials out from its own listen port also
        // satisfies that equality via the `Accepted` arm below, and must
        // not be misclassified as a fallback attribution.
        let mut fell_back_to_observed_source = false;
        let effective_claim = match claim_outcome {
            crate::addr_ownership::AddrClaimOutcome::Accepted => {
                claim_receipt.map(|receipt| (peer_state_addr, receipt))
            }
            crate::addr_ownership::AddrClaimOutcome::Rejected if peer_state_addr == peer_addr => {
                // The observed source itself was rejected (a different,
                // already-verified owner holds it) -- no safe address is
                // left to attribute this connection to.
                None
            }
            crate::addr_ownership::AddrClaimOutcome::Rejected => {
                warn!(
                    peer_addr = %peer_addr,
                    peer_state_addr = %peer_state_addr,
                    node_id = %node_id.fmt_short(),
                    "rejecting claimed advertised address for inbound peer; falling back to observed source"
                );
                fell_back_to_observed_source = true;
                let (fallback_outcome, fallback_receipt) = registry
                    .add_connection_scoped_peer_claim_with_instance(
                        peer_addr,
                        node_id,
                        crate::addr_ownership::ClaimKind::Verified,
                        peer_addr,
                        Some(connection_instance_id),
                    )
                    .await;
                match fallback_outcome {
                    crate::addr_ownership::AddrClaimOutcome::Accepted => {
                        fallback_receipt.map(|receipt| (peer_addr, receipt))
                    }
                    crate::addr_ownership::AddrClaimOutcome::Rejected => None,
                }
            }
        };

        let Some((effective_addr, claim_receipt)) = effective_claim else {
            warn!(
                peer_addr = %peer_addr,
                peer_state_addr = %peer_state_addr,
                node_id = %node_id.fmt_short(),
                "no safe address attribution remains for inbound peer; dropping connection"
            );
            return ConnectionCloseOutcome::Normal {
                node_id: Some(sender_node_id),
            };
        };
        if claim_receipt.created_ownership() {
            let rollback_projection = if effective_addr == peer_state_addr {
                inbound_claim_projection.clone()
            } else {
                observed_claim_projection
                    .clone()
                    .expect("observed address projection captured when fallback is possible")
            };
            rollback_claim = Some((
                effective_addr,
                claim_receipt.generation(),
                rollback_projection,
            ));
        }
        peer_state_addr = effective_addr;

        if effective_addr != peer_addr {
            let mut gossip_state = registry.gossip_state.lock().await;
            if let Some(peer_info) = gossip_state.peers.get_mut(&effective_addr) {
                peer_info.peer_address = Some(peer_addr);
            }
        } else if fell_back_to_observed_source {
            // Set BEFORE `mark_peer_connected` below: that call's discovery
            // notification (`record_peer_discovery_connected`) reads this
            // flag off the existing entry to decide whether to admit a
            // `PeerDiscovery` slot, so the flag must already be in place
            // the first time discovery is notified, not only after the
            // second, idempotent post-publish re-mark.
            //
            // Goes through `mark_transport_source_keyed_fallback` rather
            // than a direct assignment, passing `claim_receipt`'s own
            // `created_ownership()` -- the authoritative fact of whether
            // THIS fallback claim is what brought `effective_addr` under
            // ownership. A peer that legitimately connects from its own
            // advertised listen port has its entry created by the
            // `Accepted` arm above instead, never by the fallback; a
            // LATER, unrelated claim falling back to that SAME
            // already-owned address is a same-node refresh
            // (`created_ownership() == false`) and must not reclassify it.
            let mut gossip_state = registry.gossip_state.lock().await;
            if let Some(peer_info) = gossip_state.peers.get_mut(&effective_addr) {
                peer_info.mark_transport_source_keyed_fallback(claim_receipt.created_ownership());
            }
        }

        // Notify peer discovery that a connection is established (incoming),
        // skipping client-only peers which must never occupy a discovery slot.
        // Also avoid overwriting incumbent `PeerInfo` for duplicate sessions
        // (`created_ownership() == false` with a live incumbent) before
        // tie-break resolves.
        if !is_client_only && (claim_receipt.created_ownership() || !has_live_incumbent) {
            registry.mark_peer_connected(effective_addr).await;
        }
        // Attribute liveness to the address arbitration accepted and retain
        // the raw TCP source in `PeerInfo::peer_address`. Skip PeerDiscovery
        // for client-only peers so they never leak into `PeerListGossip`, and
        // skip overwriting incumbent `PeerInfo` when a live duplicate already
        // exists.
        if claim_receipt.created_ownership() || !has_live_incumbent {
            registry
                .mark_inbound_connection_observed_with_options(
                    effective_addr,
                    peer_addr,
                    is_client_only,
                )
                .await;
        } else {
            deferred_inbound_observation = true;
        }

        debug!(
            peer_addr = %peer_addr,
            peer_state_addr = %peer_state_addr,
            effective_addr = %effective_addr,
            "Updated gossip state with GossipNodeId for incoming TLS connection"
        );
    }

    // R-6: handoff for the first-frame StreamingState (see io_task). Created
    // before the IO task is spawned; the accept path fills `cell` and notifies
    // once it has processed the first frame, and the IO task awaits `ready` and
    // inherits the state (a fresh state would split a multi-chunk StreamStart
    // that began as the first frame and tear the connection down on chunk 2).
    let streaming_state_handoff = Arc::new(crate::connection_pool::StreamingStateHandoff {
        cell: std::sync::Mutex::new(None),
        ready: tokio::sync::Notify::new(),
    });

    // Register the TLS stream with the connection pool before handling the first message so responses work
    let (response_correlation, response_connection, client_only_session) = {
        let buffer_config = crate::connection_pool::BufferConfig::default()
            .with_ask_window(registry.config.ask_window);
        let correlation_tracker = registry
            .connection_pool
            .get_or_create_correlation_tracker(&peer_id);
        let response_writer = Arc::new(crate::ask_responder::ResponseWriter::new(peer_addr));
        let read_context = crate::connection_pool::ReadContext {
            // `peer_id` was verified above to equal the TLS client
            // certificate's GossipNodeId (`inbound_tls_sender_is_authenticated`).
            authenticated_peer_id: Some(Arc::new(peer_id.clone())),
            streaming_state_handoff: Some(streaming_state_handoff.clone()),
            registry_weak: Arc::downgrade(&registry),
            peer_addr,
            // Inbound: the remote client's actual TCP source (ephemeral
            // port included) is already unique per connection, so it
            // doubles as the R-11 session discriminator directly.
            session_source: peer_addr,
            peer_id: Some(peer_id.clone()),
            max_message_size,
            expected_schema_hash: registry.config.schema_hash,
            aligned_pool: aligned_pool.clone(),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: Some(correlation_tracker.clone()),
            response_writer: Some(response_writer.clone()),
            tell_handler_sync: registry.actor_tell_handler_sync.load_full(),
            tell_handler_sync_context: registry.actor_tell_handler_sync_context.load_full(),
            ask_immediate_handler_sync: registry.actor_ask_immediate_handler_sync.load_full(),
            ask_handler_sync: registry.actor_ask_handler_sync.load_full(),
            sync_actor_handler: registry.actor_message_handler_sync.load_full(),
        };
        let (stream_handle, writer_task_handle, reader_task_handle) =
            crate::connection_pool::LockFreeStreamHandle::new_with_instance_id(
                stream,
                peer_addr,
                crate::connection_pool::ChannelId::Global,
                buffer_config,
                registry.config.schema_hash,
                Some(read_context),
                connection_instance_id,
                false,
            );
        let stream_handle = Arc::new(stream_handle);
        response_writer.bind_stream_handle(stream_handle.clone());

        let mut connection = crate::connection_pool::LockFreeConnection::new(
            peer_state_addr,
            crate::connection_pool::ConnectionDirection::Inbound,
        );
        // `LockFreeConnection::new`'s default only matches the inbound
        // case when `addr == session_source` -- true when `peer_state_addr`
        // (the arbitration-resolved key, possibly the peer's advertised bind
        // address) happens to equal the raw TCP source, but NOT in the
        // common case where arbitration already knows this peer's bind
        // address and keys the connection by it instead. Set it explicitly
        // to `peer_addr`, matching `ReadContext::session_source` above --
        // both must agree for `peer_info_is_from_current_session`'s case-3
        // self-heal to recognize this connection as the live successor.
        connection.session_source = peer_addr;
        connection.stream_handle = Some(stream_handle);
        connection.set_state(crate::connection_pool::ConnectionState::Connected);
        connection.update_last_used();

        // Track the writer task handle (H-004).
        connection
            .task_tracker
            .set_writer(writer_task_handle.abort_handle());
        if let Some(reader_task_handle) = reader_task_handle {
            connection
                .task_tracker
                .set_reader(reader_task_handle.abort_handle());
        }

        // CRITICAL: Get the shared correlation tracker BEFORE wrapping in Arc
        // This ensures the inbound connection uses the same correlation tracker as the outbound connection
        connection.correlation = Some(correlation_tracker);
        debug!(
            peer_id = %peer_id,
            "Set shared correlation tracker on inbound connection before Arc::new"
        );

        // CRITICAL: Set embedded_peer_id so responses can find the shared correlation tracker
        // even after addr_to_peer_id mapping is migrated from ephemeral to bind address
        connection.embedded_peer_id = Some(peer_id.clone());
        connection.authenticated_peer_id = Some(peer_id.clone());
        connection.peer_capabilities = inbound_capabilities.or_else(|| {
            registry
                .peer_capabilities
                .read_sync(&peer_addr, |_, caps| *caps)
        });
        connection.remote_boot_id = connection.peer_capabilities.map(|caps| caps.remote_boot_id);

        let connection_arc = Arc::new(connection);

        // Routed through the shared identity-only chokepoint
        // (`resolve_connection_conflict`, `connection_pool/pool_connect.rs`)
        // for every case, including the "no existing connection observed"
        // fast path below. It still always ACCEPTS a peer's very first
        // connection unconditionally (matching
        // `finalize_new_outbound_connection`'s own `None => AcceptIncoming`
        // precedent) rather than tie-break-checking it, so a legitimate
        // first contact is never rejected merely because this side happens
        // to be the lower-NodeId side.
        //
        // What it must NOT do is treat the `None` snapshot from this
        // decision read as stable and unconditionally publish over it: two
        // concurrent first inbound accepts for the SAME peer can both
        // observe `None` here, and an unconditional `add_connection_by_peer_id`
        // would let the later one silently overwrite the earlier one's
        // already-published session while both sides' indexing/counting
        // proceed independently — a duplicate counted/indexed zombie, the
        // same snapshot-to-publish race the existing-connection arms below
        // close via compare-and-publish. So this arm is routed through the
        // identical `publish_inbound_or_reresolve` + `finish_indexing_accepted_connection`
        // chokepoint with `expected = None`: it installs this candidate only
        // if the peer session slot is still genuinely empty; on CAS-loss
        // (another first-accept won the race) it re-resolves the
        // address-blind tie-break against whichever connection actually won,
        // exactly like the existing-connection arms.
        //
        // This decision snapshot is deliberately taken via the PURE
        // `peer_current_connection_snapshot`, never the self-healing
        // `get_connection_by_peer_id` (reviewer finding P1): the latter
        // clears an observed-unusable current session as a side effect of
        // being read, so a preferred session published for this peer
        // concurrently, in that self-heal's internal check-then-clear gap,
        // could be silently erased before this decision even runs — the
        // exact same defect the outbound-finalize `existing_before` snapshot
        // had. A pure read can never trigger that clear.
        let keep_connection = {
            let pool = &registry.connection_pool;
            let registry_weak = Arc::downgrade(&registry);

            match pool.peer_current_connection_snapshot(&peer_id) {
                None => {
                    let accepted = if pool.publish_inbound_or_reresolve(
                        &peer_id,
                        &connection_arc,
                        None,
                        &registry_weak,
                    ) {
                        let ephemeral_addr = (peer_addr != peer_state_addr).then_some(peer_addr);
                        pool.finish_indexing_accepted_connection(
                            &peer_id,
                            peer_state_addr,
                            ephemeral_addr,
                            &connection_arc,
                        )
                    } else {
                        false
                    };
                    if accepted {
                        info!(
                            target: "icanact_remote_lifecycle",
                            peer_id = %peer_id,
                            peer_addr = %peer_addr,
                            peer_state_addr = %peer_state_addr,
                            "inbound_connection_accepted"
                        );
                    } else {
                        // Lost the re-resolved tie-break against a
                        // concurrently published rival (or a mid-window
                        // evict raced this candidate out before it was
                        // durably indexed): never indexed, never counted,
                        // rejected exactly like the existing-connection
                        // reject arms below.
                        clear_peer_capabilities_if_not_other_live(
                            &registry,
                            &peer_addr,
                            connection_instance_id,
                        );
                    }
                    accepted
                }
                Some(existing_conn) => {
                    let mut duplicate_process = crate::connection_pool::has_conflicting_remote_boot(
                        &existing_conn,
                        &connection_arc,
                    );
                    let decision = if duplicate_process {
                        if crate::connection_pool::probe_incumbent_connection_liveness(
                            &registry,
                            &existing_conn,
                        )
                        .await
                        {
                            crate::connection_pool::ConnectionConflictDecision::RejectIncoming
                        } else {
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                old_addr = %existing_conn.addr,
                                new_addr = %peer_state_addr,
                                "inbound_evict_half_open_incumbent_for_restarted_peer"
                            );
                            duplicate_process = false;
                            crate::connection_pool::ConnectionConflictDecision::AcceptIncoming
                        }
                    } else {
                        let existing_usable = existing_conn.has_live_stream();
                        let keep_existing = existing_usable
                            && registry.should_keep_connection(
                                &peer_id,
                                existing_conn.direction
                                    == crate::connection_pool::ConnectionDirection::Outbound,
                            );
                        let keep_new_inbound = registry.should_keep_connection(&peer_id, false);
                        crate::connection_pool::resolve_authenticated_connection_conflict(
                            &existing_conn,
                            &connection_arc,
                            keep_existing,
                            keep_new_inbound,
                            crate::connection_pool::incoming_session_is_newer(
                                &connection_arc,
                                &existing_conn,
                            ),
                        )
                    };

                    match decision {
                        crate::connection_pool::ConnectionConflictDecision::AcceptIncoming => {
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                addr = %existing_conn.addr,
                                peer_state_addr = %peer_state_addr,
                                "inbound_tiebreak_evict_stale"
                            );
                            // Instance-scoped: only ever tears down the exact
                            // `existing_conn` this decision was computed
                            // about. A peer-wide `disconnect_connection_by_peer_id`
                            // here would tear down whatever is currently
                            // indexed for the peer — including a fresh
                            // replacement a concurrent accept/finalize
                            // published between the decision above and this
                            // call — reproducing the tie-break reconnect
                            // thrash from the inbound-accept side.
                            //
                            // The follow-up publish must NOT be unconditional
                            // either: `disconnect_connection_instance` above
                            // can decline (a fresh session already superseded
                            // `existing_conn`), and an unconditional
                            // `add_connection_by_peer_id` afterward would
                            // still clobber that fresh session — the exact
                            // reviewer finding this closes. Route through the
                            // same compare-and-publish + bounded re-resolve
                            // `finalize_new_outbound_connection` uses, with
                            // `expected` derived from the eviction's own
                            // outcome. A `false` return means the candidate
                            // lost its re-resolved tie-break: it must not be
                            // indexed, counted, or accepted, mirroring the
                            // `RejectIncoming`/`EvictStaleRejectIncoming` arms
                            // below.
                            let evicted =
                                pool.disconnect_connection_instance(&peer_id, &existing_conn);
                            let expected = if evicted {
                                None
                            } else {
                                Some(existing_conn.clone())
                            };
                            if pool.publish_inbound_or_reresolve(
                                &peer_id,
                                &connection_arc,
                                expected.as_ref(),
                                &registry_weak,
                            ) {
                                // A `false` return here means a concurrent
                                // evict/supersede raced this connection out
                                // of the peer session in the window before it
                                // was durably indexed — `finish_indexing_accepted_connection`
                                // has already undone its own writes, so this
                                // gets the IDENTICAL treatment as the
                                // re-resolved tie-break reject arms below.
                                let ephemeral_addr =
                                    (peer_addr != peer_state_addr).then_some(peer_addr);
                                if pool.finish_indexing_accepted_connection(
                                    &peer_id,
                                    peer_state_addr,
                                    ephemeral_addr,
                                    &connection_arc,
                                ) {
                                    true
                                } else {
                                    clear_peer_capabilities_if_not_other_live(
                                        &registry,
                                        &peer_addr,
                                        connection_instance_id,
                                    );
                                    registry.note_tie_break_eviction(&peer_id);
                                    false
                                }
                            } else {
                                clear_peer_capabilities_if_not_other_live(
                                    &registry,
                                    &peer_addr,
                                    connection_instance_id,
                                );
                                registry.note_tie_break_eviction(&peer_id);
                                false
                            }
                        }
                        crate::connection_pool::ConnectionConflictDecision::EvictStaleRejectIncoming => {
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                addr = %existing_conn.addr,
                                peer_state_addr = %peer_state_addr,
                                "inbound_tiebreak_evict_stale"
                            );
                            // Instance-scoped for the same reason as the
                            // `AcceptIncoming` arm above.
                            let _ = pool.disconnect_connection_instance(&peer_id, &existing_conn);
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                peer_state_addr = %peer_state_addr,
                                "inbound_tiebreak_reject_non_preferred_inbound"
                            );
                            clear_peer_capabilities_if_not_other_live(
                                &registry,
                                &peer_addr,
                                connection_instance_id,
                            );
                            // Direct, local evidence of a duplicate-connection
                            // conflict for this peer — arm the storm-prevention
                            // cooldown (narrow: not on generic socket failures).
                            registry.note_tie_break_eviction(&peer_id);
                            false
                        }
                        crate::connection_pool::ConnectionConflictDecision::ReplaceExisting => {
                            if existing_conn.direction
                                == crate::connection_pool::ConnectionDirection::Inbound
                            {
                                info!(
                                    target: "icanact_remote_lifecycle",
                                    peer_id = %peer_id,
                                    old_addr = %existing_conn.addr,
                                    new_addr = %peer_state_addr,
                                    old_session_epoch = ?existing_conn
                                        .stream_handle
                                        .as_ref()
                                        .map(|handle| handle.instance_id()),
                                    new_session_epoch = ?connection_arc
                                        .stream_handle
                                        .as_ref()
                                        .map(|handle| handle.instance_id()),
                                    "inbound_authenticated_session_supersedes_older_epoch"
                                );
                            } else {
                                info!(
                                    target: "icanact_remote_lifecycle",
                                    peer_id = %peer_id,
                                    addr = %existing_conn.addr,
                                    peer_state_addr = %peer_state_addr,
                                    existing_direction = ?existing_conn.direction,
                                    "inbound_tiebreak_replace_wrong_direction"
                                );
                                crate::lifecycle::record_transport_event(
                                    crate::lifecycle::TransportLifecycleEvent::WrongDirectionEvicted {
                                        peer: peer_id.clone(),
                                        addr: existing_conn.addr,
                                        direction: crate::lifecycle::TransportDirection::Outbound,
                                    },
                                );
                            }
                            // Instance-scoped for the same reason as the
                            // `AcceptIncoming` arm above; the follow-up
                            // publish is compare-and-publish + bounded
                            // re-resolve for the identical reason — see the
                            // `AcceptIncoming` arm's comment above for the
                            // full race this closes.
                            let evicted =
                                pool.disconnect_connection_instance(&peer_id, &existing_conn);
                            let expected = if evicted {
                                None
                            } else {
                                Some(existing_conn.clone())
                            };
                            let mut accepted = pool.publish_inbound_or_reresolve(
                                &peer_id,
                                &connection_arc,
                                expected.as_ref(),
                                &registry_weak,
                            );
                            if accepted {
                                // A `false` return here means a concurrent
                                // evict/supersede raced this connection out
                                // of the peer session in the window before it
                                // was durably indexed — treat it exactly like
                                // the re-resolved tie-break reject case below.
                                let ephemeral_addr =
                                    (peer_addr != peer_state_addr).then_some(peer_addr);
                                accepted = pool.finish_indexing_accepted_connection(
                                    &peer_id,
                                    peer_state_addr,
                                    ephemeral_addr,
                                    &connection_arc,
                                );
                                if !accepted {
                                    clear_peer_capabilities_if_not_other_live(
                                        &registry,
                                        &peer_addr,
                                        connection_instance_id,
                                    );
                                }
                            } else {
                                clear_peer_capabilities_if_not_other_live(
                                    &registry,
                                    &peer_addr,
                                    connection_instance_id,
                                );
                            }
                            // Direct, local evidence of a duplicate-connection
                            // conflict for this peer — arm the storm-prevention
                            // cooldown (narrow: not on generic socket failures)
                            // regardless of whether the re-resolve ultimately
                            // accepted or rejected this candidate: a live
                            // wrong-direction rival was observed and evicted
                            // either way.
                            registry.note_tie_break_eviction(&peer_id);
                            accepted
                        }
                        crate::connection_pool::ConnectionConflictDecision::RejectIncoming => {
                            if duplicate_process {
                                let incumbent_boot_id = existing_conn
                                    .remote_boot_id
                                    .expect("boot conflict requires incumbent boot id");
                                let rejected_boot_id = connection_arc
                                    .remote_boot_id
                                    .expect("boot conflict requires candidate boot id");
                                warn!(
                                    target: "icanact_remote_lifecycle",
                                    peer_id = %peer_id,
                                    addr = %existing_conn.addr,
                                    incumbent_boot_id = ?incumbent_boot_id.as_bytes(),
                                    rejected_boot_id = ?rejected_boot_id.as_bytes(),
                                    "duplicate_peer_identity_rejected"
                                );
                                crate::lifecycle::record_transport_event(
                                    crate::lifecycle::TransportLifecycleEvent::DuplicateIdentityRejected {
                                        peer: peer_id.clone(),
                                        addr: existing_conn.addr,
                                        incumbent_boot_id,
                                        rejected_boot_id,
                                    },
                                );
                            } else {
                                info!(
                                    target: "icanact_remote_lifecycle",
                                    peer_id = %peer_id,
                                    addr = %existing_conn.addr,
                                    peer_state_addr = %peer_state_addr,
                                    existing_direction = ?existing_conn.direction,
                                    "inbound_tiebreak_reject_live_duplicate"
                                );
                                registry.note_tie_break_eviction(&peer_id);
                            }
                            clear_peer_capabilities_if_not_other_live(
                                &registry,
                                &peer_addr,
                                connection_instance_id,
                            );
                            false
                        }
                    }
                }
            }
        };
        // Admission complete (`finish_indexing_accepted_connection` succeeded or
        // candidate was rejected). Release both the handshake permit and the
        // unallowlisted active-connection reservation now.
        drop(handshake_permit.take());
        drop(unallowlisted_reservation);

        if keep_connection {
            crate::lifecycle::record_transport_event(
                crate::lifecycle::TransportLifecycleEvent::InboundReady {
                    peer: peer_id.clone(),
                    addr: peer_state_addr,
                },
            );
        }

        if !keep_connection {
            if let Some(handle) = connection_arc.stream_handle.as_ref() {
                handle.shutdown();
            }
            if let Some((claimed_addr, claim_generation, prior_projection)) = rollback_claim {
                rollback_rejected_inbound_claim(
                    &registry,
                    claimed_addr,
                    &peer_id,
                    claim_generation,
                    prior_projection,
                    connection_instance_id,
                )
                .await;
            }
            return ConnectionCloseOutcome::DroppedByTieBreaker;
        }

        // REMOTE-3 / REMOTE-4: publish capabilities and client-only role ONLY
        // after identity, claim arbitration, and tie-break acceptance, and
        // BEFORE `mark_peer_connected_if_live` so discovery slot accounting
        // observes the peer's client-only role.
        let client_only_session = if let Some(caps) = inbound_capabilities {
            registry.set_peer_capabilities(peer_state_addr, caps);
            if peer_addr != peer_state_addr {
                registry.set_peer_capabilities(peer_addr, caps);
            }
            if let Some(node_id) = node_id_opt {
                associate_inbound_capabilities_after_claim(
                    &registry,
                    peer_addr,
                    node_id,
                    Some(peer_state_addr),
                )
                .await;
            }
            registry.note_remote_role(&peer_id, caps.remote_client_only)
        } else {
            if let Some(node_id) = node_id_opt {
                associate_inbound_capabilities_after_claim(
                    &registry,
                    peer_addr,
                    node_id,
                    Some(peer_state_addr),
                )
                .await;
            }
            None
        };

        // Guaranteed POST-publication discovery mark. The earlier
        // `mark_peer_connected`/`mark_inbound_connection_observed` call
        // above (right after the first frame identifies `node_id`) runs
        // BEFORE `connection_arc` is even constructed, let alone published
        // into `connection_pool` -- necessarily, since publication itself
        // depends on the tie-break resolution just above, which needs
        // `connection_arc` to exist first. The discovery-clear guard
        // (`GossipRegistry::clear_discovery_state_if_no_live_connection`)
        // checks `connection_pool.has_connection` directly, so a stale
        // teardown clear landing in that pre-publish window would see no
        // published connection yet, clear discovery's `Connected` state,
        // and leave this connection permanently uncounted even though it
        // is about to become (or already is) the peer's live session.
        //
        // Reached only when `keep_connection` is true, i.e. `connection_arc`
        // has already been durably published (`finish_indexing_accepted_connection`
        // succeeded above) -- so this re-mark is exactly what closes that
        // window: after it, discovery `Connected` for this address is
        // guaranteed to correspond to a connection `connection_pool` can
        // actually see. Liveness-gated (`mark_peer_connected_if_live`), not
        // the plain unconditional mark: this connection's own I/O task can
        // already have failed and torn itself down (removing the pool
        // entry and clearing discovery) in the time between publish
        // returning and this `.await` acquiring the lock, and an
        // unconditional re-mark would resurrect `Connected` for a session
        // that is already dead, with nothing left to clear it again later.
        #[cfg(feature = "test-helpers")]
        crate::lifecycle::record_test_helper_event(|sequence| {
            crate::lifecycle::TransportTestHelperEvent::PreRemark {
                peer: peer_id.clone(),
                addr: peer_state_addr,
                instance_id: connection_arc
                    .stream_handle
                    .as_ref()
                    .map(|handle| handle.instance_id())
                    .expect("accepted inbound connection must have an instance id"),
                direction: crate::lifecycle::TransportDirection::Inbound,
                sequence,
            }
        });
        registry.mark_peer_connected_if_live(peer_state_addr).await;
        if deferred_inbound_observation {
            registry
                .mark_inbound_connection_observed_with_options(
                    peer_state_addr,
                    peer_addr,
                    is_client_only,
                )
                .await;
        }

        // R-11: this is a new TLS-authenticated session for `node_id`, which is
        // the only evidence we accept that the peer may have restarted. Allow
        // exactly one lower-sequence FullSync through the stale gate, otherwise
        // a peer that restarted at the same address has every FullSync dropped
        // forever and its stale actors survive until the 24h TTL.
        //
        // `node_id` here comes from the TLS client certificate, not from the
        // wire-claimed hello fields, so a peer cannot arm this for a victim.
        // Scoped to THIS connection's verified TCP source (ephemeral port
        // included), so an old connection still draining through the reconnect
        // cannot consume the exemption meant for the new session.
        //
        // Deliberately placed AFTER the tie-break above confirms
        // `keep_connection`, not alongside the rest of this candidate's
        // bookkeeping earlier in this function: a duplicate inbound candidate
        // that loses the tie-break never becomes the peer's live connection,
        // so arming any earlier would strand the exemption on its own
        // dropped ephemeral port while leaving the surviving connection's own
        // session unarmed -- silently failing the `from_current_session`
        // gate for every subsequent FullSync it delivers. Mirrors the
        // outbound arm-after-finalize ordering in
        // `finalize_new_outbound_connection`.
        //
        // `keep_connection` only proves this candidate won at the moment the
        // compare-and-publish above resolved; a concurrent accept/finalize
        // can still supersede it before this `.await` completes.
        // `connection_arc` is passed through so the registry can revalidate
        // it is still the peer's current connection immediately before
        // mutating shared state, and decline to arm otherwise.
        if let Some(node_id) = node_id_opt {
            registry
                .arm_sequence_reset_for_new_session(
                    peer_state_addr,
                    node_id,
                    peer_addr,
                    &peer_id,
                    &connection_arc,
                )
                .await;
        }

        // The ephemeral TCP source address alias (when it differs from
        // `peer_state_addr`) is written as part of the SAME guarded,
        // revalidated operation as the `peer_state_addr` alias itself —
        // either inside `finish_indexing_accepted_connection` (the
        // `AcceptIncoming`/`ReplaceExisting` arms above) or, for the
        // no-existing-connection fast path, immediately alongside
        // `add_connection_by_peer_id` in the `None` arm above. There must be
        // no unconditional alias write here, outside those guarded bodies:
        // a concurrent evict/supersede of `connection_arc` landing after
        // `keep_connection` was decided but before an unconditional write
        // here would resurrect a stale ephemeral alias for an
        // already-evicted, already-aborted connection — the review finding
        // this closes.

        debug!(
            node_id = %sender_node_id,
            peer_addr = %peer_addr,
            "Added incoming TLS connection to pool for bidirectional communication"
        );
        (
            connection_arc.correlation.clone(),
            connection_arc,
            client_only_session,
        )
    };

    let mut streaming_state = crate::protocol::StreamingState::new();

    // Process the initial message with correlation ID if present
    // We can safely unwrap here because the error case was handled by the match block above (returning early)
    if let Err(e) = crate::protocol::process_read_result_with_instance(
        msg_result.unwrap(),
        &mut streaming_state,
        &registry,
        peer_addr,
        // Inbound: the remote client's own TCP source is already unique per
        // connection, so it doubles as the R-11 session discriminator.
        peer_addr,
        Some(connection_instance_id),
        response_correlation.as_ref().map(|c| c.as_ref()),
        Some(&response_connection),
        Some(&peer_id),
    )
    .await
    {
        warn!(error = %e, "Failed to process initial TLS message - connection will be closed");
        // R-6: release the IO task from the handoff wait even on this error
        // path (no first-frame state to hand; it falls back to a fresh state
        // and exits via the connection close).
        streaming_state_handoff.ready.notify_one();
        if peer_addr != peer_state_addr
            && !registry
                .connection_pool
                .connections_by_addr
                .contains_sync(&peer_addr)
        {
            registry.clear_peer_capabilities(&peer_addr);
        }
        if let Some(session) = client_only_session {
            registry
                .release_client_only_session(&peer_id, session)
                .await;
        }
        return ConnectionCloseOutcome::Normal { node_id: None };
    }

    // R-6: hand the first-frame StreamingState to the IO task so a multi-chunk
    // StreamStart that began as the connection's first frame is continued by
    // the IO task (not rejected as "unknown stream_id" against a fresh state).
    {
        let mut cell = streaming_state_handoff
            .cell
            .lock()
            .expect("streaming state handoff cell poisoned");
        *cell = Some(streaming_state);
    }
    streaming_state_handoff.ready.notify_one();

    // Continue processing via the IO task; wait for it to exit.
    if let Some(handle) = response_connection.stream_handle.as_ref() {
        handle.wait_for_exit().await;
    }

    if response_connection
        .stream_handle
        .as_ref()
        .is_some_and(|handle| handle.exited_orderly())
    {
        debug!(peer_addr = %peer_addr, sender_node_id = %sender_node_id,
            "incoming TLS connection handler loop exited after an orderly close");
    } else {
        warn!(peer_addr = %peer_addr, sender_node_id = %sender_node_id,
            "📤 Incoming TLS connection handler loop exited - peer may need reconnection");
    }
    if peer_addr != peer_state_addr
        && !registry
            .connection_pool
            .connections_by_addr
            .contains_sync(&peer_addr)
    {
        registry.clear_peer_capabilities(&peer_addr);
    }
    if let Some(session) = client_only_session {
        registry
            .release_client_only_session(&peer_id, session)
            .await;
    }
    ConnectionCloseOutcome::Normal {
        node_id: Some(sender_node_id),
    }
}
