use std::{net::SocketAddr, sync::Arc};

use bytes::Bytes;
use tokio::io::AsyncReadExt;
use tracing::warn;

use super::decode_registry_message;
use crate::{
    GossipError, Result,
    aligned::AlignedBytes,
    registry::{GossipRegistry, RegistryMessage},
};

/// Result type for message reading that can handle gossip, actor, and streaming messages
#[derive(Debug)]
pub(crate) enum MessageReadResult {
    /// A connection-local route binding was accepted. It carries no application
    /// message and is deliberately invisible to actor dispatch.
    RouteBound,
    Gossip(RegistryMessage, Option<u32>),
    AskRaw {
        correlation_id: u32,
        payload: AlignedBytes,
    },
    Response {
        correlation_id: u32,
        payload: AlignedBytes,
    },
    /// A peer explicitly declined to answer an ask (see
    /// `framing::ask_nack_reason`). Delivered to the waiter's correlation
    /// slot as an immediate typed error instead of a payload.
    AskNack {
        correlation_id: u32,
        reason: crate::framing::AskNackReason,
    },
    Raw(bytes::Bytes),
    PubSub {
        payload: AlignedBytes,
    },
    Actor {
        msg_type: u8,
        correlation_id: u32,
        actor_id: u64,
        type_hash: u32,
        /// Optional stable caller-controlled identity carried in the
        /// uncompact ActorAsk header. Tells and legacy asks carry `None`.
        request_id: Option<u64>,
        schema_hash: Option<u64>,
        payload: AlignedBytes,
    },
    Streaming {
        msg_type: u8,
        correlation_id: u32,
        schema_hash: Option<u64>,
        stream_header: crate::StreamHeader,
        chunk_data: bytes::Bytes,
    },
    /// Cold-path V5 stream cancellation. It carries no application payload.
    StreamAbort {
        stream_id: u64,
        reason: u32,
    },
    /// Fast-path direct ask (bypasses actor message handler)
    DirectAsk {
        correlation_id: u32,
        /// Stable, caller-controlled, guaranteed-nonzero identity (see
        /// `framing::write_direct_ask_header`), independent of
        /// `correlation_id` (which is a connection-local slot recycled on
        /// every reconnect). Not yet consumed downstream -- there is no
        /// application dispatcher for DirectAsk today (every request is
        /// NACKed, see `protocol::process_read_result`) -- but it is on the
        /// wire, parsed, and fail-closed validated so it's available once
        /// one exists.
        request_id: u64,
        payload: AlignedBytes,
    },
    /// Fast-path direct response
    DirectResponse {
        correlation_id: u32,
        payload: AlignedBytes,
    },
}

/// Answer a raw (unaddressed) `Ask`: it carries opaque bytes with no
/// actor_id/type_hash, so there is no per-actor handler to route to the way
/// `ActorAsk` routes through `AskDisposition` (see registry.rs) -- a raw ask
/// has no production semantics at all. The command-processor echo below
/// (`connection_pool::process_mock_request_payload` -- ECHO:/REVERSE:/
/// COUNT:/HASH:, falling back to a byte-count/content acknowledgement) is
/// test/benchmark scaffolding for exercising the raw-ask wire path without a
/// registered actor; it must never answer a real caller with a fabricated
/// transformation of its own request -- that is worse than the timeout it
/// would otherwise cause, not better (the same class of wrongness as the
/// DirectAsk echo deleted elsewhere in this batch). Production answers
/// `AskNackReason::NoDispatcher` instead: `debug_assertions` is deliberately
/// not part of this gate, since that is what made debug and release diverge
/// in the first place (the standing P0 -- see `handle_raw_ask_no_dispatcher`).
pub(crate) async fn handle_raw_ask_request(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    payload: &[u8],
) {
    #[cfg(any(test, feature = "test-helpers"))]
    {
        let response = if std::env::var("ICANACT_REMOTE_TYPED_ECHO").is_ok() && payload.len() >= 8 {
            payload.to_vec()
        } else {
            crate::connection_pool::process_mock_request_payload(payload)
        };

        let conn = {
            let pool = &registry.connection_pool;
            pool.get_connection_by_addr(&peer_addr)
        };

        if let Some(conn) = conn {
            if let Some(ref stream_handle) = conn.stream_handle {
                let header = match crate::framing::try_write_ask_response_header(
                    crate::MessageType::Response,
                    correlation_id,
                    response.len(),
                ) {
                    Ok(header) => header,
                    Err(e) => {
                        warn!(peer = %peer_addr, error = %e, "Ask response too large to frame");
                        return;
                    }
                };

                if let Err(e) = stream_handle
                    .write_header_and_payload_control(
                        bytes::Bytes::copy_from_slice(&header),
                        bytes::Bytes::from(response),
                    )
                    .await
                {
                    warn!(peer = %peer_addr, error = %e, "Failed to send Ask response");
                } else {
                    // Intentionally quiet: this is the hot-path and can spam logs in benchmarks.
                }
            } else {
                warn!(peer = %peer_addr, "No stream handle for Ask response");
            }
        } else {
            warn!(peer = %peer_addr, "No connection found for Ask response");
        }
    }
    #[cfg(not(any(test, feature = "test-helpers")))]
    {
        let _ = payload;
        handle_raw_ask_no_dispatcher(registry, peer_addr, correlation_id).await;
    }
}

/// A raw (unaddressed) ask has no production dispatcher at all -- see
/// `handle_raw_ask_request`'s doc. Split out so it's unconditionally
/// compiled and can be exercised directly by a test: `cargo test` always
/// runs in the dev profile with `cfg(test)` active, so the
/// `#[cfg(not(any(test, feature = "test-helpers")))]` branch above can never
/// itself execute under `cargo test` (see
/// `raw_ask_with_no_dispatcher_nacks_instead_of_silence`, and
/// `tests/bad_client_stress.rs::raw_ask_nacks_in_a_true_release_build` for
/// direct evidence from an actual `--release` binary).
///
/// `#[allow(dead_code)]`: when the library is linked into an external test
/// binary that enables `feature = "test-helpers"` (as CI does via
/// `--all-features`), `cfg(test)` is false for that copy of the library (it
/// isn't the crate's own `--lib` test target), so both this function's only
/// production call site (excluded, since test-helpers turns the mock branch
/// on) and its unit test (excluded, `#[cfg(test)]`) are absent from that
/// specific build -- there is nothing left calling it there.
#[allow(dead_code)]
pub(crate) async fn handle_raw_ask_no_dispatcher(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
) {
    send_ask_nack(
        registry,
        peer_addr,
        correlation_id,
        crate::framing::AskNackReason::NoDispatcher,
    )
    .await;
}

/// Send a response back to the peer for a streaming ask request.
/// This is called after handle_actor_message returns with a response.
/// Uses send_response_auto_bytes to preserve zero-copy streaming for large responses.
pub(crate) async fn send_streaming_response(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    response: bytes::Bytes,
) {
    let pool = &registry.connection_pool;

    // IMPORTANT: Look up by peer_id first, then fall back to peer_addr
    // For responses, we prefer OUTBOUND connection, but will use INBOUND if that's all we have
    // (both connections use the same TCP wire - responses go back on the same connection)
    let mut conn_opt: Option<Arc<crate::connection_pool::LockFreeConnection>> = None;
    if let Some(peer_id) = pool.get_peer_id_by_addr(&peer_addr) {
        // Get connection by peer_id - this returns the best available connection
        let conn = pool.get_connection_by_peer_id(&peer_id);

        // For responses, we prefer OUTBOUND connection over INBOUND
        // because we typically have an outbound connection for ongoing communication
        if let Some(ref c) = conn {
            if c.direction == crate::connection_pool::ConnectionDirection::Outbound {
                conn_opt = Some(c.clone());
            } else {
                // We only have an inbound connection
                // That's OK! The inbound connection is the same TCP wire, just from the peer's perspective
                // Responses will go back on the same TCP connection
                conn_opt = Some(c.clone());
            }
        }
    } else {
        conn_opt = pool.get_connection_by_addr(&peer_addr);
    };

    if let Some(conn) = conn_opt {
        if let Some(ref stream_handle) = conn.stream_handle {
            // Streaming responses always use the streaming protocol.
            if let Err(e) = stream_handle
                .stream_response_bytes(response, correlation_id)
                .await
            {
                warn!(peer = %peer_addr, error = %e, correlation_id = correlation_id, "Failed to send streaming response");
            } else {
                // Intentionally quiet: this is the hot-path and can spam logs in benchmarks.
            }
        } else {
            // No stream writer available on this connection; fall back to inline response.
            send_inline_response(registry, peer_addr, correlation_id, response).await;
        }
    } else {
        warn!(peer = %peer_addr, correlation_id = correlation_id, "No connection found for streaming response");
    }
}

/// Send a response back to the peer for a non-streaming ask request.
/// Always uses the inline write queue (never streaming).
pub(crate) async fn send_inline_response(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    response: bytes::Bytes,
) {
    let pool = &registry.connection_pool;
    if let Some(conn) = pool.get_existing_connection(peer_addr) {
        if let Err(e) = conn.send_response_bytes(correlation_id, response).await {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id = correlation_id,
                "Failed to send inline response"
            );
        }
    } else {
        warn!(
            peer = %peer_addr,
            correlation_id = correlation_id,
            "No connection found for inline response"
        );
    }
}

/// Send an ask NACK back to the peer: the ask could not be answered with
/// data (see `crate::framing::AskNackReason`). Same connection lookup as
/// `send_inline_response`, so a NACK is delivered on whatever connection a
/// real response would have used.
pub(crate) async fn send_ask_nack(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    reason: crate::framing::AskNackReason,
) {
    let pool = &registry.connection_pool;
    if let Some(conn) = pool.get_existing_connection(peer_addr) {
        if let Err(e) = conn.send_ask_nack(correlation_id, reason).await {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id = correlation_id,
                "Failed to send ask NACK"
            );
        }
    } else {
        warn!(
            peer = %peer_addr,
            correlation_id = correlation_id,
            "No connection found for ask NACK"
        );
    }
}

/// Send a response back to the peer for a non-streaming ask request using aligned bytes.
pub(crate) async fn send_inline_response_aligned(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    response: crate::AlignedBytes,
) {
    send_inline_response(registry, peer_addr, correlation_id, response.into_bytes()).await;
}

/// Send a pooled response back to the peer for an ask request.
/// This keeps rkyv payloads zero-copy by writing the pooled buffer directly.
pub(crate) async fn send_pooled_response(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    payload: crate::typed::PooledPayload,
    prefix: Option<[u8; 16]>,
    payload_len: usize,
) {
    let pool = &registry.connection_pool;
    if let Some(conn) = pool.get_existing_connection(peer_addr) {
        if let Err(e) = conn
            .send_response_pooled(correlation_id, payload, prefix, payload_len)
            .await
        {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id = correlation_id,
                "Failed to send pooled response"
            );
        }
    } else {
        warn!(
            peer = %peer_addr,
            correlation_id = correlation_id,
            "No connection found for pooled response"
        );
    }
}

#[allow(dead_code)]
pub(crate) async fn handle_response_message(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    payload: crate::AlignedBytes,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
) {
    let authenticated_peer_id = response_correlation.and_then(|tracker| {
        registry
            .connection_pool
            .peer_id_for_correlation_tracker(tracker)
    });
    handle_response_message_with_peer(
        registry,
        peer_addr,
        correlation_id,
        payload,
        response_correlation,
        authenticated_peer_id.as_ref(),
    )
    .await;
}

pub(crate) async fn handle_response_message_with_peer(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    payload: crate::AlignedBytes,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
    authenticated_peer_id: Option<&crate::PeerId>,
) {
    let mut payload = Some(payload);
    let authenticated_peer_arc = authenticated_peer_id.map(|peer| Arc::new(peer.clone()));

    if let Some(correlation) = response_correlation {
        if correlation.complete_attributed(
            correlation_id,
            &mut payload,
            authenticated_peer_arc.as_ref(),
        ) {
            return;
        }
    }

    let pool = &registry.connection_pool;

    // First, try to deliver via connection's embedded correlation tracker —
    // never crossing to a different authenticated peer occupying `peer_addr`,
    // and never letting an unauthenticated frame (`authenticated_peer_id == None`)
    // complete an authenticated peer's tracker (REMOTE-3).
    let addr_conn = pool.get_connection_by_addr(&peer_addr);
    if let Some(ref conn) = addr_conn {
        let identity_ok = match authenticated_peer_id {
            Some(authed) => pool.connection_identity_matches_peer(conn, authed),
            None => conn.authenticated_peer_id.is_none(),
        };
        if identity_ok
            && let Some(ref correlation) = conn.correlation
            && correlation.complete_attributed(
                correlation_id,
                &mut payload,
                authenticated_peer_arc.as_ref(),
            )
        {
            return;
        }
    }

    // FALLBACK: Use shared correlation tracker strictly by authenticated
    // peer_id — never widen `None` via unauthenticated `addr_to_peer_id` or
    // `addr_conn.authenticated_peer_id` (REMOTE-3).
    if let Some(peer_id) = authenticated_peer_id {
        if let Some(correlation) = pool.get_shared_correlation_tracker(peer_id) {
            if correlation.complete_attributed(
                correlation_id,
                &mut payload,
                authenticated_peer_arc.as_ref(),
            ) {
                return;
            }
        }
    }

    // No tier claimed this correlation_id -- the ask it was meant for has
    // already timed out and been evicted, or this is spurious traffic.
    registry.note_unmatched_response();
}

/// Deliver an ask NACK to whichever correlation tracker is waiting on
/// `correlation_id`. Mirrors `handle_response_message`'s three-tier lookup
/// (connection-scoped tracker, then the connection's embedded tracker, then
/// the shared-by-peer-id fallback) exactly, but completes the slot with
/// `complete_nack` so the waiter resolves to `Err(GossipError::AskNacked)`
/// immediately instead of the response payload path.
#[allow(dead_code)]
pub(crate) async fn handle_response_nack_message(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    reason: crate::framing::AskNackReason,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
) {
    let authenticated_peer_id = response_correlation.and_then(|tracker| {
        registry
            .connection_pool
            .peer_id_for_correlation_tracker(tracker)
    });
    handle_response_nack_message_with_peer(
        registry,
        peer_addr,
        correlation_id,
        reason,
        response_correlation,
        authenticated_peer_id.as_ref(),
    )
    .await;
}

pub(crate) async fn handle_response_nack_message_with_peer(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    reason: crate::framing::AskNackReason,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
    authenticated_peer_id: Option<&crate::PeerId>,
) {
    if let Some(correlation) = response_correlation {
        if correlation.complete_nack(correlation_id, reason) {
            return;
        }
    }

    let pool = &registry.connection_pool;

    let addr_conn = pool.get_connection_by_addr(&peer_addr);
    if let Some(ref conn) = addr_conn {
        let identity_ok = match authenticated_peer_id {
            Some(authed) => pool.connection_identity_matches_peer(conn, authed),
            None => conn.authenticated_peer_id.is_none(),
        };
        if identity_ok
            && let Some(ref correlation) = conn.correlation
            && correlation.complete_nack(correlation_id, reason)
        {
            return;
        }
    }

    // Never widen `None` via unauthenticated `addr_to_peer_id` or
    // `addr_conn.authenticated_peer_id` (REMOTE-3).
    if let Some(peer_id) = authenticated_peer_id {
        if let Some(correlation) = pool.get_shared_correlation_tracker(peer_id) {
            if correlation.complete_nack(correlation_id, reason) {
                return;
            }
        }
    }

    // No tier claimed this correlation_id -- the ask it was meant for has
    // already timed out and been evicted, or this is spurious traffic.
    registry.note_unmatched_response();
}

/// Parse a complete V5 frame. The control word owns kind and body length, so
/// every inline payload offset is fixed by its kind rather than a type byte.
pub(crate) fn parse_message_from_pooled_buffer(
    buffer: crate::PooledAlignedBuffer,
    msg_len: usize,
) -> Result<MessageReadResult> {
    parse_message_from_pooled_buffer_with_routes(buffer, msg_len, None)
}

/// Parse a V5 frame with the route bindings owned by its transport connection.
/// Passing no table is only valid for the pre-connection TLS identification
/// read, where route frames are forbidden.
pub(crate) fn parse_message_from_pooled_buffer_with_routes(
    buffer: crate::PooledAlignedBuffer,
    msg_len: usize,
    routes: Option<&crate::route_interning::RouteTable>,
) -> Result<MessageReadResult> {
    let control = crate::framing::decode_control(
        buffer.as_ref()[..crate::framing::LENGTH_PREFIX_LEN]
            .try_into()
            .expect("frame contains control word"),
    )
    .ok_or_else(|| invalid_v5_frame("unknown wire kind"))?;
    if control.body_len != msg_len {
        return Err(invalid_v5_frame("control/body length mismatch"));
    }
    let body = &buffer.as_ref()[crate::framing::LENGTH_PREFIX_LEN..];
    let body_len = msg_len;
    let raw = |buffer| {
        MessageReadResult::Raw(Bytes::from_owner(buffer).slice(crate::framing::LENGTH_PREFIX_LEN..))
    };
    let aligned = |buffer, offset, len| AlignedBytes::from_pooled_buffer_range(buffer, offset, len);

    match control.kind {
        crate::framing::WireKind::ActorTell => {
            if body.len() < crate::framing::ACTOR_TELL_HEADER_LEN {
                return Err(invalid_v5_frame("truncated actor tell"));
            }
            let actor_id = u64::from_be_bytes(body[..8].try_into().unwrap());
            let type_hash = u32::from_be_bytes(body[8..12].try_into().unwrap());
            Ok(MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorTell as u8,
                correlation_id: 0,
                actor_id,
                type_hash,
                request_id: None,
                schema_hash: None,
                payload: aligned(
                    buffer,
                    crate::framing::ACTOR_TELL_FRAME_HEADER_LEN,
                    body_len - crate::framing::ACTOR_TELL_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::ActorAsk => {
            if body.len() < crate::framing::ACTOR_ASK_HEADER_LEN {
                return Err(invalid_v5_frame("truncated actor ask"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            if correlation_id == 0 {
                return Err(invalid_v5_frame("actor ask has zero correlation id"));
            }
            let actor_id = u64::from_be_bytes(body[4..12].try_into().unwrap());
            let type_hash = u32::from_be_bytes(body[12..16].try_into().unwrap());
            if body[24..28].iter().any(|byte| *byte != 0) {
                return Err(invalid_v5_frame("noncanonical actor ask padding"));
            }
            let request_id = u64::from_be_bytes(body[16..24].try_into().unwrap());
            Ok(MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorAsk as u8,
                correlation_id,
                actor_id,
                type_hash,
                request_id: (request_id != 0).then_some(request_id),
                schema_hash: None,
                payload: aligned(
                    buffer,
                    crate::framing::ACTOR_ASK_FRAME_HEADER_LEN,
                    body_len - crate::framing::ACTOR_ASK_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::RouteBind => {
            if body.len() != crate::framing::ROUTE_BIND_HEADER_LEN {
                return Err(invalid_v5_frame("invalid route bind length"));
            }
            let route_slot = u32::from_be_bytes(body[..4].try_into().unwrap());
            let actor_id = u64::from_be_bytes(body[4..12].try_into().unwrap());
            let type_hash = u32::from_be_bytes(body[12..16].try_into().unwrap());
            if body[16..20].iter().any(|byte| *byte != 0) {
                return Err(invalid_v5_frame("noncanonical route bind padding"));
            }
            let routes =
                routes.ok_or_else(|| invalid_v5_frame("route bind before connection setup"))?;
            if !routes.bind(
                route_slot,
                crate::route_interning::RouteKey {
                    actor_id,
                    type_hash,
                },
            ) {
                return Err(invalid_v5_frame("conflicting route bind"));
            }
            Ok(MessageReadResult::RouteBound)
        }
        crate::framing::WireKind::RoutedActorAsk => {
            if body.len() < crate::framing::ROUTED_ACTOR_ASK_HEADER_LEN {
                return Err(invalid_v5_frame("truncated routed actor ask"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            if correlation_id == 0 {
                return Err(invalid_v5_frame("routed actor ask has zero correlation id"));
            }
            let route_slot = u32::from_be_bytes(body[4..8].try_into().unwrap());
            if body[8..12].iter().any(|byte| *byte != 0) {
                return Err(invalid_v5_frame("noncanonical routed ask padding"));
            }
            let routes =
                routes.ok_or_else(|| invalid_v5_frame("routed ask before connection setup"))?;
            let route = routes
                .resolve(route_slot)
                .ok_or_else(|| invalid_v5_frame("unknown route slot"))?;
            Ok(MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorAsk as u8,
                correlation_id,
                actor_id: route.actor_id,
                type_hash: route.type_hash,
                request_id: None,
                schema_hash: None,
                payload: aligned(
                    buffer,
                    crate::framing::ROUTED_ACTOR_ASK_FRAME_HEADER_LEN,
                    body_len - crate::framing::ROUTED_ACTOR_ASK_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::Ask => {
            if body.len() < crate::framing::ASK_RESPONSE_HEADER_LEN {
                return Err(invalid_v5_frame("truncated ask"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            let offset = crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN;
            match decode_registry_message(&buffer.as_ref()[offset..]) {
                Ok(message) => Ok(MessageReadResult::Gossip(message, Some(correlation_id))),
                Err(_) => Ok(MessageReadResult::AskRaw {
                    correlation_id,
                    payload: aligned(
                        buffer,
                        offset,
                        body_len - crate::framing::ASK_RESPONSE_HEADER_LEN,
                    )?,
                }),
            }
        }
        crate::framing::WireKind::Response => {
            if body.len() < crate::framing::ASK_RESPONSE_HEADER_LEN {
                return Err(invalid_v5_frame("truncated response"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            if let Some(reason) = crate::framing::ask_nack_reason(body) {
                return Ok(MessageReadResult::AskNack {
                    correlation_id,
                    reason,
                });
            }
            Ok(MessageReadResult::Response {
                correlation_id,
                payload: aligned(
                    buffer,
                    crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN,
                    body_len - crate::framing::ASK_RESPONSE_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::DirectAsk => {
            if body.len() < crate::framing::DIRECT_ASK_HEADER_LEN {
                return Err(invalid_v5_frame("truncated direct ask"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            // Fail-closed: a DirectAsk without a stable, nonzero request_id
            // is rejected rather than silently accepted -- see
            // `framing::write_direct_ask_header`.
            let request_id = crate::framing::direct_ask_request_id(body)
                .ok_or_else(|| invalid_v5_frame("direct ask missing a nonzero request_id"))?;
            let payload = aligned(
                buffer,
                crate::framing::DIRECT_ASK_FRAME_HEADER_LEN,
                body_len - crate::framing::DIRECT_ASK_HEADER_LEN,
            )?;
            Ok(MessageReadResult::DirectAsk {
                correlation_id,
                request_id,
                payload,
            })
        }
        crate::framing::WireKind::DirectResponse => {
            if body.len() < crate::framing::DIRECT_ASK_HEADER_LEN {
                return Err(invalid_v5_frame("truncated direct response"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            let payload = aligned(
                buffer,
                crate::framing::DIRECT_ASK_FRAME_HEADER_LEN,
                body_len - crate::framing::DIRECT_ASK_HEADER_LEN,
            )?;
            Ok(MessageReadResult::DirectResponse {
                correlation_id,
                payload,
            })
        }
        crate::framing::WireKind::PubSub => {
            if body.len() < crate::framing::PUBSUB_HEADER_LEN {
                return Err(invalid_v5_frame("truncated pubsub"));
            }
            Ok(MessageReadResult::PubSub {
                payload: aligned(
                    buffer,
                    crate::framing::PUBSUB_FRAME_HEADER_LEN,
                    body_len - crate::framing::PUBSUB_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::Gossip => {
            if body.len() < crate::framing::GOSSIP_HEADER_LEN {
                return Err(invalid_v5_frame("truncated gossip"));
            }
            // Strict: kind 0 is registry gossip only. Raw tells have their own
            // kind (`RawTell`), so there is no raw fallback to guess at here.
            match decode_registry_message(
                &buffer.as_ref()[crate::framing::GOSSIP_FRAME_HEADER_LEN..],
            ) {
                Ok(message) => Ok(MessageReadResult::Gossip(message, None)),
                Err(_) => Err(invalid_v5_frame("undecodable gossip")),
            }
        }
        // No structured header and no decode attempt: the body is the
        // caller's bytes at any length, including zero.
        crate::framing::WireKind::RawTell => Ok(raw(buffer)),
        crate::framing::WireKind::StreamStart => {
            if body.len() < crate::framing::STREAM_REQUEST_START_HEADER_LEN {
                return Err(invalid_v5_frame("truncated stream start"));
            }
            let stream_id = u32::from_be_bytes(body[..4].try_into().unwrap()) as u64;
            let correlation_id = u32::from_be_bytes(body[4..8].try_into().unwrap());
            let total_size = u32::from_be_bytes(body[8..12].try_into().unwrap()) as u64;
            let actor_id = u64::from_be_bytes(body[12..20].try_into().unwrap());
            let type_hash = u32::from_be_bytes(body[20..24].try_into().unwrap());
            let chunk_start = crate::framing::STREAM_REQUEST_START_FRAME_HEADER_LEN;
            let chunk_data = Bytes::from_owner(buffer).slice(chunk_start..);
            Ok(MessageReadResult::Streaming {
                msg_type: crate::MessageType::StreamStart as u8,
                correlation_id,
                schema_hash: None,
                stream_header: crate::StreamHeader {
                    stream_id,
                    total_size,
                    chunk_size: chunk_data.len() as u32,
                    chunk_index: 0,
                    type_hash,
                    actor_id,
                },
                chunk_data,
            })
        }
        crate::framing::WireKind::StreamResponseStart => {
            if body.len() < crate::framing::STREAM_RESPONSE_START_HEADER_LEN {
                return Err(invalid_v5_frame("truncated stream response start"));
            }
            let stream_id = u32::from_be_bytes(body[..4].try_into().unwrap()) as u64;
            let correlation_id = u32::from_be_bytes(body[4..8].try_into().unwrap());
            let total_size = u32::from_be_bytes(body[8..12].try_into().unwrap()) as u64;
            let chunk_start = crate::framing::STREAM_RESPONSE_START_FRAME_HEADER_LEN;
            let chunk_data = Bytes::from_owner(buffer).slice(chunk_start..);
            Ok(MessageReadResult::Streaming {
                msg_type: crate::MessageType::StreamResponseStart as u8,
                correlation_id,
                schema_hash: None,
                stream_header: crate::StreamHeader {
                    stream_id,
                    total_size,
                    chunk_size: chunk_data.len() as u32,
                    chunk_index: 0,
                    type_hash: 0,
                    actor_id: 0,
                },
                chunk_data,
            })
        }
        crate::framing::WireKind::StreamData | crate::framing::WireKind::StreamResponseData => {
            if body.len() < crate::framing::STREAM_DATA_HEADER_LEN {
                return Err(invalid_v5_frame("truncated stream data"));
            }
            let stream_id = u32::from_be_bytes(body[..4].try_into().unwrap()) as u64;
            let chunk_index = u32::from_be_bytes(body[4..8].try_into().unwrap());
            let chunk_start = crate::framing::STREAM_DATA_FRAME_HEADER_LEN;
            let chunk_data = Bytes::from_owner(buffer).slice(chunk_start..);
            Ok(MessageReadResult::Streaming {
                msg_type: if control.kind == crate::framing::WireKind::StreamData {
                    crate::MessageType::StreamData as u8
                } else {
                    crate::MessageType::StreamResponseData as u8
                },
                correlation_id: 0,
                schema_hash: None,
                stream_header: crate::StreamHeader {
                    stream_id,
                    total_size: 0,
                    chunk_size: chunk_data.len() as u32,
                    chunk_index,
                    type_hash: 0,
                    actor_id: 0,
                },
                chunk_data,
            })
        }
        crate::framing::WireKind::StreamAbort => {
            if body.len() != crate::framing::STREAM_DATA_HEADER_LEN {
                return Err(invalid_v5_frame("invalid stream abort length"));
            }
            Ok(MessageReadResult::StreamAbort {
                stream_id: u32::from_be_bytes(body[..4].try_into().unwrap()) as u64,
                reason: u32::from_be_bytes(body[4..8].try_into().unwrap()),
            })
        }
    }
}

fn invalid_v5_frame(message: &str) -> GossipError {
    GossipError::Network(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))
}

/// Read one complete V5 frame for the synchronous TLS connection path.
pub(crate) async fn read_message_from_tls_reader<R>(
    reader: &mut R,
    max_message_size: usize,
    aligned_pool: Option<&Arc<crate::AlignedBytesPool>>,
) -> Result<MessageReadResult>
where
    R: AsyncReadExt + Unpin,
{
    let mut control = [0u8; crate::framing::LENGTH_PREFIX_LEN];
    // Read the prefix by hand so EOF with zero bytes consumed (the peer's
    // orderly close before its first frame) stays distinguishable from a
    // truncated prefix.
    let mut filled = 0;
    while filled < control.len() {
        match reader.read(&mut control[filled..]).await? {
            0 => return Err(crate::connection_pool::eof_in_length_prefix(filled)),
            n => filled += n,
        }
    }
    let decoded = crate::framing::decode_control(control)
        .ok_or_else(|| invalid_v5_frame("unknown wire kind"))?;
    let empty_allowed = decoded.kind == crate::framing::WireKind::RawTell;
    if (!empty_allowed && decoded.body_len == 0) || decoded.body_len > max_message_size {
        return Err(GossipError::MessageTooLarge {
            size: decoded.body_len,
            max: max_message_size,
        });
    }
    let pool = aligned_pool
        .cloned()
        .unwrap_or_else(|| Arc::new(crate::AlignedBytesPool::default()));
    // C-06c (REM-READ-P1-03): pre-identification inbound first-frame read
    // starts at <= 64 KiB and grows incrementally only as body bytes arrive,
    // preventing a 4-byte length prefix from triggering a 10 MiB allocation on
    // half-open connections before the Sybil connection cap runs.
    const INITIAL_FIRST_FRAME_ALLOC_CAP: usize = 64 * 1024;
    let total_len = crate::framing::LENGTH_PREFIX_LEN + decoded.body_len;
    let initial_len = total_len.min(INITIAL_FIRST_FRAME_ALLOC_CAP);
    let mut buffer = crate::PooledAlignedBuffer::with_len(initial_len, pool);
    buffer.as_mut_slice()[..crate::framing::LENGTH_PREFIX_LEN].copy_from_slice(&control);
    if total_len <= INITIAL_FIRST_FRAME_ALLOC_CAP {
        reader
            .read_exact(&mut buffer.as_mut_slice()[crate::framing::LENGTH_PREFIX_LEN..])
            .await?;
    } else {
        let mut read = crate::framing::LENGTH_PREFIX_LEN;
        while read < total_len {
            if read >= buffer.as_ref().len() {
                let doubled = buffer
                    .as_ref()
                    .len()
                    .saturating_mul(2)
                    .max(INITIAL_FIRST_FRAME_ALLOC_CAP);
                let next_len = doubled
                    .min(total_len)
                    .max(read.saturating_add(1).min(total_len));
                buffer.grow_to(next_len);
            }
            let n = reader.read(&mut buffer.as_mut_slice()[read..]).await?;
            if n == 0 {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "early eof while reading initial TLS frame body",
                )));
            }
            read += n;
        }
    }
    parse_message_from_pooled_buffer(buffer, decoded.body_len)
}
