use super::super::{
    MessageReadResult, handle_raw_ask_no_dispatcher, parse_message_from_pooled_buffer_with_routes,
    read_message_from_tls_reader,
};
use crate::{MessageType, framing, registry::RegistryMessage};
use std::net::SocketAddr;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn read_frame(frame: Vec<u8>) -> MessageReadResult {
    let (mut writer, mut reader) = tokio::io::duplex(1024);
    tokio::spawn(async move {
        writer.write_all(&frame).await.unwrap();
    });
    read_message_from_tls_reader(&mut reader, 1024 * 1024, None)
        .await
        .unwrap()
}

#[tokio::test]
async fn first_frame_exposes_only_initialized_storage_across_partial_reads() {
    let frame = framing::write_stream_abort_header(7, 9);
    let mut reader = crate::aligned::InitializedReadProbe::new(frame.to_vec());
    assert!(matches!(
        read_message_from_tls_reader(&mut reader, 1024, None)
            .await
            .unwrap(),
        MessageReadResult::StreamAbort {
            stream_id: 7,
            reason: 9
        }
    ));
    let mut truncated =
        crate::aligned::InitializedReadProbe::new(frame[..frame.len() - 1].to_vec());
    assert!(
        read_message_from_tls_reader(&mut truncated, 1024, None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn first_frame_reader_accepts_zero_byte_raw_tell() {
    let control = framing::try_encode_control(framing::WireKind::RawTell, 0)
        .expect("zero-byte RawTell control word must encode");
    let parsed = read_frame(control.to_vec()).await;
    match parsed {
        MessageReadResult::Raw(bytes) => assert!(bytes.is_empty()),
        other => panic!("expected empty RawTell, got {other:?}"),
    }
}

#[tokio::test]
async fn handle_response_message_with_peer_never_falls_back_to_foreign_peer() {
    let registry = std::sync::Arc::new(crate::registry::GossipRegistry::<()>::new(
        "127.0.0.1:41020".parse().unwrap(),
        crate::GossipConfig {
            key_pair: Some(crate::KeyPair::new_for_testing("r4-resp-local")),
            ..Default::default()
        },
    ));
    let peer_a = crate::KeyPair::new_for_testing("r4-resp-peer-a").peer_id();
    let peer_b = crate::KeyPair::new_for_testing("r4-resp-peer-b").peer_id();
    let shared_addr: SocketAddr = "127.0.0.1:41021".parse().unwrap();

    let tracker_b = registry
        .connection_pool
        .get_or_create_correlation_tracker(&peer_b);
    let slot_b = tracker_b.allocate().expect("allocate ask slot for peer B");
    let corr_id = slot_b.id();
    let mut foreign_conn = crate::connection_pool::LockFreeConnection::new(
        shared_addr,
        crate::connection_pool::ConnectionDirection::Outbound,
    );
    foreign_conn.authenticated_peer_id = Some(peer_b.clone());
    foreign_conn.embedded_peer_id = Some(peer_b.clone());
    foreign_conn.correlation = Some(tracker_b.clone());
    let _ = registry
        .connection_pool
        .connections_by_addr
        .upsert_sync(shared_addr, std::sync::Arc::new(foreign_conn));
    registry
        .connection_pool
        .add_addr_to_peer_id(shared_addr, peer_b.clone());

    // Response authenticated as peer_a must NOT deliver to peer_b occupying shared_addr.
    let tracker_a = registry
        .connection_pool
        .get_or_create_correlation_tracker(&peer_a);
    let aligned_pool = std::sync::Arc::new(crate::AlignedBytesPool::default());
    super::handle_response_message_with_peer(
        &registry,
        shared_addr,
        corr_id,
        crate::AlignedBytes::from_pooled_slice(b"forged", aligned_pool.clone()),
        Some(&tracker_a),
        Some(&peer_a),
    )
    .await;

    // Same for NACKs.
    super::handle_response_nack_message_with_peer(
        &registry,
        shared_addr,
        corr_id,
        framing::AskNackReason::NoDispatcher,
        Some(&tracker_a),
        Some(&peer_a),
    )
    .await;

    // Peer B's correlation slot must still be unclaimed and completable by Peer B.
    let mut legit = Some(crate::AlignedBytes::from_pooled_slice(
        b"legit",
        aligned_pool,
    ));
    assert!(
        tracker_b.complete(corr_id, &mut legit),
        "peer_a response/NACK must never complete or NACK peer_b's in-flight ask via addr fallback"
    );
    drop(slot_b);
    registry.shutdown().await;
}

#[tokio::test]
async fn handle_response_message_with_peer_attributes_and_blocks_unauthenticated_widening() {
    let registry = std::sync::Arc::new(crate::registry::GossipRegistry::<()>::new(
        "127.0.0.1:41022".parse().unwrap(),
        crate::GossipConfig {
            key_pair: Some(crate::KeyPair::new_for_testing("r4-resp-local-2")),
            ..Default::default()
        },
    ));
    let peer_b = crate::KeyPair::new_for_testing("r4-resp-peer-b-2").peer_id();
    let shared_addr: SocketAddr = "127.0.0.1:41023".parse().unwrap();

    let tracker_b = registry
        .connection_pool
        .get_or_create_correlation_tracker(&peer_b);
    let slot_b = tracker_b.allocate().expect("allocate ask slot for peer B");
    let corr_id = slot_b.id();
    let mut authed_conn = crate::connection_pool::LockFreeConnection::new(
        shared_addr,
        crate::connection_pool::ConnectionDirection::Outbound,
    );
    authed_conn.authenticated_peer_id = Some(peer_b.clone());
    authed_conn.embedded_peer_id = Some(peer_b.clone());
    authed_conn.correlation = Some(tracker_b.clone());
    let _ = registry
        .connection_pool
        .connections_by_addr
        .upsert_sync(shared_addr, std::sync::Arc::new(authed_conn));
    registry
        .connection_pool
        .add_addr_to_peer_id(shared_addr, peer_b.clone());

    let aligned_pool = std::sync::Arc::new(crate::AlignedBytesPool::default());

    // Unauthenticated (`None`) response/NACK must NOT widen via addr_to_peer_id
    // or conn.authenticated_peer_id to complete peer_b's slot (REMOTE-3).
    super::handle_response_message_with_peer(
        &registry,
        shared_addr,
        corr_id,
        crate::AlignedBytes::from_pooled_slice(b"unauth", aligned_pool.clone()),
        None,
        None,
    )
    .await;
    super::handle_response_nack_message_with_peer(
        &registry,
        shared_addr,
        corr_id,
        framing::AskNackReason::NoDispatcher,
        None,
        None,
    )
    .await;

    // Authenticated completion via Tier 3 (shared tracker) must preserve
    // certificate attribution so `into_attributed_result` succeeds.
    super::handle_response_message_with_peer(
        &registry,
        "127.0.0.1:41024".parse().unwrap(),
        corr_id,
        crate::AlignedBytes::from_pooled_slice(b"verified-reply", aligned_pool),
        None,
        Some(&peer_b),
    )
    .await;

    let outcome = tokio::time::timeout(
        std::time::Duration::from_secs(1),
        tracker_b.wait_for_response_no_timeout_outcome(corr_id),
    )
    .await
    .expect("timed out waiting for peer_b slot")
    .expect("peer_b slot must complete via attributed path");
    let _ = slot_b.disarm();
    let (answered_by, payload) = outcome
        .into_attributed_result()
        .expect("attributed completion must preserve PeerId");
    assert_eq!(answered_by, peer_b);
    assert_eq!(payload.as_ref(), b"verified-reply");
    registry.shutdown().await;
}

#[tokio::test]
async fn read_message_from_tls_reader_grows_incrementally_above_64k() {
    // 160 KiB RawTell frame (> 64 KiB incremental cap) must decode intact.
    let body = vec![0xABu8; 160 * 1024];
    let control = framing::encode_control(framing::WireKind::RawTell, body.len());
    let (mut writer, mut reader) = tokio::io::duplex(16 * 1024);
    let write_body = body.clone();
    let writer_task = tokio::spawn(async move {
        writer.write_all(&control).await.unwrap();
        writer.write_all(&write_body).await.unwrap();
    });
    let msg = read_message_from_tls_reader(&mut reader, 1024 * 1024, None)
        .await
        .expect("large first frame should grow incrementally and succeed");
    writer_task.await.unwrap();
    match msg {
        MessageReadResult::Raw(bytes) => assert_eq!(bytes.as_ref(), body.as_slice()),
        other => panic!("expected Raw frame, got {other:?}"),
    }

    // A 4-byte prefix claiming 10 MiB followed by immediate EOF must fail
    // cleanly without allocating 10 MiB.
    let huge_control = framing::encode_control(framing::WireKind::RawTell, 10 * 1024 * 1024);
    let (mut writer, mut reader) = tokio::io::duplex(64);
    let pool = std::sync::Arc::new(crate::AlignedBytesPool::default());
    writer.write_all(&huge_control).await.unwrap();
    drop(writer);
    let err = read_message_from_tls_reader(&mut reader, 10 * 1024 * 1024, Some(&pool))
        .await
        .expect_err("truncated huge first frame must fail with EOF");
    assert!(matches!(err, crate::GossipError::Network(_)));
    let returned = pool.get_buffer(1);
    assert!(
        returned.capacity() <= 64 * 1024,
        "stalled huge prefix must not allocate > 64 KiB before body bytes arrive, got {}",
        returned.capacity()
    );
}

fn parse_with_routes(
    frame: &[u8],
    routes: &crate::route_interning::RouteTable,
) -> crate::Result<MessageReadResult> {
    let mut buffer = crate::PooledAlignedBuffer::with_len(
        frame.len(),
        std::sync::Arc::new(crate::AlignedBytesPool::default()),
    );
    buffer.as_mut_slice().copy_from_slice(frame);
    parse_message_from_pooled_buffer_with_routes(
        buffer,
        frame.len() - crate::framing::LENGTH_PREFIX_LEN,
        Some(routes),
    )
}

/// R6: the initial inbound read is wrapped in a connection-timeout. A peer
/// that completes the handshake but never sends a first frame must cause the
/// bounded read to elapse (so the handshake task can drop the connection)
/// rather than hang forever. This mirrors the timeout guard applied to the
/// first `read_message_from_tls_reader` call in handle_incoming_connection_tls.
#[tokio::test(start_paused = true)]
async fn first_read_times_out_when_peer_never_sends() {
    // `_writer` is kept alive so the stream stays open but idle (no data,
    // no EOF) — exactly the half-open case the timeout must defend against.
    let (_writer, mut reader) = tokio::io::duplex(1024);

    let timeout = std::time::Duration::from_secs(5);
    let result = tokio::time::timeout(
        timeout,
        read_message_from_tls_reader(&mut reader, 1024 * 1024, None),
    )
    .await;

    assert!(
        result.is_err(),
        "first read on an idle stream must elapse, not hang"
    );
}

/// R6: documents the inbound-handshake admission-gate contract used in the
/// accept loop — permits are bounded, exhaustion rejects (try_acquire fails),
/// and releasing a permit frees a slot for the next inbound handshake.
#[tokio::test]
async fn inbound_handshake_gate_caps_and_releases() {
    let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(2));

    let p1 = gate.clone().try_acquire_owned().expect("slot 1");
    let p2 = gate.clone().try_acquire_owned().expect("slot 2");
    assert!(
        gate.clone().try_acquire_owned().is_err(),
        "third inbound handshake must be rejected when budget is exhausted"
    );

    // Releasing one permit (handshake finished) frees a slot.
    drop(p1);
    let _p3 = gate
        .clone()
        .try_acquire_owned()
        .expect("slot freed after a handshake completes");
    drop(p2);
}

#[tokio::test]
async fn ask_raw_parses_with_padded_header() {
    let payload_bytes = b"hello";
    let header =
        framing::try_write_ask_response_header(MessageType::Ask, 42, payload_bytes.len()).unwrap();
    let mut frame = Vec::with_capacity(header.len() + payload_bytes.len());
    frame.extend_from_slice(&header);
    frame.extend_from_slice(payload_bytes);

    match read_frame(frame).await {
        MessageReadResult::AskRaw {
            correlation_id,
            payload: body,
        } => {
            assert_eq!(correlation_id, 42);
            assert_eq!(body.as_ref(), payload_bytes);
        }
        _ => panic!("unexpected result"),
    }
}

#[tokio::test]
async fn response_parses_with_padded_header() {
    let payload_bytes = b"world";
    let header =
        framing::try_write_ask_response_header(MessageType::Response, 7, payload_bytes.len())
            .unwrap();
    let mut frame = Vec::with_capacity(header.len() + payload_bytes.len());
    frame.extend_from_slice(&header);
    frame.extend_from_slice(payload_bytes);

    match read_frame(frame).await {
        MessageReadResult::Response {
            correlation_id,
            payload: body,
        } => {
            assert_eq!(correlation_id, 7);
            assert_eq!(body.as_ref(), payload_bytes);
        }
        _ => panic!("unexpected result"),
    }
}

#[tokio::test]
async fn ask_nack_header_parses_as_a_distinct_result_not_a_zero_length_response() {
    let header = framing::write_ask_nack_header(99, framing::AskNackReason::UnknownActor);

    match read_frame(header.to_vec()).await {
        MessageReadResult::AskNack {
            correlation_id,
            reason,
        } => {
            assert_eq!(correlation_id, 99);
            assert_eq!(reason, framing::AskNackReason::UnknownActor);
        }
        other => panic!("expected AskNack, got {other:?}"),
    }
}

/// Item 2 (standing P0, corrected): a raw (unaddressed) `Ask` has no
/// production dispatcher -- `cargo test` always runs in the dev profile
/// with `cfg(test)` active, so it can never itself exercise the
/// `#[cfg(not(any(test, feature = "test-helpers")))]` branch of
/// `handle_raw_ask_request`. This calls the unconditionally-compiled
/// `handle_raw_ask_no_dispatcher` that branch delegates to directly,
/// emulating what a release build does, and proves it sends a real NACK
/// (not silence, and not a fabricated echo of the request) rather than
/// merely asserting cfg-gate wiring. It does NOT prove the release
/// binary compiles/links this path; only `cargo build --release` does
/// that, and `tests/bad_client_stress.rs::raw_ask_nacks_in_a_true_release_build`
/// is the direct evidence from an actual `--release` binary.
#[tokio::test]
async fn raw_ask_with_no_dispatcher_nacks_instead_of_silence() {
    let addr: SocketAddr = "127.0.0.1:19997".parse().unwrap();
    let config = crate::GossipConfig {
        key_pair: Some(crate::KeyPair::new_for_testing(
            "raw-ask-no-dispatcher-self",
        )),
        ..Default::default()
    };
    let registry = crate::registry::GossipRegistry::<()>::new(addr, config);

    let (io, mut peer_io) = tokio::io::duplex(256);
    let (stream_handle, _writer_task, _reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            io,
            addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            None,
            None,
        );
    let mut conn = crate::connection_pool::LockFreeConnection::new(
        addr,
        crate::connection_pool::ConnectionDirection::Inbound,
    );
    conn.stream_handle = Some(std::sync::Arc::new(stream_handle));
    conn.set_state(crate::connection_pool::ConnectionState::Connected);
    let peer_id = crate::KeyPair::new_for_testing("raw-ask-no-dispatcher-peer").peer_id();
    registry
        .connection_pool
        .add_connection_by_peer_id(peer_id, addr, std::sync::Arc::new(conn));

    let registry = std::sync::Arc::new(registry);
    handle_raw_ask_no_dispatcher(&registry, addr, 555).await;

    let mut frame = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN];
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        peer_io.read_exact(&mut frame),
    )
    .await
    .expect("a NACK must be sent immediately, not left to a timeout")
    .expect("peer must receive the NACK frame");

    let control =
        crate::framing::decode_control(frame[..4].try_into().unwrap()).expect("valid control word");
    assert_eq!(control.kind, crate::framing::WireKind::Response);
    assert_eq!(u32::from_be_bytes(frame[4..8].try_into().unwrap()), 555);
    assert_eq!(
        crate::framing::ask_nack_reason(&frame[4..]),
        Some(crate::framing::AskNackReason::NoDispatcher)
    );
}

/// Item 4, fail-closed: a DirectAsk frame with request_id == 0 (the
/// wire's reserved "absent" sentinel -- see
/// `framing::write_direct_ask_header`) must be rejected, not silently
/// accepted with an ambiguous identity.
#[test]
fn direct_ask_with_zero_request_id_is_rejected() {
    let payload = b"PING";
    let header = framing::write_direct_ask_header(1, 0, payload.len());
    let mut frame = header.to_vec();
    frame.extend_from_slice(payload);

    let routes = crate::route_interning::RouteTable::new();
    assert!(
        parse_with_routes(&frame, &routes).is_err(),
        "a DirectAsk with request_id == 0 must be rejected, not parsed"
    );
}

fn raw_tell_frame(body: &[u8]) -> Vec<u8> {
    let mut frame = framing::encode_control(framing::WireKind::RawTell, body.len()).to_vec();
    frame.extend_from_slice(body);
    frame
}

fn gossip_frame(body: &[u8]) -> Vec<u8> {
    let mut frame = framing::encode_control(framing::WireKind::Gossip, body.len()).to_vec();
    frame.extend_from_slice(body);
    frame
}

/// A `RawTell` body is delivered as raw at any length -- notably below
/// `GOSSIP_HEADER_LEN` (which used to be rejected as "truncated gossip")
/// and at the exact boundary. Zero-length frames are refused by the
/// stream readers before parsing for every other kind; the `RawTell`
/// empty body is exercised through the connection pipeline in
/// `read_pipeline` tests and `tests/raw_tell_wire_kind.rs`.
#[test]
fn raw_tell_of_any_length_is_delivered_as_raw() {
    let routes = crate::route_interning::RouteTable::new();
    for len in [
        0usize,
        1,
        9,
        framing::GOSSIP_HEADER_LEN - 1,
        framing::GOSSIP_HEADER_LEN,
        13,
        257,
    ] {
        let body: Vec<u8> = (0..len).map(|i| i as u8).collect();
        match parse_with_routes(&raw_tell_frame(&body), &routes).unwrap() {
            MessageReadResult::Raw(payload) => assert_eq!(payload.as_ref(), body.as_slice()),
            other => panic!("{len}-byte raw tell must parse as Raw, got {other:?}"),
        }
    }
}

/// A raw tell whose bytes happen to be a valid encoded registry message
/// (after the 12 bytes kind 0 skipped) is still raw: the kind, not a
/// speculative decode, decides.
#[test]
fn raw_tell_shaped_like_gossip_is_not_interpreted_as_gossip() {
    let routes = crate::route_interning::RouteTable::new();
    let message = RegistryMessage::PeerListGossip {
        peers: Vec::new(),
        timestamp: 1,
        sender_addr: "127.0.0.1:1".to_string(),
    };
    let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&message).unwrap();
    let mut body = vec![0u8; framing::GOSSIP_HEADER_LEN];
    body.extend_from_slice(&encoded);

    // Sanity: the same bytes under kind 0 do parse as gossip.
    assert!(matches!(
        parse_with_routes(&gossip_frame(&body), &routes).unwrap(),
        MessageReadResult::Gossip(..)
    ));
    match parse_with_routes(&raw_tell_frame(&body), &routes).unwrap() {
        MessageReadResult::Raw(payload) => assert_eq!(payload.as_ref(), body.as_slice()),
        other => panic!("gossip-shaped raw tell must stay Raw, got {other:?}"),
    }
}

/// Kind 0 is strict: a body that is too short or does not decode as a
/// registry message is a protocol error, not a silent raw fallback.
#[test]
fn gossip_kind_frames_that_do_not_decode_are_rejected() {
    let routes = crate::route_interning::RouteTable::new();
    let short = [0u8; framing::GOSSIP_HEADER_LEN - 1];
    assert!(parse_with_routes(&gossip_frame(&short), &routes).is_err());
    let garbage = [0xA5u8; framing::GOSSIP_HEADER_LEN + 40];
    assert!(
        parse_with_routes(&gossip_frame(&garbage), &routes).is_err(),
        "a kind-0 body that is not a registry message must be rejected"
    );
}

/// Item 4: a well-formed, nonzero request_id round-trips through the
/// shared frame parser (not just the standalone framing::write/read
/// helpers tested in framing.rs).
#[tokio::test]
async fn direct_ask_carries_its_request_id_through_the_frame_parser() {
    let payload = b"PING";
    let header = framing::write_direct_ask_header(7, 0xabad_1dea, payload.len());
    let mut frame = header.to_vec();
    frame.extend_from_slice(payload);

    match read_frame(frame).await {
        MessageReadResult::DirectAsk {
            correlation_id,
            request_id,
            payload: body,
        } => {
            assert_eq!(correlation_id, 7);
            assert_eq!(request_id, 0xabad_1dea);
            assert_eq!(body.as_ref(), payload);
        }
        other => panic!("expected DirectAsk, got {other:?}"),
    }
}

#[tokio::test]
async fn stream_abort_parses_as_control_not_raw_payload() {
    let header = framing::write_stream_abort_header(17, 23);
    match read_frame(header.to_vec()).await {
        MessageReadResult::StreamAbort { stream_id, reason } => {
            assert_eq!(stream_id, 17);
            assert_eq!(reason, 23);
        }
        _ => panic!("unexpected result"),
    }
}

#[test]
fn routed_actor_ask_requires_a_bound_connection_local_route() {
    let routes = crate::route_interning::RouteTable::new();
    let actor_id = 0x0102_0304_0506_0708;
    let type_hash = 0x1122_3344;
    let route_slot = 9;
    let bind = framing::write_route_bind_header(route_slot, actor_id, type_hash);
    assert!(matches!(
        parse_with_routes(&bind, &routes).unwrap(),
        MessageReadResult::RouteBound
    ));

    let payload = b"routed payload";
    let header = framing::try_write_routed_actor_ask_header(7, route_slot, payload.len()).unwrap();
    let mut frame = header.to_vec();
    frame.extend_from_slice(payload);
    match parse_with_routes(&frame, &routes).unwrap() {
        MessageReadResult::Actor {
            msg_type,
            correlation_id,
            actor_id: actual_actor_id,
            type_hash: actual_type_hash,
            payload: actual_payload,
            ..
        } => {
            assert_eq!(msg_type, MessageType::ActorAsk as u8);
            assert_eq!(correlation_id, 7);
            assert_eq!(actual_actor_id, actor_id);
            assert_eq!(actual_type_hash, type_hash);
            assert_eq!(actual_payload.as_ref(), payload);
        }
        other => panic!("expected routed actor ask, got {other:?}"),
    }

    let fresh_connection = crate::route_interning::RouteTable::new();
    assert!(parse_with_routes(&frame, &fresh_connection).is_err());
}

#[tokio::test]
async fn actor_ask_request_id_is_parsed_out_of_band() {
    let payload = b"opaque payload";
    let header = framing::write_actor_ask_header_with_request_id(
        7,
        0x0102_0304_0506_0708,
        0x1122_3344,
        payload.len(),
        Some(42),
    );
    let mut frame = header.to_vec();
    frame.extend_from_slice(payload);
    match read_frame(frame).await {
        MessageReadResult::Actor {
            msg_type,
            correlation_id,
            actor_id,
            type_hash,
            request_id,
            payload: actual_payload,
            ..
        } => {
            assert_eq!(msg_type, MessageType::ActorAsk as u8);
            assert_eq!(correlation_id, 7);
            assert_eq!(actor_id, 0x0102_0304_0506_0708);
            assert_eq!(type_hash, 0x1122_3344);
            assert_eq!(request_id, Some(42));
            assert_eq!(actual_payload.as_ref(), payload);
        }
        other => panic!("expected actor ask, got {other:?}"),
    }
}

#[test]
fn route_bind_conflicts_are_rejected() {
    let routes = crate::route_interning::RouteTable::new();
    let first = framing::write_route_bind_header(3, 7, 9);
    let conflicting = framing::write_route_bind_header(3, 8, 9);
    assert!(parse_with_routes(&first, &routes).is_ok());
    assert!(parse_with_routes(&conflicting, &routes).is_err());
}

#[test]
fn route_bind_requires_zero_padding() {
    let routes = crate::route_interning::RouteTable::new();
    let mut bind = framing::write_route_bind_header(3, 7, 9);
    bind[20] = 1;
    assert!(parse_with_routes(&bind, &routes).is_err());
}

#[test]
fn routed_actor_ask_requires_zero_padding() {
    let routes = crate::route_interning::RouteTable::new();
    assert!(routes.bind(
        3,
        crate::route_interning::RouteKey {
            actor_id: 7,
            type_hash: 9
        }
    ));
    let mut ask = framing::try_write_routed_actor_ask_header(5, 3, 0).unwrap();
    ask[12] = 1;
    assert!(parse_with_routes(&ask, &routes).is_err());
}

#[tokio::test]
async fn actor_tell_parses_with_reordered_header() {
    let payload_bytes = b"actor_payload";
    let actor_id = 0x0102030405060708u64;
    let type_hash = 0x11223344u32;

    let header =
        framing::try_write_actor_tell_header(actor_id, type_hash, payload_bytes.len()).unwrap();
    let mut frame = Vec::with_capacity(header.len() + payload_bytes.len());
    frame.extend_from_slice(&header);
    frame.extend_from_slice(payload_bytes);

    match read_frame(frame).await {
        MessageReadResult::Actor {
            msg_type,
            correlation_id,
            actor_id: parsed_actor_id,
            type_hash: parsed_type_hash,
            request_id,
            schema_hash,
            payload: body,
        } => {
            assert_eq!(msg_type, MessageType::ActorTell as u8);
            assert_eq!(correlation_id, 0);
            assert_eq!(parsed_actor_id, actor_id);
            assert_eq!(parsed_type_hash, type_hash);
            assert_eq!(request_id, None);
            assert_eq!(schema_hash, None);
            assert_eq!(body.as_ref(), payload_bytes);
        }
        _ => panic!("unexpected result"),
    }
}

#[tokio::test]
async fn gossip_registry_payload_deserializes_from_aligned_buffer() {
    let message = RegistryMessage::PeerListGossip {
        peers: Vec::new(),
        timestamp: 1_700_000_123,
        sender_addr: "127.0.0.1:9200".to_string(),
    };
    let payload = rkyv::to_bytes::<rkyv::rancor::Error>(&message).unwrap();
    let header = framing::try_write_gossip_frame_prefix(payload.len()).unwrap();
    let mut frame = Vec::with_capacity(header.len() + payload.len());
    frame.extend_from_slice(&header);
    frame.extend_from_slice(&payload);

    match read_frame(frame).await {
        MessageReadResult::Gossip(parsed, correlation_id) => {
            assert!(correlation_id.is_none());
            match parsed {
                RegistryMessage::PeerListGossip {
                    timestamp,
                    sender_addr,
                    ..
                } => {
                    assert_eq!(timestamp, 1_700_000_123);
                    assert_eq!(sender_addr, "127.0.0.1:9200");
                }
                other => panic!("unexpected gossip payload: {:?}", other),
            }
        }
        other => panic!("unexpected result: {:?}", other),
    }
}
