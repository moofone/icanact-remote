//! Raw tells (`ConnectionHandle::tell` / `send_raw` / `tell_bytes` /
//! `try_tell_bytes` / `tell_typed`) carry arbitrary caller bytes. They must
//! be framed with their own wire kind, not alias `WireKind::Gossip`, so the
//! receiver never has to guess whether the body is a registry message:
//!
//! - bodies shorter than `GOSSIP_HEADER_LEN` used to be rejected as
//!   "truncated gossip", closing the connection even though the sender saw
//!   `Ok`;
//! - a raw body that happened to decode as a registry message was consumed
//!   as gossip instead of being delivered as raw.
//!
//! Each test starts its own node pair on ephemeral ports and reads raw
//! payloads from the capture scoped to its receiver's bind address, so the
//! tests are independent and run in parallel.
#![cfg(feature = "test-helpers")]

use bytes::Bytes;
use icanact_remote::registry::RegistryMessage;
use icanact_remote::test_helpers::{drain_raw_payloads_for, wait_for_raw_payload_for};
use icanact_remote::{BuilderTlsBootstrap, GossipConfig, GossipRegistryHandle, SecretKey};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Once;
use std::time::Duration;
use tokio::runtime::Builder;
use tokio::time::Instant;

/// Enable the receiver's raw-payload capture and the raw-ask echo processor.
/// Both are process-wide switches that are only ever turned on here (never
/// toggled back), so parallel tests cannot race on them.
fn enable_capture_and_echo() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| unsafe {
        std::env::set_var("ICANACT_REMOTE_TYPED_TELL_CAPTURE", "1");
        std::env::set_var("ICANACT_REMOTE_TYPED_ECHO", "1");
    });
}

fn run_test<F, Fut>(name: &'static str, test: F)
where
    F: FnOnce() -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let handle = std::thread::Builder::new()
        .name(format!("raw-tell-wire-kind-{name}"))
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            let runtime = Builder::new_multi_thread()
                .worker_threads(4)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()
                .expect("failed to build test runtime");
            runtime.block_on(test());
        })
        .expect("failed to spawn test thread");
    handle.join().expect("raw tell wire kind test panicked");
}

/// Wait until `expected` has been captured at the receiver's raw handler.
/// Returns every payload captured so far (in arrival-agnostic order) once
/// `expected` is among them, or panics with what was seen.
async fn expect_raw_delivery(receiver: SocketAddr, expected: &[u8], seen: &mut Vec<Bytes>) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while Instant::now() < deadline {
        if seen.iter().any(|p| p.as_ref() == expected) {
            return;
        }
        if let Some(payload) = wait_for_raw_payload_for(receiver, Duration::from_millis(100)).await
        {
            seen.push(payload);
        }
    }
    let lengths: Vec<usize> = seen.iter().map(|p| p.len()).collect();
    panic!(
        "raw tell of {} bytes was not delivered to the receiver's raw handler; saw {} raw payloads with lengths {:?}",
        expected.len(),
        seen.len(),
        lengths
    );
}

struct Pair {
    a: GossipRegistryHandle,
    b: GossipRegistryHandle,
    /// The receiving node's bound address (the capture key).
    receiver: SocketAddr,
    conn: icanact_remote::RemoteActorRef,
}

async fn connected_pair() -> Pair {
    enable_capture_and_echo();
    let config = GossipConfig {
        gossip_interval: Duration::from_secs(300),
        ..Default::default()
    };
    let a = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        SecretKey::generate(),
        Some(config.clone()),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();
    let b = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        SecretKey::generate(),
        Some(config),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();
    let receiver = b.registry.bind_addr;
    a.add_peer(&b.registry.peer_id)
        .await
        .connect(&receiver)
        .await
        .unwrap();
    // Wait for the dial to be usable, then drop anything the handshake
    // traffic produced so each scenario starts from an empty capture.
    let conn = {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            match a.lookup_address(receiver).await {
                Ok(conn) => break conn,
                Err(e) if Instant::now() >= deadline => panic!("peers must connect: {e:?}"),
                Err(_) => tokio::time::sleep(Duration::from_millis(20)).await,
            }
        }
    };
    drain_raw_payloads_for(receiver);
    Pair {
        a,
        b,
        receiver,
        conn,
    }
}

impl Pair {
    /// The connection must still carry a following raw tell and an ask.
    async fn assert_connection_usable(&self, seen: &mut Vec<Bytes>) {
        let follow_up = b"follow-up raw tell after the short one".to_vec();
        self.conn
            .tell(Bytes::from(follow_up.clone()))
            .await
            .expect("follow-up tell must succeed: the connection must not have been closed");
        expect_raw_delivery(self.receiver, &follow_up, seen).await;
        let reply = self
            .conn
            .ask(Bytes::from_static(b"PING-after-short-tell"))
            .await
            .expect("follow-up ask must succeed: the connection must not have been closed");
        assert_eq!(reply.as_ref(), b"PING-after-short-tell");
    }

    async fn shutdown(self) {
        self.a.shutdown().await;
        self.b.shutdown().await;
    }
}

#[test]
fn raw_tell_shorter_than_gossip_header_is_delivered_and_connection_survives() {
    run_test("short", || async {
        let pair = connected_pair().await;
        let mut seen = Vec::new();
        for body in [&b"123456789"[..], &b"a"[..], &b"12345678901"[..]] {
            pair.conn
                .tell(Bytes::copy_from_slice(body))
                .await
                .expect("tell of a short body");
            expect_raw_delivery(pair.receiver, body, &mut seen).await;
        }
        pair.assert_connection_usable(&mut seen).await;
        pair.shutdown().await;
    });
}

#[test]
fn raw_tell_boundary_lengths_zero_and_gossip_header_len_are_delivered() {
    run_test("boundary", || async {
        let pair = connected_pair().await;
        let mut seen = Vec::new();

        let exactly_twelve = b"exactly12byt";
        assert_eq!(
            exactly_twelve.len(),
            icanact_remote::framing::GOSSIP_HEADER_LEN
        );
        pair.conn
            .tell(Bytes::from_static(exactly_twelve))
            .await
            .expect("tell of exactly GOSSIP_HEADER_LEN bytes");
        expect_raw_delivery(pair.receiver, exactly_twelve, &mut seen).await;

        pair.conn
            .tell(Bytes::new())
            .await
            .expect("tell of an empty body");
        expect_raw_delivery(pair.receiver, b"", &mut seen).await;

        pair.assert_connection_usable(&mut seen).await;
        pair.shutdown().await;
    });
}

#[test]
fn raw_tell_that_parses_as_a_registry_message_is_delivered_as_raw() {
    run_test("gossip-lookalike", || async {
        let pair = connected_pair().await;
        let mut seen = Vec::new();

        // The old kind-0 framing skipped the first 12 body bytes as gossip
        // "reserved" bytes and tried to decode the rest as a registry
        // message. Build a body that decodes cleanly that way.
        let registry_message = RegistryMessage::PeerListGossip {
            peers: Vec::new(),
            timestamp: 1,
            sender_addr: "127.0.0.1:1".to_string(),
        };
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&registry_message).unwrap();
        let mut body = vec![0u8; icanact_remote::framing::GOSSIP_HEADER_LEN];
        body.extend_from_slice(&encoded);

        pair.conn
            .tell(Bytes::from(body.clone()))
            .await
            .expect("tell of a registry-message-shaped body");
        expect_raw_delivery(pair.receiver, &body, &mut seen).await;

        pair.assert_connection_usable(&mut seen).await;
        pair.shutdown().await;
    });
}
