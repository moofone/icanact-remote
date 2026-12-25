//! Adversarial regression tests for QA R9 transport, connection pool,
//! stream writer, ask responder/forwarder, and pubsub fixes.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use icanact_remote::framing::AskNackReason;
use icanact_remote::registry::{
    ActorAskHandlerSync, ActorMessageFuture, ActorMessageHandler, ActorResponse, AskDisposition,
};
use icanact_remote::{
    AskContext, AskForwarder, BuilderTlsBootstrap, GossipConfig, GossipError, GossipRegistryHandle,
    KeyPair, MAX_STREAM_SIZE, Result, TryReplyError,
};

const SETUP_DEADLINE: Duration = Duration::from_secs(10);

fn ordered_pair(seed_a: &str, seed_b: &str) -> (KeyPair, KeyPair) {
    let first = KeyPair::new_for_testing(seed_a);
    let second = KeyPair::new_for_testing(seed_b);
    if first
        .peer_id()
        .to_node_id()
        .as_bytes()
        .cmp(second.peer_id().to_node_id().as_bytes())
        .is_lt()
    {
        (first, second)
    } else {
        (second, first)
    }
}

fn fast_config() -> GossipConfig {
    GossipConfig {
        gossip_interval: Duration::from_secs(3600),
        cleanup_interval: Duration::from_secs(3600),
        peer_supervisor_interval: Duration::from_secs(3600),
        peer_gossip_interval: None,
        enable_peer_discovery: false,
        connection_timeout: Duration::from_secs(3),
        ..Default::default()
    }
}

async fn start_tls_node(kp: &KeyPair) -> GossipRegistryHandle {
    GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        kp.to_secret_key(),
        Some(fast_config()),
        BuilderTlsBootstrap,
    )
    .await
    .expect("start TLS node")
}

async fn connect_pair(a: &GossipRegistryHandle, b: &GossipRegistryHandle) {
    if a.registry.should_keep_connection(&b.registry.peer_id, true) {
        a.add_peer(&b.registry.peer_id)
            .await
            .connect(&b.registry.bind_addr)
            .await
            .expect("connect a -> b");
    } else {
        b.add_peer(&a.registry.peer_id)
            .await
            .connect(&a.registry.bind_addr)
            .await
            .expect("connect b -> a");
    }
    tokio::time::timeout(SETUP_DEADLINE, async {
        loop {
            if let Ok(peer) = a.lookup_peer(&b.registry.peer_id).await
                && peer.connection_ref().is_some()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pair must establish live connection");
}

#[test]
fn qa_r9_default_max_pooled_connections_is_256() {
    assert_eq!(GossipConfig::default().max_pooled_connections, 256);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qa_r9_remote_boot_id_exposed_on_receipt_and_connection() {
    let (kp_a, kp_b) = ordered_pair("qa_r9_boot_id_a", "qa_r9_boot_id_b");
    let a = start_tls_node(&kp_a).await;
    let b = start_tls_node(&kp_b).await;
    connect_pair(&a, &b).await;

    let conn = a
        .lookup_peer(&b.registry.peer_id)
        .await
        .expect("lookup b")
        .connection_ref()
        .expect("connection established");

    let conn_boot = conn
        .remote_boot_id()
        .expect("RemoteConnection must expose remote_boot_id after Hello");
    let conn_boot_bytes = conn
        .remote_boot_id_bytes()
        .expect("RemoteConnection must expose remote_boot_id_bytes");
    assert_eq!(conn_boot.as_bytes(), &conn_boot_bytes);

    let receipt = a
        .client()
        .capture_session(&conn)
        .expect("capture authenticated session receipt");
    assert_eq!(receipt.remote_boot_id(), Some(conn_boot));
    assert_eq!(receipt.remote_boot_id_bytes(), Some(conn_boot_bytes));

    a.shutdown_and_wait().await;
    b.shutdown_and_wait().await;
}

struct StreamingAndInlineHandler {
    stream_payload: Bytes,
    stream_actor_id: u64,
    inline_actor_id: u64,
}

impl ActorMessageHandler for StreamingAndInlineHandler {
    fn handle_actor_message(
        &self,
        actor_id: u64,
        _type_hash: u32,
        _payload: icanact_remote::AlignedBytes,
        _correlation_id: Option<u32>,
    ) -> ActorMessageFuture<'_> {
        let out = if actor_id == self.stream_actor_id {
            self.stream_payload.clone()
        } else if actor_id == self.inline_actor_id {
            Bytes::from_static(b"inline-ok")
        } else {
            Bytes::new()
        };
        Box::pin(async move { Ok(Some(ActorResponse::Bytes(out))) })
    }
}

/// Blocker 2: `handle_assembled_message` must dispatch streaming responses off
/// `io_task` so `io_task` never deadlocks waiting on `stream_gate` /
/// `streaming_queue` space that only `io_task` itself drains.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qa_r9_io_task_streaming_response_does_not_self_deadlock() {
    const STREAM_ACTOR_ID: u64 = 7101;
    const INLINE_ACTOR_ID: u64 = 7102;
    const TYPE_HASH: u32 = 1;

    let (kp_a, kp_b) = ordered_pair("qa_r9_stream_deadlock_a", "qa_r9_stream_deadlock_b");
    let a = start_tls_node(&kp_a).await;
    let b = start_tls_node(&kp_b).await;

    // Larger than streaming threshold (1 MiB) so `should_stream_response` is true.
    let expected = Bytes::from(vec![0x5Au8; 2 * 1024 * 1024 + 137]);
    b.registry
        .set_actor_message_handler(Arc::new(StreamingAndInlineHandler {
            stream_payload: expected.clone(),
            stream_actor_id: STREAM_ACTOR_ID,
            inline_actor_id: INLINE_ACTOR_ID,
        }))
        .await;

    connect_pair(&a, &b).await;
    let peer_b = a.lookup_peer(&b.registry.peer_id).await.expect("lookup b");

    let (stream_res, inline_res) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(
            peer_b.ask_actor_frame(
                STREAM_ACTOR_ID,
                TYPE_HASH,
                Bytes::new(),
                Duration::from_secs(8)
            ),
            peer_b.ask_actor_frame(
                INLINE_ACTOR_ID,
                TYPE_HASH,
                Bytes::new(),
                Duration::from_secs(8)
            ),
        )
    })
    .await
    .expect("streaming response dispatched from io_task must not self-deadlock");

    assert_eq!(stream_res.expect("streaming reply must succeed"), expected);
    assert_eq!(
        inline_res.expect("inline reply must succeed concurrently"),
        Bytes::from_static(b"inline-ok")
    );

    a.shutdown_and_wait().await;
    b.shutdown_and_wait().await;
}

struct TellCounterAndEchoHandler {
    _tells: Arc<AtomicUsize>,
}

impl ActorMessageHandler for TellCounterAndEchoHandler {
    fn handle_actor_message(
        &self,
        _actor_id: u64,
        _type_hash: u32,
        payload: icanact_remote::AlignedBytes,
        correlation_id: Option<u32>,
    ) -> ActorMessageFuture<'_> {
        let tells = Arc::clone(&self._tells);
        Box::pin(async move {
            if correlation_id.is_none() {
                tells.fetch_add(1, Ordering::Relaxed);
                Ok(None)
            } else {
                Ok(Some(ActorResponse::Bytes(payload.into_bytes())))
            }
        })
    }
}

/// Blocker 6: a `RemoteActorRef` returned from `lookup()` with `connection = None`
/// after a peer disconnect heals lock-free on `try_tell_actor_frame` once the peer
/// reconnects, and resolves on async `ask_actor_frame` without `"not listening yet"`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qa_r9_remote_actor_ref_heals_closed_slot_for_try_tell_and_async_ask() {
    let (kp_a, kp_b) = ordered_pair("qa_r9_none_ref_a", "qa_r9_none_ref_b");
    let a = start_tls_node(&kp_a).await;
    let b = start_tls_node(&kp_b).await;

    let tells = Arc::new(AtomicUsize::new(0));
    b.registry
        .set_actor_message_handler(Arc::new(TellCounterAndEchoHandler {
            _tells: Arc::clone(&tells),
        }))
        .await;

    connect_pair(&a, &b).await;
    let peer_ref = a.lookup_peer(&b.registry.peer_id).await.expect("lookup b");
    let first_conn = peer_ref.connection_ref().expect("initial conn");
    let receipt = a
        .client()
        .capture_session(&first_conn)
        .expect("capture initial session");
    assert_eq!(
        a.client().disconnect_session(&receipt),
        icanact_remote::SessionMutationOutcome::Applied
    );

    // Wait until the cached handle reports closed (including via shutdown_signal).
    tokio::time::timeout(SETUP_DEADLINE, async {
        while !first_conn.is_closed() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("disconnected handle must report is_closed() == true");

    // Reconnect peer B at the pool level while keeping `peer_ref`'s stale slot.
    connect_pair(&a, &b).await;

    // `try_tell_actor_frame` must heal the closed slot lock-free from the pool!
    peer_ref
        .try_tell_actor_frame(42, 7, Bytes::from_static(b"healed-try-tell"))
        .expect("try_tell_actor_frame must heal closed slot from live pool session");

    let new_conn = peer_ref.connection_ref().expect("healed conn");
    assert!(!new_conn.is_closed());

    let reply = peer_ref
        .ask_actor_frame(
            42,
            7,
            Bytes::from_static(b"post-heal-ask"),
            Duration::from_secs(5),
        )
        .await
        .expect("ask after heal must succeed");
    assert_eq!(reply, Bytes::from_static(b"post-heal-ask"));

    tokio::time::timeout(Duration::from_secs(5), async {
        while tells.load(Ordering::Relaxed) < 1 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("healed try_tell_actor_frame must be delivered");

    a.shutdown_and_wait().await;
    b.shutdown_and_wait().await;
}

struct OversizeFallbackCheckHandler {
    checked: Arc<AtomicUsize>,
    fallback_reply_ok: Arc<AtomicUsize>,
}

impl ActorAskHandlerSync for OversizeFallbackCheckHandler {
    fn handle_actor_ask_sync(
        &self,
        _actor_id: u64,
        _type_hash: u32,
        _payload: icanact_remote::AlignedBytes,
        context: AskContext<'_>,
    ) -> Result<AskDisposition> {
        let r1 = context.responder();
        let r2 = r1.clone();
        let r3 = r1.clone();
        // Create an oversized Bytes without allocating 64 MiB+ on the test runner?
        // Allocate MAX_STREAM_SIZE + 1 only once (64 MiB + 1 byte).
        let oversize = Bytes::from(vec![0u8; MAX_STREAM_SIZE + 1]);
        let err1 = r1
            .try_reply_bytes_with_fallback(oversize.clone())
            .expect_err("oversize payload must be rejected");
        assert!(matches!(
            err1,
            TryReplyError::ClaimUnavailable(GossipError::MessageTooLarge { .. })
        ));
        let err2 = r2
            .try_reply_bytes_immediate_with_fallback(oversize)
            .expect_err("oversize immediate payload must be rejected");
        assert!(matches!(
            err2,
            TryReplyError::ClaimUnavailable(GossipError::MessageTooLarge { .. })
        ));
        // The claim MUST still be unconsumed so a valid reply on `r3` succeeds.
        r3.try_reply_bytes(Bytes::from_static(b"still-unclaimed"))
            .expect("valid reply must succeed because oversize pre-check did not consume claim");
        self.fallback_reply_ok.fetch_add(1, Ordering::Relaxed);
        self.checked.fetch_add(1, Ordering::Relaxed);
        Ok(AskDisposition::Deferred)
    }
}

/// Blocker 6: `try_reply_bytes*_with_fallback` must pre-check
/// `response.len() > MAX_STREAM_SIZE` BEFORE calling `claim_reply`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qa_r9_with_fallback_prechecks_max_stream_size_before_claim() {
    let (kp_a, kp_b) = ordered_pair("qa_r9_oversize_claim_a", "qa_r9_oversize_claim_b");
    let a = start_tls_node(&kp_a).await;
    let b = start_tls_node(&kp_b).await;

    let checked = Arc::new(AtomicUsize::new(0));
    let fallback_reply_ok = Arc::new(AtomicUsize::new(0));
    b.registry
        .set_actor_ask_handler_sync(Arc::new(OversizeFallbackCheckHandler {
            checked: Arc::clone(&checked),
            fallback_reply_ok: Arc::clone(&fallback_reply_ok),
        }))
        .await;

    connect_pair(&a, &b).await;
    let peer_b = a.lookup_peer(&b.registry.peer_id).await.expect("lookup b");
    let reply = peer_b
        .ask_actor_frame(99, 1, Bytes::new(), Duration::from_secs(10))
        .await
        .expect("fallback valid reply must arrive");
    assert_eq!(reply, Bytes::from_static(b"still-unclaimed"));
    assert_eq!(checked.load(Ordering::Relaxed), 1);
    assert_eq!(fallback_reply_ok.load(Ordering::Relaxed), 1);

    a.shutdown_and_wait().await;
    b.shutdown_and_wait().await;
}

struct ByteBudgetForwardHandler {
    forwarder: AskForwarder,
    dest: icanact_remote::RemoteConnection,
    rejected: Arc<AtomicUsize>,
}

impl ActorAskHandlerSync for ByteBudgetForwardHandler {
    fn handle_actor_ask_sync(
        &self,
        actor_id: u64,
        type_hash: u32,
        payload: icanact_remote::AlignedBytes,
        context: AskContext<'_>,
    ) -> Result<AskDisposition> {
        let responder = context.responder();
        match self.forwarder.try_forward_actor_ask_with_timeout(
            self.dest.clone(),
            actor_id,
            type_hash,
            payload.into_bytes(),
            Duration::from_millis(200),
            responder,
            Bytes::from_static(b"timeout"),
            Bytes::from_static(b"error"),
        ) {
            Ok(()) => Ok(AskDisposition::Deferred),
            Err(GossipError::WriteQueueFull) => {
                self.rejected.fetch_add(1, Ordering::Relaxed);
                Ok(AskDisposition::Deferred)
            }
            Err(e) => Err(e),
        }
    }
}

/// Blocker 6: `AskForwarder` enforces a bounded in-flight queued payload byte
/// budget, rejecting overflow with `WriteQueueFull` + `AskNack(Backpressure)`
/// and releasing budget via RAII on completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qa_r9_ask_forwarder_enforces_byte_budget() {
    let (kp_a, kp_b) = ordered_pair("qa_r9_byte_budget_a", "qa_r9_byte_budget_b");
    let a = start_tls_node(&kp_a).await;
    let b = start_tls_node(&kp_b).await;
    connect_pair(&a, &b).await;

    let dest = a
        .lookup_peer(&b.registry.peer_id)
        .await
        .expect("lookup b")
        .connection_ref()
        .expect("dest conn");

    // Budget fits one 600-byte payload (plus small timeout/error replies), not two.
    let forwarder = AskForwarder::new_with_byte_budget(1, 128, 700, None);
    let rejected = Arc::new(AtomicUsize::new(0));
    b.registry
        .set_actor_ask_handler_sync(Arc::new(ByteBudgetForwardHandler {
            forwarder: forwarder.clone(),
            dest,
            rejected: Arc::clone(&rejected),
        }))
        .await;

    let peer_b = a.lookup_peer(&b.registry.peer_id).await.expect("lookup b");
    let big = Bytes::from(vec![0x42u8; 800]);
    let res = peer_b
        .ask_actor_frame(1, 1, big, Duration::from_secs(5))
        .await;
    assert!(
        matches!(
            res,
            Err(GossipError::AskNacked(AskNackReason::Backpressure))
        ),
        "expected AskNacked(Backpressure) when byte budget exceeded, got {res:?}"
    );
    assert_eq!(rejected.load(Ordering::Relaxed), 1);

    let _ = forwarder.shutdown(Duration::from_secs(2)).await;
    a.shutdown_and_wait().await;
    b.shutdown_and_wait().await;
}
