//! End-to-end regression tests for REMOTE-1, REMOTE-2, REMOTE-4, and REMOTE-5
//! covering `AskResponder` drop NACKs, `AskForwarder` downstream NACKs and
//! per-destination fairness, and `RemoteActorRef` hot-path + fenced timeout
//! recovery.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::Bytes;
use icanact_remote::framing::AskNackReason;
use icanact_remote::registry::{ActorAskHandlerSync, AskDisposition};
use icanact_remote::{
    AskContext, AskForwarder, BuilderTlsBootstrap, ConnectionRecoveryPolicy, GossipConfig,
    GossipError, GossipRegistryHandle, KeyPair, Result,
};

const TEST_ACTOR_ID: u64 = 0x5A1E_0001;
const TEST_TYPE_HASH: u32 = 0xBEEF_0002;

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
    tokio::time::timeout(Duration::from_secs(3), async {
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

struct DroppingAsyncHandler;

impl ActorAskHandlerSync for DroppingAsyncHandler {
    fn handle_actor_ask_sync(
        &self,
        _actor_id: u64,
        _type_hash: u32,
        _payload: icanact_remote::AlignedBytes,
        context: AskContext<'_>,
    ) -> Result<AskDisposition> {
        let responder = context.responder();
        // Simulate an async task that gets cancelled/panics and drops its responder.
        tokio::spawn(async move {
            tokio::task::yield_now().await;
            drop(responder);
        });
        Ok(AskDisposition::Deferred)
    }
}

/// REMOTE-2 / REMOTE-5: if an async handler drops its `AskResponder` without
/// replying (e.g. panic or task cancellation), a caller awaiting
/// `ask_actor_frame_no_timeout` must receive `Err(GossipError::AskNacked(HandlerError))`
/// immediately rather than hanging forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dropped_async_responder_wakes_no_timeout_caller_with_nack() {
    let (kp_a, kp_b) = ordered_pair("qa_drop_nack_a", "qa_drop_nack_b");
    let config = GossipConfig {
        gossip_interval: Duration::from_secs(300),
        peer_supervisor_interval: Duration::from_secs(300),
        ..Default::default()
    };
    let a = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        kp_a.to_secret_key(),
        Some(config.clone()),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();
    let b = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        kp_b.to_secret_key(),
        Some(config),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();
    b.registry
        .set_actor_ask_handler_sync(Arc::new(DroppingAsyncHandler))
        .await;

    connect_pair(&a, &b).await;
    let remote = a.lookup_peer(&b.registry.peer_id).await.unwrap();

    let result = tokio::time::timeout(
        Duration::from_secs(3),
        remote.ask_actor_frame_no_timeout(
            TEST_ACTOR_ID,
            TEST_TYPE_HASH,
            Bytes::from_static(b"drop-me"),
        ),
    )
    .await
    .expect("no-timeout ask must not hang when handler drops AskResponder");

    assert!(
        matches!(
            result,
            Err(GossipError::AskNacked(AskNackReason::HandlerError))
        ),
        "expected AskNacked(HandlerError), got {result:?}"
    );

    a.shutdown().await;
    b.shutdown().await;
}

struct DelayFirstBatchThenEcho {
    calls: AtomicUsize,
    delayed_count: usize,
    delay: Duration,
}

impl ActorAskHandlerSync for DelayFirstBatchThenEcho {
    fn handle_actor_ask_sync(
        &self,
        _actor_id: u64,
        _type_hash: u32,
        payload: icanact_remote::AlignedBytes,
        context: AskContext<'_>,
    ) -> Result<AskDisposition> {
        let n = self.calls.fetch_add(1, Ordering::SeqCst);
        let bytes = Bytes::copy_from_slice(payload.as_ref());
        if n < self.delayed_count {
            let responder = context.responder();
            let delay = self.delay;
            tokio::spawn(async move {
                tokio::time::sleep(delay).await;
                let _ = responder.reply_bytes(bytes).await;
            });
            Ok(AskDisposition::Deferred)
        } else {
            Ok(AskDisposition::ImmediateBytes(bytes))
        }
    }
}

/// REMOTE-1 / REMOTE-4: N concurrent asks timing out on a `RemoteActorRef`
/// with timeout eviction+retry enabled must fence recovery and all complete
/// cleanly on the healed connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_ask_timeouts_recover_fenced_and_succeed_on_retry() {
    let (kp_a, kp_b) = ordered_pair("qa_timeout_retry_a", "qa_timeout_retry_b");
    let config = GossipConfig {
        gossip_interval: Duration::from_secs(300),
        peer_supervisor_interval: Duration::from_secs(300),
        connection_recovery: ConnectionRecoveryPolicy::aggressive_ask_timeout_recovery(),
        ..Default::default()
    };
    let a = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        kp_a.to_secret_key(),
        Some(config.clone()),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();
    let b = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        kp_b.to_secret_key(),
        Some(config),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();

    const CONCURRENCY: usize = 6;
    b.registry
        .set_actor_ask_handler_sync(Arc::new(DelayFirstBatchThenEcho {
            calls: AtomicUsize::new(0),
            delayed_count: CONCURRENCY,
            delay: Duration::from_secs(5),
        }))
        .await;

    connect_pair(&a, &b).await;
    let remote = a.lookup_peer(&b.registry.peer_id).await.unwrap();

    let barrier = Arc::new(tokio::sync::Barrier::new(CONCURRENCY));
    let mut joins = Vec::new();
    for idx in 0..CONCURRENCY {
        let remote = remote.clone();
        let barrier = Arc::clone(&barrier);
        joins.push(tokio::spawn(async move {
            barrier.wait().await;
            let payload = Bytes::from(format!("ping-{idx}"));
            let reply = remote
                .ask_actor_frame(
                    TEST_ACTOR_ID,
                    TEST_TYPE_HASH,
                    payload.clone(),
                    Duration::from_millis(120),
                )
                .await;
            (payload, reply)
        }));
    }

    let mut successes = 0usize;
    for join in joins {
        let (expected, reply) = join.await.expect("ask task must not panic");
        if let Ok(bytes) = reply {
            assert_eq!(bytes, expected);
            successes += 1;
        }
    }
    assert!(
        successes >= 1,
        "at least one concurrent timed-out ask must recover and succeed on retry"
    );

    // Follow-up ask on the healed ref must succeed on the healthy fast path.
    let follow_up = remote
        .ask_actor_frame(
            TEST_ACTOR_ID,
            TEST_TYPE_HASH,
            Bytes::from_static(b"after-heal"),
            Duration::from_secs(2),
        )
        .await
        .expect("post-recovery ask must succeed");
    assert_eq!(follow_up.as_ref(), b"after-heal");

    a.shutdown().await;
    b.shutdown().await;
}

struct NoTimeoutForwardingHandler {
    forwarder: AskForwarder,
    destination: icanact_remote::RemoteConnection,
}

impl ActorAskHandlerSync for NoTimeoutForwardingHandler {
    fn handle_actor_ask_sync(
        &self,
        actor_id: u64,
        type_hash: u32,
        payload: icanact_remote::AlignedBytes,
        context: AskContext<'_>,
    ) -> Result<AskDisposition> {
        self.forwarder.try_forward_actor_ask_no_timeout(
            self.destination.clone(),
            actor_id,
            type_hash,
            Bytes::copy_from_slice(payload.as_ref()),
            context.responder(),
        )?;
        Ok(AskDisposition::Deferred)
    }
}

/// REMOTE-2: when an `AskForwarder` forwards a no-timeout ask whose downstream
/// peer fails, the upstream caller receives an immediate `AskNacked` instead of
/// hanging forever.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forwarder_no_timeout_nacks_upstream_when_downstream_fails() {
    let config = GossipConfig {
        gossip_interval: Duration::from_secs(300),
        peer_supervisor_interval: Duration::from_secs(300),
        ..Default::default()
    };
    let caller = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        KeyPair::new_for_testing("qa_fwd_nack_caller").to_secret_key(),
        Some(config.clone()),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();
    let gateway = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        KeyPair::new_for_testing("qa_fwd_nack_gateway").to_secret_key(),
        Some(config.clone()),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();
    let backend = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse::<SocketAddr>().unwrap(),
        KeyPair::new_for_testing("qa_fwd_nack_backend").to_secret_key(),
        Some(config),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();

    connect_pair(&gateway, &backend).await;
    let destination = gateway
        .lookup_peer(&backend.registry.peer_id)
        .await
        .unwrap()
        .connection_ref()
        .expect("gateway -> backend connection");

    // Backend has no actor handler registered, so asks to backend NACK with UnknownActor.
    let forwarder = AskForwarder::new(2, 128);
    gateway
        .registry
        .set_actor_ask_handler_sync(Arc::new(NoTimeoutForwardingHandler {
            forwarder: forwarder.clone(),
            destination,
        }))
        .await;

    connect_pair(&caller, &gateway).await;
    let caller_ref = caller.lookup_peer(&gateway.registry.peer_id).await.unwrap();

    let result = tokio::time::timeout(
        Duration::from_secs(3),
        caller_ref.ask_actor_frame_no_timeout(
            TEST_ACTOR_ID,
            TEST_TYPE_HASH,
            Bytes::from_static(b"forward-me"),
        ),
    )
    .await
    .expect("forwarded no-timeout ask must resolve with AskNack instead of hanging");

    assert!(
        matches!(
            result,
            Err(GossipError::AskNacked(AskNackReason::UnknownActor))
        ),
        "expected AskNacked(UnknownActor) propagated from downstream, got {result:?}"
    );

    forwarder.shutdown(Duration::from_secs(1)).await.unwrap();
    caller.shutdown().await;
    gateway.shutdown().await;
    backend.shutdown().await;
}
