use bytes::Bytes;
use icanact_remote::protocol::{
    MAX_GLOBAL_ACTIVE_STREAM_BYTES, MIN_V5_MULTI_CHUNK_STRIDE, StreamingState,
    global_active_stream_bytes,
};
use icanact_remote::registry::{ActorMessageHandlerSync, ActorResponse};
use icanact_remote::{
    AlignedBytes, AlignedBytesPool, BuilderTlsBootstrap, GossipConfig, GossipError,
    GossipRegistryHandle, MAX_INFLIGHT_STREAM_BYTES, MAX_STREAM_SIZE, SecretKey, StreamHeader,
};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::Duration;

const SETUP_DEADLINE: Duration = Duration::from_secs(15);

struct ControlAndDataCounter {
    data_count: Arc<AtomicUsize>,
    control_count: Arc<AtomicUsize>,
    control_actor_id: u64,
}

impl ActorMessageHandlerSync for ControlAndDataCounter {
    fn handle_actor_message_sync(
        &self,
        actor_id: u64,
        _type_hash: u32,
        _payload: AlignedBytes,
        _correlation_id: Option<u32>,
    ) -> icanact_remote::Result<Option<ActorResponse>> {
        if actor_id == self.control_actor_id {
            self.control_count.fetch_add(1, Ordering::Relaxed);
        } else {
            self.data_count.fetch_add(1, Ordering::Relaxed);
        }
        Ok(None)
    }
}

/// REMOTE-P0-1: Out-of-order chunks are rejected on ordered TCP/TLS streams,
/// and the process-wide 512 MiB active V5 stream byte budget enforces
/// `ResourceBusy` across independent connections and releases via RAII on
/// abort/drop.
#[test]
fn qa_r1_global_active_stream_budget_enforced_and_released_via_raii() {
    assert_eq!(MIN_V5_MULTI_CHUNK_STRIDE, 16 * 1024);
    assert_eq!(MAX_GLOBAL_ACTIVE_STREAM_BYTES, 512 * 1024 * 1024);

    let pool = Arc::new(AlignedBytesPool::new(4));

    // 1) Out-of-order chunk arrival is rejected.
    let mut seq_state = StreamingState::new();
    let stride = MIN_V5_MULTI_CHUNK_STRIDE;
    let total = (stride * 4) as u64;
    seq_state
        .start_stream_with_correlation(
            StreamHeader {
                stream_id: 1,
                total_size: total,
                chunk_size: 0,
                chunk_index: 0,
                type_hash: 1,
                actor_id: 1,
            },
            1,
            pool.clone(),
            None,
        )
        .expect("start sequential stream");
    let ooo_err = seq_state
        .add_chunk_with_correlation(
            StreamHeader {
                stream_id: 1,
                total_size: total,
                chunk_size: stride as u32,
                chunk_index: 3,
                type_hash: 1,
                actor_id: 1,
            },
            Bytes::from(vec![0xAB; stride]),
            None,
        )
        .expect_err("out-of-order high chunk_index must be rejected");
    assert!(
        matches!(ooo_err, GossipError::Network(ref io) if io.kind() == std::io::ErrorKind::InvalidData)
    );
    drop(seq_state);

    // 2) Fill the 512 MiB global budget across 4 independent connections
    // (each connection allows MAX_INFLIGHT_STREAM_BYTES = 128 MiB = 2 x 64 MiB;
    // thanks to C-06c incremental allocation each stream allocates only 64 KiB).
    let per_stream = MAX_STREAM_SIZE;
    let streams_per_conn = MAX_INFLIGHT_STREAM_BYTES / per_stream;
    let conns_needed = MAX_GLOBAL_ACTIVE_STREAM_BYTES / MAX_INFLIGHT_STREAM_BYTES;
    assert_eq!(
        conns_needed * streams_per_conn * per_stream,
        MAX_GLOBAL_ACTIVE_STREAM_BYTES
    );

    // Serialize and wait for any concurrent test stream reservation to release
    // so this global-budget assertion is deterministic and isolated.
    static GLOBAL_BUDGET_GUARD: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _guard = GLOBAL_BUDGET_GUARD
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    let wait_start = std::time::Instant::now();
    while global_active_stream_bytes() != 0 && wait_start.elapsed() < Duration::from_secs(5) {
        std::thread::yield_now();
    }
    let baseline = global_active_stream_bytes();
    assert_eq!(
        baseline, 0,
        "global active stream budget must be idle before deterministic budget test"
    );
    let mut states = Vec::with_capacity(conns_needed);
    let mut next_id = 1u64;
    for _ in 0..conns_needed {
        let mut st = StreamingState::new();
        for _ in 0..streams_per_conn {
            st.start_stream_with_correlation(
                StreamHeader {
                    stream_id: next_id,
                    total_size: per_stream as u64,
                    chunk_size: 0,
                    chunk_index: 0,
                    type_hash: 1,
                    actor_id: 1,
                },
                1,
                pool.clone(),
                None,
            )
            .expect("stream within global budget must be admitted");
            next_id += 1;
        }
        states.push(st);
    }
    assert_eq!(
        global_active_stream_bytes(),
        baseline + MAX_GLOBAL_ACTIVE_STREAM_BYTES
    );

    // A 5th connection trying to admit even 1 more byte must hit ResourceBusy.
    let mut overflow_state = StreamingState::new();
    let busy_err = overflow_state
        .start_stream_with_correlation(
            StreamHeader {
                stream_id: 999,
                total_size: 1,
                chunk_size: 0,
                chunk_index: 0,
                type_hash: 1,
                actor_id: 1,
            },
            1,
            pool.clone(),
            None,
        )
        .expect_err("exceeding global 512 MiB active stream budget must return ResourceBusy");
    assert!(
        matches!(busy_err, GossipError::Network(ref io) if io.kind() == std::io::ErrorKind::ResourceBusy),
        "expected ResourceBusy, got {busy_err:?}"
    );
    assert_eq!(overflow_state.active_stream_count(), 0);

    // Dropping one connection's StreamingState releases its 128 MiB via RAII.
    states.pop();
    assert_eq!(
        global_active_stream_bytes(),
        baseline + MAX_GLOBAL_ACTIVE_STREAM_BYTES - MAX_INFLIGHT_STREAM_BYTES
    );

    overflow_state
        .start_stream_with_correlation(
            StreamHeader {
                stream_id: 1000,
                total_size: per_stream as u64,
                chunk_size: 0,
                chunk_index: 0,
                type_hash: 1,
                actor_id: 1,
            },
            1,
            pool,
            None,
        )
        .expect("after RAII release, a new stream must be admitted");

    drop(overflow_state);
    drop(states);
    assert_eq!(
        global_active_stream_bytes(),
        baseline,
        "all global active stream bytes must be released via RAII"
    );
}

/// SWIM-P0-1 & REMOTE-P0-4: Over a real TLS connection, `RemoteConnection`'s
/// `try_tell_control_actor_frame` / `tell_control_actor_frame` deliver over
/// the reserved control lane even under heavy ordinary data bursts, reject
/// frames > 64 KiB without closing the link, and clean up cleanly on shutdown.
#[tokio::test(flavor = "current_thread")]
async fn qa_r1_remote_connection_control_lane_delivers_under_data_burst_and_rejects_oversize() {
    icanact_remote::tls::ensure_crypto_provider();

    let config = GossipConfig {
        gossip_interval: Duration::from_secs(3600),
        cleanup_interval: Duration::from_secs(3600),
        peer_supervisor_interval: Duration::from_secs(3600),
        peer_gossip_interval: None,
        enable_peer_discovery: false,
        connection_timeout: Duration::from_secs(2),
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

    const CONTROL_ACTOR_ID: u64 = 9001;
    let b_data = Arc::new(AtomicUsize::new(0));
    let b_ctrl = Arc::new(AtomicUsize::new(0));
    b.registry
        .set_actor_message_handler_sync(Arc::new(ControlAndDataCounter {
            data_count: b_data.clone(),
            control_count: b_ctrl.clone(),
            control_actor_id: CONTROL_ACTOR_ID,
        }))
        .await;

    a.add_peer(&b.registry.peer_id)
        .await
        .connect(&b.registry.bind_addr)
        .await
        .unwrap();

    let ab = tokio::time::timeout(SETUP_DEADLINE, async {
        loop {
            if let Some(conn) = a
                .lookup_peer(&b.registry.peer_id)
                .await
                .ok()
                .and_then(|p| p.connection_ref())
            {
                break conn;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("peer connection must become ready");

    // Oversize control frame (> 64 KiB) is rejected locally without closing connection.
    let err = ab
        .try_tell_control_actor_frame(CONTROL_ACTOR_ID, 1, Bytes::from(vec![0u8; 64 * 1024 + 1]))
        .expect_err("control frame > 64 KiB must be rejected");
    assert!(matches!(err, GossipError::MessageTooLarge { .. }));
    assert!(!ab.is_closed());

    // Saturate ordinary write_queue synchronously on current_thread.
    let bulk_payload = Bytes::from(vec![0xCCu8; 32 * 1024]);
    let mut queued_data = 0usize;
    while ab.try_tell_actor_frame(1, 1, bulk_payload.clone()).is_ok() {
        queued_data += 1;
    }
    assert!(queued_data > 0, "ordinary queue must accept data frames");
    assert!(matches!(
        ab.try_tell_actor_frame(1, 1, bulk_payload),
        Err(GossipError::WriteQueueFull)
    ));

    // Even with ordinary write_queue 100% full, try_tell_control_actor_frame
    // and tell_control_actor_frame succeed on the reserved immediate lane!
    ab.try_tell_control_actor_frame(CONTROL_ACTOR_ID, 1, Bytes::from_static(b"swim-ping"))
        .expect("try_tell_control_actor_frame must succeed while ordinary write_queue is full");
    ab.tell_control_actor_frame(CONTROL_ACTOR_ID, 1, Bytes::from_static(b"swim-ack"))
        .await
        .expect("tell_control_actor_frame must succeed while ordinary write_queue is full");

    tokio::time::timeout(SETUP_DEADLINE, async {
        while b_ctrl.load(Ordering::Relaxed) < 2 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("control frames must be delivered promptly despite saturated ordinary queue");

    a.shutdown_and_wait().await;
    b.shutdown_and_wait().await;
}
