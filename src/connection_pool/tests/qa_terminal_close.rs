//! B2a: terminal pool close is one ordering point relative to every session
//! publication (address index, peer session slot, counted-instance marker).
//!
//! Ordering is pinned with test-owned channels: the publisher parks inside a
//! lifecycle-recorder callback at a named point, the test closes the pool,
//! then releases the publisher. Timeouts are backstops only.

use super::*;
use crate::lifecycle::{TransportLifecycleEvent, TransportLifecycleRecorderGuard};
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::mpsc;

const BACKSTOP: Duration = Duration::from_secs(10);

/// Terminal close. At the pre-B2a baseline the only close API is the
/// non-terminal sweep; after the fix this is the terminal close.
fn close_pool(pool: &ConnectionPool<()>) {
    pool.close_terminal();
}

fn registry_config(key: &str) -> crate::GossipConfig {
    crate::GossipConfig {
        key_pair: Some(crate::KeyPair::new_for_testing(key)),
        ..Default::default()
    }
}

fn new_pool() -> Arc<ConnectionPool<()>> {
    Arc::new(ConnectionPool::new(16, Duration::from_secs(1)))
}

fn peer(name: &str) -> crate::PeerId {
    crate::KeyPair::new_for_testing(name).peer_id()
}

async fn identified_connection(
    addr: SocketAddr,
    direction: ConnectionDirection,
    peer: &crate::PeerId,
) -> Arc<LockFreeConnection> {
    let mut connection = make_live_connection(addr, direction).await;
    Arc::get_mut(&mut connection)
        .expect("unpublished connection is uniquely owned")
        .embedded_peer_id = Some(peer.clone());
    connection
}

/// Parks the first thread that emits an event accepted by `matches` until the
/// test releases it.
struct PublisherPark {
    entered: mpsc::Receiver<()>,
    release: mpsc::Sender<()>,
    /// Held for its `Drop`, which uninstalls the recorder; read directly only
    /// by `test-helpers` tests that layer a test-helper recorder on top.
    #[cfg_attr(not(feature = "test-helpers"), allow(dead_code))]
    recorder: TransportLifecycleRecorderGuard,
}

impl PublisherPark {
    fn install(matches: impl Fn(&TransportLifecycleEvent) -> bool + Send + Sync + 'static) -> Self {
        let (entered_tx, entered) = mpsc::channel();
        let (release, release_rx) = mpsc::channel();
        let entered_tx = Mutex::new(entered_tx);
        let release_rx = Mutex::new(release_rx);
        let fired = AtomicBool::new(false);
        let recorder = TransportLifecycleRecorderGuard::install(Arc::new(move |event| {
            if matches(&event) && !fired.swap(true, AtomicOrdering::SeqCst) {
                entered_tx.lock().unwrap().send(()).unwrap();
                release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(BACKSTOP)
                    .expect("test must release the parked publisher");
            }
        }));
        Self {
            entered,
            release,
            recorder,
        }
    }

    fn wait_until_parked(&self) {
        self.entered
            .recv_timeout(BACKSTOP)
            .expect("publisher must reach the parking point");
    }

    /// Async variant for publishers that run on the test's own runtime.
    async fn wait_until_parked_async(&self) {
        let deadline = tokio::time::Instant::now() + BACKSTOP;
        while self.entered.try_recv().is_err() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "publisher must reach the parking point"
            );
            tokio::task::yield_now().await;
        }
    }

    fn release(&self) {
        self.release.send(()).unwrap();
    }
}

fn assert_pool_empty(pool: &ConnectionPool<()>, peer: &crate::PeerId, addrs: &[SocketAddr]) {
    assert!(
        pool.peer_sessions
            .read_sync(peer, |_, session| session.current_connection())
            .flatten()
            .is_none(),
        "no current session may appear after terminal close"
    );
    assert!(
        pool.connections_by_peer
            .read_sync(peer, |_, _| ())
            .is_none(),
        "no peer index entry may appear after terminal close"
    );
    for addr in addrs {
        assert!(
            pool.connections_by_addr
                .read_sync(addr, |_, _| ())
                .is_none(),
            "no address alias for {addr} may appear after terminal close"
        );
    }
    assert!(
        pool.counted_instances.is_empty(),
        "no counted instance marker may remain after terminal close"
    );
    assert_eq!(pool.raw_connection_counter_signed(), 0);
    assert_eq!(pool.connection_count(), 0);
}

/// Inbound owner, session slot: close lands between the publisher's decision
/// and its compare-and-publish.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_session_publish_parked_before_cas_cannot_commit_after_close() {
    let pool = new_pool();
    let peer = peer("b2a-inbound-cas");
    let addr: SocketAddr = "127.0.0.1:43101".parse().unwrap();
    let connection = identified_connection(addr, ConnectionDirection::Inbound, &peer).await;
    let park = PublisherPark::install({
        let peer = peer.clone();
        move |event| matches!(event, TransportLifecycleEvent::InboundAcceptPublishAttempt { peer: p, .. } if *p == peer)
    });

    let publisher = {
        let pool = pool.clone();
        let peer = peer.clone();
        let connection = connection.clone();
        std::thread::spawn(move || {
            let published = pool.publish_inbound_or_reresolve(
                &peer,
                &connection,
                None,
                &std::sync::Weak::new(),
            );
            // A caller that ignored the rejection must still publish nothing.
            let indexed = pool.finish_indexing_accepted_connection(&peer, addr, None, &connection);
            (published, indexed)
        })
    };
    park.wait_until_parked();
    close_pool(&pool);
    park.release();
    let (published, indexed) = publisher.join().unwrap();

    assert!(
        !published,
        "publication after terminal close must be rejected"
    );
    assert!(!indexed, "indexing after terminal close must be rejected");
    assert_pool_empty(&pool, &peer, &[addr]);
}

/// Inbound owner, address aliases and counts: the session was admitted, then
/// close sweeps it, then the parked indexer is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_index_parked_before_alias_commit_cannot_commit_after_close() {
    let pool = new_pool();
    let peer = peer("b2a-inbound-index");
    let addr: SocketAddr = "127.0.0.1:43111".parse().unwrap();
    let ephemeral: SocketAddr = "127.0.0.1:43112".parse().unwrap();
    let connection = identified_connection(addr, ConnectionDirection::Inbound, &peer).await;
    assert!(pool.publish_inbound_or_reresolve(&peer, &connection, None, &std::sync::Weak::new()));
    let park = PublisherPark::install({
        let peer = peer.clone();
        move |event| matches!(event, TransportLifecycleEvent::InboundAcceptIndexAttempt { peer: p, .. } if *p == peer)
    });

    let publisher = {
        let pool = pool.clone();
        let peer = peer.clone();
        let connection = connection.clone();
        std::thread::spawn(move || {
            pool.finish_indexing_accepted_connection(&peer, addr, Some(ephemeral), &connection)
        })
    };
    park.wait_until_parked();
    close_pool(&pool);
    park.release();
    let indexed = publisher.join().unwrap();

    assert!(!indexed, "an indexer released after close must be rejected");
    assert_pool_empty(&pool, &peer, &[addr, ephemeral]);
}

/// A publisher parked inside the count-marker commit window (marker not yet
/// inserted) races the close sweep; the late marker must not survive.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn count_marker_parked_before_insert_cannot_survive_close() {
    for direction in [ConnectionDirection::Inbound, ConnectionDirection::Outbound] {
        let pool = new_pool();
        let peer = peer(&format!("b2a-count-{direction:?}"));
        let addr: SocketAddr = "127.0.0.1:43121".parse().unwrap();
        let connection = identified_connection(addr, direction, &peer).await;
        let instance_id = connection.stream_handle.as_ref().unwrap().instance_id();
        let park = PublisherPark::install(
            move |event| matches!(event, TransportLifecycleEvent::ConnectionCountMarkerAttempt { instance_id: id } if *id == instance_id),
        );

        let publisher = {
            let pool = pool.clone();
            let peer = peer.clone();
            let connection = connection.clone();
            std::thread::spawn(move || pool.add_connection_by_peer_id(peer, addr, connection))
        };
        park.wait_until_parked();
        // The session and alias are already committed; close must not wait for
        // the parked publisher (owner drop is nonblocking).
        close_pool(&pool);
        park.release();
        let _ = publisher.join().unwrap();

        assert_pool_empty(&pool, &peer, &[addr]);
    }
}

/// Reverse order: the session is fully admitted, then terminal close sweeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn admitted_session_is_removed_by_terminal_sweep() {
    for (index, direction) in [ConnectionDirection::Inbound, ConnectionDirection::Outbound]
        .into_iter()
        .enumerate()
    {
        let pool = new_pool();
        let peer = peer(&format!("b2a-admitted-{index}"));
        let addr: SocketAddr = format!("127.0.0.1:{}", 43131 + index).parse().unwrap();
        let connection = identified_connection(addr, direction, &peer).await;
        assert!(pool.add_connection_by_peer_id(peer.clone(), addr, connection.clone()));
        assert_eq!(pool.connection_count(), 1);

        close_pool(&pool);

        assert_pool_empty(&pool, &peer, &[addr]);
        assert!(
            !connection.has_live_stream(),
            "sweep must retire the session IO"
        );
    }
}

/// A retained client keeps the pool allocated, not open: every later
/// publication primitive is refused and leaves no state.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retained_pool_cannot_be_reopened_by_later_publication() {
    let pool = new_pool();
    let peer = peer("b2a-retained");
    let addr: SocketAddr = "127.0.0.1:43141".parse().unwrap();
    close_pool(&pool);

    let connection = identified_connection(addr, ConnectionDirection::Outbound, &peer).await;
    assert!(
        !pool.add_connection_by_peer_id(peer.clone(), addr, connection.clone()),
        "a closed pool must refuse admission"
    );
    assert!(!pool.publish_address_index(addr, connection.clone(), Some(&peer)));
    assert!(
        pool.compare_and_publish_peer_connection(&peer, None, connection.clone())
            .is_err()
    );
    pool.publish_current_peer_connection(&peer, connection.clone());
    assert!(!pool.count_in_new_instance(connection.stream_handle.as_ref().unwrap().instance_id()));
    assert_pool_empty(&pool, &peer, &[addr]);

    // Closing again stays closed and stays empty.
    close_pool(&pool);
    assert!(
        !pool.add_connection_by_peer_id(peer.clone(), addr, connection),
        "close is terminal, not a pause"
    );
    assert_pool_empty(&pool, &peer, &[addr]);
}

/// Outbound owner through the real finalizer: close lands in the finalizer's
/// compare-and-publish window; the finalizer must neither install the session
/// nor report success, and must leave no alias or count behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbound_finalize_parked_before_publish_cannot_commit_after_close() {
    let (local, remote) = hi_lo_keypairs("b2a-outbound-a", "b2a-outbound-b");
    let peer = remote.peer_id();
    let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
        "127.0.0.1:0".parse().unwrap(),
        crate::GossipConfig {
            key_pair: Some(local),
            ..Default::default()
        },
    ));
    let pool = registry.connection_pool.clone();
    pool.set_registry(registry.clone());
    let addr: SocketAddr = "127.0.0.1:43151".parse().unwrap();
    pool.add_addr_to_peer_id(addr, peer.clone());
    let (io, _keep) = tokio::io::duplex(4096);
    let park = PublisherPark::install({
        let peer = peer.clone();
        move |event| matches!(event, TransportLifecycleEvent::OutboundFinalizePublishAttempt { peer: p, .. } if *p == peer)
    });

    // The session-commit evidence event must never fire for this candidate.
    #[cfg(feature = "test-helpers")]
    let commits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    #[cfg(feature = "test-helpers")]
    park.recorder.install_test_helper_recorder(Arc::new({
        let commits = commits.clone();
        let peer = peer.clone();
        move |event| {
            if let crate::lifecycle::TransportTestHelperEvent::PublicationCommitted {
                peer: committed,
                ..
            } = event
                && committed == peer
            {
                commits.fetch_add(1, AtomicOrdering::SeqCst);
            }
        }
    }));

    let finalize = {
        let pool = pool.clone();
        let registry = Arc::downgrade(&registry);
        tokio::spawn(async move {
            pool.finalize_new_outbound_connection(addr, io, registry, None, addr, None)
                .await
        })
    };
    park.wait_until_parked_async().await;
    close_pool(&pool);
    park.release();
    let result = tokio::time::timeout(BACKSTOP, finalize)
        .await
        .expect("finalize must terminate")
        .expect("finalize must not panic");

    assert!(
        result.is_err(),
        "a finalizer that lost to terminal close must not report a live handle"
    );
    #[cfg(feature = "test-helpers")]
    assert_eq!(
        commits.load(AtomicOrdering::SeqCst),
        0,
        "no publication may commit once terminal close has won the ordering point"
    );
    assert_pool_empty(&pool, &peer, &[addr]);
}

/// Terminal close is wired from the registry: after `shutdown`, a retained
/// registry/pool cannot admit a session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_shutdown_closes_the_pool_for_retained_clients() {
    let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
        "127.0.0.1:0".parse().unwrap(),
        registry_config("b2a-registry-shutdown-key"),
    ));
    let pool = registry.connection_pool.clone();
    let peer = peer("b2a-registry-shutdown");
    let addr: SocketAddr = "127.0.0.1:43161".parse().unwrap();
    registry.shutdown().await;

    let connection = identified_connection(addr, ConnectionDirection::Inbound, &peer).await;
    assert!(!pool.add_connection_by_peer_id(peer.clone(), addr, connection));
    assert_pool_empty(&pool, &peer, &[addr]);
}

/// Owner drop retirement is synchronous and also terminal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn registry_drop_retirement_closes_the_pool_for_retained_clients() {
    let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
        "127.0.0.1:0".parse().unwrap(),
        registry_config("b2a-registry-drop-key"),
    ));
    let pool = registry.connection_pool.clone();
    let peer = peer("b2a-registry-drop");
    let addr: SocketAddr = "127.0.0.1:43171".parse().unwrap();
    registry.begin_drop_retirement();

    let connection = identified_connection(addr, ConnectionDirection::Inbound, &peer).await;
    assert!(!pool.add_connection_by_peer_id(peer.clone(), addr, connection));
    assert_pool_empty(&pool, &peer, &[addr]);
}
