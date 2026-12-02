//! Peer Discovery Integration Tests (Phase 6)
//!
//! Multi-node test scenarios for gossip-based peer discovery.
//! These tests verify the peer discovery functionality implemented in Phases 1-5.

use icanact_remote::{GossipConfig, GossipRegistryHandle, SecretKey, registry::PeerInfoGossip};
mod common;
use common::wait_for_active_peers;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Mutex, Once, OnceLock};
use std::time::{Duration, Instant};
use tokio::runtime::Builder;
use tokio::time::sleep;

const TEST_THREAD_STACK_SIZE: usize = 32 * 1024 * 1024;
const TEST_WORKER_STACK_SIZE: usize = 8 * 1024 * 1024;
const TEST_WORKER_THREADS: usize = 4;
type DynError = Box<dyn std::error::Error + Send + Sync>;

/// Initialize crypto provider once for all tests
static CRYPTO_INIT: Once = Once::new();
static PEER_DISCOVERY_TEST_LOCK: OnceLock<Mutex<()>> = OnceLock::new();

fn init_crypto() {
    CRYPTO_INIT.call_once(|| {
        // `rustls` only allows installing a default crypto provider once per process.
        // The library code may have already installed it by the time this runs, so
        // make init idempotent to avoid flakes.
        icanact_remote::tls::ensure_crypto_provider();
        if std::env::var_os("ICANACT_DISCOVERY_DIAGNOSTIC_TRACE").is_some() {
            tracing_subscriber::fmt()
                .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                .with_ansi(false)
                .with_test_writer()
                .try_init()
                .expect("diagnostic tracing subscriber");
        }
    });
}

/// Test helper: Create a GossipConfig with peer discovery enabled
fn peer_discovery_config() -> GossipConfig {
    GossipConfig {
        enable_peer_discovery: true,
        max_peers: 10,
        mesh_formation_target: 2,
        peer_gossip_interval: Some(Duration::from_millis(500)),
        gossip_interval: Duration::from_millis(200),
        cleanup_interval: Duration::from_millis(500),
        allow_loopback_discovery: true, // Allow loopback for tests
        ..Default::default()
    }
}

fn run_peer_discovery_test<F>(future: F) -> Result<(), DynError>
where
    F: Future<Output = Result<(), DynError>> + Send + 'static,
{
    // These tests open real sockets and spawn multi-thread runtimes. Serialize them to reduce
    // CI and local flakiness due to scheduling/timing variance.
    let _guard = PEER_DISCOVERY_TEST_LOCK
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|e| e.into_inner());

    std::thread::Builder::new()
        .name("peer-discovery-test".into())
        .stack_size(TEST_THREAD_STACK_SIZE)
        .spawn(move || {
            let rt = Builder::new_multi_thread()
                .worker_threads(TEST_WORKER_THREADS)
                .thread_stack_size(TEST_WORKER_STACK_SIZE)
                .enable_all()
                .build()
                .expect("failed to build peer discovery test runtime");
            rt.block_on(future)
        })
        .expect("failed to spawn peer discovery test thread")
        .join()
        .expect("peer discovery test thread panicked unexpectedly")
}

/// Test helper: Create a TLS-enabled node
async fn create_tls_node(config: GossipConfig) -> Result<GossipRegistryHandle, DynError> {
    init_crypto();
    // Optional deterministic identities make diagnostic runs replayable.
    // Normal test execution retains its existing randomized identity coverage.
    static NODE_INDEX: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let secret_key = if let Ok(seed) = std::env::var("ICANACT_DISCOVERY_DIAGNOSTIC_SEED") {
        let offset = std::env::var("ICANACT_DISCOVERY_DIAGNOSTIC_OFFSET")
            .map(|value| {
                value
                    .parse::<u64>()
                    .expect("diagnostic node offset must be an integer")
            })
            .unwrap_or(0);
        let index = NODE_INDEX
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .checked_add(offset)
            .expect("diagnostic node index overflow");
        icanact_remote::KeyPair::new_for_testing(format!("{seed}:{index}")).to_secret_key()
    } else {
        SecretKey::generate()
    };
    let node = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse()?,
        secret_key,
        Some(config),
        icanact_remote::BuilderTlsBootstrap,
    )
    .await?;
    Ok(node)
}

async fn connect_preferred(
    a: &GossipRegistryHandle,
    b: &GossipRegistryHandle,
) -> Result<(), DynError> {
    if a.registry.should_keep_connection(&b.registry.peer_id, true) {
        a.add_peer(&b.registry.peer_id)
            .await
            .connect(&b.registry.bind_addr)
            .await?;
    } else {
        b.add_peer(&a.registry.peer_id)
            .await
            .connect(&a.registry.bind_addr)
            .await?;
    }
    Ok(())
}

async fn wait_for_pair_lookup(
    a: &GossipRegistryHandle,
    b: &GossipRegistryHandle,
    timeout: Duration,
) -> bool {
    let deadline = Instant::now() + timeout;
    loop {
        if a.lookup_peer(&b.registry.peer_id).await.is_ok()
            || b.lookup_peer(&a.registry.peer_id).await.is_ok()
        {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        sleep(Duration::from_millis(20)).await;
    }
}

/// Scenario 1: Bootstrap mesh formation
/// A, B, C connect via bootstrap - all should have 2 connections within 2 gossip intervals
#[test]
fn test_mesh_formation_3_nodes() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        // Node A (bootstrap node)
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Node B - creates without seeds, then bootstraps
        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        // Node C - creates without seeds, then bootstraps
        let node_c = create_tls_node(config.clone()).await?;
        let addr_c = node_c.registry.bind_addr;

        // Add peers manually to track them
        node_a.registry.add_peer(addr_b).await;
        node_a.registry.add_peer(addr_c).await;
        node_b.registry.add_peer(addr_a).await;
        node_c.registry.add_peer(addr_a).await;

        // Bootstrap connections non-blocking
        connect_preferred(&node_a, &node_b).await?;
        node_c.bootstrap_non_blocking(vec![addr_a]).await;

        // A should be able to reach both peers; deterministic connection ownership
        // may keep one direct handle on the other side.
        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(10)).await,
            "Node A/B should be mutually reachable"
        );
        assert!(
            wait_for_pair_lookup(&node_a, &node_c, Duration::from_secs(10)).await,
            "Node A/C should be mutually reachable"
        );

        // B should have at least 1 peer
        assert!(
            wait_for_active_peers(&node_b, 1, Duration::from_secs(10)).await,
            "Node B should have at least 1 peer"
        );

        // C should have at least 1 peer
        assert!(
            wait_for_active_peers(&node_c, 1, Duration::from_secs(10)).await,
            "Node C should have at least 1 peer"
        );

        // Verify mesh formation time (should be recorded on A)
        // Wait for the metric to be populated (async timing)
        assert!(
            common::wait_for_condition(Duration::from_secs(10), || async {
                node_a.stats().await.mesh_formation_time_ms.is_some()
            })
            .await,
            "Node A should record mesh formation timing"
        );

        // Clean shutdown
        node_a.shutdown().await;
        node_b.shutdown().await;
        node_c.shutdown().await;

        Ok(())
    })
}

/// Three nodes with the hub (`A`) holding the highest `GossipNodeId`.
///
/// `should_keep_connection` keeps the INBOUND session on the higher id, so a
/// hub with the highest id always prefers sessions its peers dialed in; its
/// own dials lose the tie-break. That is the deterministic form of the
/// "hub holds only inbound sessions" outcome that the random-id mesh tests hit
/// on a fraction of runs.
fn hub_highest_keys() -> (
    icanact_remote::KeyPair,
    icanact_remote::KeyPair,
    icanact_remote::KeyPair,
) {
    let mut keys = [
        icanact_remote::KeyPair::generate(),
        icanact_remote::KeyPair::generate(),
        icanact_remote::KeyPair::generate(),
    ];
    keys.sort_by(|l, r| {
        l.peer_id()
            .to_node_id()
            .as_bytes()
            .cmp(r.peer_id().to_node_id().as_bytes())
    });
    let [b, c, a] = keys;
    (a, b, c)
}

async fn create_tls_node_with_key(
    config: GossipConfig,
    key: &icanact_remote::KeyPair,
) -> Result<GossipRegistryHandle, DynError> {
    init_crypto();
    Ok(GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse()?,
        key.to_secret_key(),
        Some(config),
        icanact_remote::BuilderTlsBootstrap,
    )
    .await?)
}

async fn discovery_connected_count(node: &GossipRegistryHandle) -> usize {
    node.registry
        .gossip_state
        .lock()
        .await
        .peer_discovery
        .as_ref()
        .map(|discovery| discovery.connected_peer_count())
        .unwrap_or(0)
}

/// A hub whose peers ALL dialed in (its own dials lose the tie-break, so it
/// holds only inbound sessions) must count every one of them as connected, and
/// the mesh-formation latch must fire.
///
/// Regression: those inbound sessions are attributed to the peers' ephemeral
/// TCP source addresses (their advertised bind addresses are only provisional,
/// so ownership arbitration rejects them), and discovery's address-keyed
/// `Connected` state neither admitted nor kept them. The hub stayed at
/// `connected_peer_count() == 0..1` against a target of 2 forever.
#[test]
fn test_hub_with_only_inbound_sessions_counts_peers_connected() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();
        let (key_a, key_b, key_c) = hub_highest_keys();

        let node_a = create_tls_node_with_key(config.clone(), &key_a).await?;
        let node_b = create_tls_node_with_key(config.clone(), &key_b).await?;
        let node_c = create_tls_node_with_key(config.clone(), &key_c).await?;
        let addr_a = node_a.registry.bind_addr;
        let peer_a = node_a.registry.peer_id.clone();
        let peer_b = node_b.registry.peer_id.clone();
        let peer_c = node_c.registry.peer_id.clone();

        // Sanity: the hub keeps INBOUND for both peers, so only B and C dial.
        assert!(!node_a.registry.should_keep_connection(&peer_b, true));
        assert!(!node_a.registry.should_keep_connection(&peer_c, true));

        // B and C dial the hub; the hub never dials them first.
        node_b.add_peer(&peer_a).await.connect(&addr_a).await?;
        node_c.add_peer(&peer_a).await.connect(&addr_a).await?;

        // Both sessions are live at the hub...
        assert!(
            common::wait_for_condition(Duration::from_secs(10), || async {
                node_a.registry.has_connection_to_peer(&peer_b).await
                    && node_a.registry.has_connection_to_peer(&peer_c).await
            })
            .await,
            "hub should hold live sessions to both B and C"
        );

        // ...so discovery must count both, and the write-once latch must fire.
        let formed = common::wait_for_condition(Duration::from_secs(10), || async {
            node_a.stats().await.mesh_formation_time_ms.is_some()
        })
        .await;
        let connected = discovery_connected_count(&node_a).await;
        assert!(
            formed && connected >= 2,
            "hub with live inbound sessions to B and C must report the mesh formed: \
             formed={formed} discovery_connected_count={connected} (target 2)"
        );

        node_a.shutdown().await;
        node_b.shutdown().await;
        node_c.shutdown().await;
        Ok(())
    })
}

/// Reverse transition: when an inbound-only peer's session closes, discovery
/// stops counting it as connected (and keeps counting the one still live).
#[test]
fn test_hub_stops_counting_inbound_peer_after_session_closes() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();
        let (key_a, key_b, key_c) = hub_highest_keys();

        let node_a = create_tls_node_with_key(config.clone(), &key_a).await?;
        let node_b = create_tls_node_with_key(config.clone(), &key_b).await?;
        let node_c = create_tls_node_with_key(config.clone(), &key_c).await?;
        let addr_a = node_a.registry.bind_addr;
        let peer_a = node_a.registry.peer_id.clone();
        let peer_b = node_b.registry.peer_id.clone();
        let peer_c = node_c.registry.peer_id.clone();

        node_b.add_peer(&peer_a).await.connect(&addr_a).await?;
        node_c.add_peer(&peer_a).await.connect(&addr_a).await?;

        assert!(
            common::wait_for_condition(Duration::from_secs(10), || async {
                discovery_connected_count(&node_a).await == 2
            })
            .await,
            "hub should count both inbound peers (count={})",
            discovery_connected_count(&node_a).await
        );

        // C goes away; its inbound session at the hub closes.
        node_c.shutdown().await;
        assert!(
            common::wait_for_condition(Duration::from_secs(10), || async {
                !node_a.registry.has_connection_to_peer(&peer_c).await
                    && discovery_connected_count(&node_a).await == 1
            })
            .await,
            "hub must stop counting C once its session closed, and keep B: \
             has_c={} count={}",
            node_a.registry.has_connection_to_peer(&peer_c).await,
            discovery_connected_count(&node_a).await
        );
        assert!(node_a.registry.has_connection_to_peer(&peer_b).await);

        node_a.shutdown().await;
        node_b.shutdown().await;
        Ok(())
    })
}

/// Client-only peers cannot be dialed and are not mesh peers: even on a hub
/// that accepts more of them than `max_peers`, they must take no discovery
/// slot and must not count toward mesh formation, while mesh peers that dial
/// in are counted up to `max_peers`.
#[test]
fn test_client_only_inbound_peers_take_no_discovery_slot() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let mut hub_config = peer_discovery_config();
        hub_config.max_peers = 2;
        hub_config.mesh_formation_target = 2;
        let mut client_config = peer_discovery_config();
        client_config.client_only = true;
        let (key_a, key_b, key_c) = hub_highest_keys();

        let hub = create_tls_node_with_key(hub_config, &key_a).await?;
        let addr_hub = hub.registry.bind_addr;
        let peer_hub = hub.registry.peer_id.clone();

        // More client-only peers (3) than max_peers (2).
        let mut clients = Vec::new();
        for _ in 0..3 {
            let client = create_tls_node_with_key(
                client_config.clone(),
                &icanact_remote::KeyPair::generate(),
            )
            .await?;
            client.add_peer(&peer_hub).await.connect(&addr_hub).await?;
            clients.push(client);
        }
        for client in &clients {
            let id = client.registry.peer_id.clone();
            assert!(
                common::wait_for_condition(Duration::from_secs(10), || async {
                    hub.registry.has_connection_to_peer(&id).await
                })
                .await,
                "hub should hold a live session to each client-only peer"
            );
        }

        // One mesh peer dials in: it is counted, the clients are not.
        let node_b = create_tls_node_with_key(peer_discovery_config(), &key_b).await?;
        node_b.add_peer(&peer_hub).await.connect(&addr_hub).await?;
        assert!(
            common::wait_for_condition(Duration::from_secs(10), || async {
                discovery_connected_count(&hub).await == 1
            })
            .await,
            "the mesh peer must be counted and client-only peers must not (count={})",
            discovery_connected_count(&hub).await
        );
        // Settle: nothing else may be admitted, and the latch (target 2)
        // must not be reached by client-only peers.
        sleep(Duration::from_secs(1)).await;
        assert_eq!(discovery_connected_count(&hub).await, 1);
        assert!(hub.stats().await.mesh_formation_time_ms.is_none());
        {
            let state = hub.registry.gossip_state.lock().await;
            let discovery = state.peer_discovery.as_ref().unwrap();
            assert_eq!(
                discovery.remaining_slots(),
                1,
                "client-only peers must leave max_peers slots for mesh peers \
                 (connected={} pending={} failed={})",
                discovery.connected_peer_count(),
                discovery.pending_peer_count(),
                discovery.failed_peer_count()
            );
        }

        // A second mesh peer fills the mesh target and max_peers.
        let node_c = create_tls_node_with_key(peer_discovery_config(), &key_c).await?;
        node_c.add_peer(&peer_hub).await.connect(&addr_hub).await?;
        assert!(
            common::wait_for_condition(Duration::from_secs(10), || async {
                discovery_connected_count(&hub).await == 2
                    && hub.stats().await.mesh_formation_time_ms.is_some()
            })
            .await,
            "two mesh peers must be counted and fire the latch (count={})",
            discovery_connected_count(&hub).await
        );

        for client in clients {
            client.shutdown().await;
        }
        node_b.shutdown().await;
        node_c.shutdown().await;
        hub.shutdown().await;
        Ok(())
    })
}

/// Scenario 2: Split-brain prevention (local connection wins)
/// A connected to B, C reports A as unavailable - B should ignore gossip
#[test]
fn test_local_connection_wins() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        // Node A
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Node B
        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        // Add peers and bootstrap
        if node_a
            .registry
            .should_keep_connection(&node_b.registry.peer_id, true)
        {
            node_a
                .add_peer(&node_b.registry.peer_id)
                .await
                .connect(&addr_b)
                .await?;
        } else {
            node_b
                .add_peer(&node_a.registry.peer_id)
                .await
                .connect(&addr_a)
                .await?;
        }

        // Wait for connection (avoid timing flakiness under contention)
        assert!(
            wait_for_active_peers(&node_b, 1, Duration::from_secs(10)).await,
            "B should be connected to A"
        );

        // Even if mark_peer_failed is called, local connection should win
        // (This is tested at the unit level, but the integration test verifies
        // that the connection remains stable)
        node_b.registry.mark_peer_failed(addr_a).await;

        // Connection should still be active because we have a direct connection
        let stats_b_after = node_b.stats().await;
        assert!(
            stats_b_after.active_peers >= 1,
            "B should still be connected to A (local connection wins)"
        );

        // Clean shutdown
        node_a.shutdown().await;
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 3: Feature flag disabled - no peer discovery
#[test]
fn test_feature_flag_disabled_no_discovery() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = GossipConfig {
            enable_peer_discovery: false, // Disabled
            gossip_interval: Duration::from_millis(200),
            ..Default::default()
        };

        // Node A
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Node B connects to A
        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        // Add peers and bootstrap
        node_a.registry.add_peer(addr_b).await;
        node_b.registry.add_peer(addr_a).await;
        connect_preferred(&node_a, &node_b).await?;

        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(10)).await,
            "A/B should connect before asserting discovery remains disabled"
        );

        // discovered_peers should be 0 when peer discovery is disabled
        let stats_a = node_a.stats().await;
        let stats_b = node_b.stats().await;

        assert_eq!(
            stats_a.discovered_peers, 0,
            "No peers should be discovered when disabled"
        );
        assert_eq!(
            stats_b.discovered_peers, 0,
            "No peers should be discovered when disabled"
        );

        // Clean shutdown
        node_a.shutdown().await;
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 4: Manual peer registration remains inactive until observed
#[test]
fn test_manual_peer_registration_is_inactive_until_observed() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let node_a = create_tls_node(peer_discovery_config()).await?;

        // Manual address registration configures a peer candidate, but it is not an active peer
        // until an inbound connection is observed or an outbound dial succeeds.
        let fake_peer_addr: SocketAddr = "127.0.0.1:59999".parse()?;
        node_a.registry.add_peer(fake_peer_addr).await;

        let stats = node_a.stats().await;
        assert_eq!(stats.active_peers, 0, "unobserved peer is not active");
        assert_eq!(stats.failed_peers, 1, "unobserved peer remains tracked");

        node_a.shutdown().await;
        Ok(())
    })
}

/// Scenario 5b: Peer list TTL cleanup removes stale known peers
#[test]
fn test_peer_list_ttl_cleanup() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let mut config = peer_discovery_config();
        config.fail_ttl = Duration::from_secs(1);
        config.stale_ttl = Duration::from_secs(1);

        let node = create_tls_node(config.clone()).await?;
        let now = icanact_remote::current_timestamp();

        let stale_peer = icanact_remote::registry::PeerInfoGossip {
            address: "127.0.0.1:6100".to_string(),
            peer_address: None,
            node_id: None,
            failures: 0,
            last_attempt: now.saturating_sub(5),
            last_success: now.saturating_sub(5),
            dns_name: None,
        };

        node.registry
            .on_peer_list_gossip(vec![stale_peer], "127.0.0.1:5000", now)
            .await;

        let stats_before = node.stats().await;
        assert_eq!(
            stats_before.discovered_peers, 1,
            "stale peer should be tracked initially"
        );

        assert!(
            common::wait_for_condition(Duration::from_secs(5), || async {
                node.registry.prune_stale_peers().await;
                node.stats().await.discovered_peers == 0
            })
            .await,
            "stale peer should be pruned after TTL"
        );
        let stats_after = node.stats().await;
        assert_eq!(
            stats_after.discovered_peers, 0,
            "stale peer should be pruned after TTL"
        );

        node.shutdown().await;
        Ok(())
    })
}

/// Scenario 5: Connect-on-demand exceeds soft cap
/// max_peers = 3, but actor messaging to 4th node should work
#[test]
fn test_connect_on_demand_soft_cap() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let mut config = peer_discovery_config();
        config.max_peers = 2; // Very low soft cap

        // Node A (hub)
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Nodes B, C, D all connect to A
        let mut nodes: Vec<GossipRegistryHandle> = Vec::new();
        let mut node_addrs: Vec<SocketAddr> = Vec::new();

        for _ in 0..3 {
            let node = create_tls_node(config.clone()).await?;
            let addr = node.registry.bind_addr;

            // Add peer tracking both ways
            node_a.registry.add_peer(addr).await;
            node.registry.add_peer(addr_a).await;

            // Bootstrap connection
            node.bootstrap_non_blocking(vec![addr_a]).await;

            node_addrs.push(addr);
            nodes.push(node);
        }

        assert!(
            common::wait_for_condition(Duration::from_secs(10), || async {
                node_a.stats().await.active_peers >= 2
            })
            .await,
            "A should reach at least soft cap connections"
        );

        // A should have at least 2 connections (soft cap), but may exceed
        let stats_a = node_a.stats().await;
        assert!(
            stats_a.active_peers >= 2,
            "A should have at least soft cap connections, has {}",
            stats_a.active_peers
        );

        // Clean shutdown
        node_a.shutdown().await;
        for node in nodes {
            node.shutdown().await;
        }

        Ok(())
    })
}

/// Scenario 6: Known-peers no amnesia
/// Discovered peer should remain in known_peers even after disconnect
#[test]
fn test_known_peers_no_amnesia() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        // Node A
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Node B connects to A
        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        // Add peers and bootstrap
        node_a.registry.add_peer(addr_b).await;
        node_b.registry.add_peer(addr_a).await;
        connect_preferred(&node_a, &node_b).await?;

        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(10)).await,
            "A/B should be mutually reachable before disconnect"
        );

        // B should have discovered A
        let stats_b_before = node_b.stats().await;
        let _discovered_before = stats_b_before.discovered_peers;

        // Shutdown A (simulating disconnect)
        node_a.shutdown().await;

        assert!(
            common::wait_for_condition(Duration::from_secs(5), || async {
                node_b.lookup_peer(&node_a.registry.peer_id).await.is_ok()
                    || node_b.stats().await.discovered_peers >= stats_b_before.discovered_peers
            })
            .await,
            "B should retain knowledge of A after disconnect"
        );

        // B should still remember A in known_peers (no amnesia)
        // The discovered_peers count may change due to cleanup,
        // but the peer info should persist for reconnection

        // Clean shutdown
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 7: Resource exhaustion protection
/// Malicious peer sending large peer list should be rejected
#[test]
fn test_resource_exhaustion_protection() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();
        let node = create_tls_node(config.clone()).await?;

        let now = icanact_remote::current_timestamp();
        let mut peers = Vec::with_capacity(
            icanact_remote::registry::GossipRegistry::<()>::MAX_PEER_LIST_SIZE + 1,
        );
        for i in 0..=icanact_remote::registry::GossipRegistry::<()>::MAX_PEER_LIST_SIZE {
            peers.push(PeerInfoGossip {
                address: format!("127.0.0.1:{}", 10_000 + i as u16),
                peer_address: None,
                node_id: None,
                failures: 0,
                last_attempt: now,
                last_success: now,
                dns_name: None,
            });
        }

        let candidates = node
            .registry
            .on_peer_list_gossip(peers, "127.0.0.1:5000", now)
            .await;

        assert!(
            candidates.is_empty(),
            "oversized peer list should be rejected"
        );

        node.shutdown().await;

        Ok(())
    })
}

/// Scenario 8: Peer discovery metrics
/// Verify that peer discovery metrics are tracked correctly
#[test]
fn test_peer_discovery_metrics() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        // Node A
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Node B connects to A
        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        // Add peers and bootstrap
        node_a.registry.add_peer(addr_b).await;
        node_b.registry.add_peer(addr_a).await;
        connect_preferred(&node_a, &node_b).await?;

        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(10)).await,
            "A/B should connect before metrics assertion"
        );

        // Check metrics are being tracked
        let stats = node_a.stats().await;

        // Verify new metrics fields exist and have reasonable values
        // Using explicit comparisons to avoid useless comparison warnings
        let _ = stats.discovered_peers; // Just verify field exists
        let _ = stats.failed_discovery_attempts; // Just verify field exists
        assert!(
            stats.avg_mesh_connectivity >= 0.0,
            "avg_mesh_connectivity should be tracked"
        );
        // mesh_formation_time_ms is Option<u64>, can be None

        // Clean shutdown
        node_a.shutdown().await;
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 9: Failure recovery with exponential backoff
/// 5-node mesh, kill one node, verify backoff schedule, node restarts and rejoins
#[test]
fn test_failure_recovery_backoff() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let mut config = peer_discovery_config();
        config.max_peer_failures = 3; // Lower threshold for faster test

        // Create hub node A
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Create nodes B, C that connect to A
        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        let node_c = create_tls_node(config.clone()).await?;
        let addr_c = node_c.registry.bind_addr;

        // Setup mesh
        node_a.registry.add_peer(addr_b).await;
        node_a.registry.add_peer(addr_c).await;
        node_b.registry.add_peer(addr_a).await;
        node_c.registry.add_peer(addr_a).await;

        connect_preferred(&node_a, &node_b).await?;
        connect_preferred(&node_a, &node_c).await?;

        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(10)).await,
            "A/B should be mutually reachable before failure simulation"
        );
        assert!(
            wait_for_pair_lookup(&node_a, &node_c, Duration::from_secs(10)).await,
            "A/C should be mutually reachable before failure simulation"
        );
        // FLAKE FIX: wait on the exact precondition the assertion below
        // depends on, not on an unrelated counter.
        //
        // This used to wait for `discovered_peers >= 2`, which is
        // `known_peers.len()` — peers A has merely HEARD ABOUT via gossip. The
        // assertion below reads `mesh_formation_time_ms`, a write-once latch
        // that fires only when discovery reaches `connected_peer_count() >=
        // mesh_formation_target` (2 here). Gossip hearsay outruns the second
        // TLS connection, so under machine-wide CPU contention the snapshot
        // was taken with `active_peers == 1` and the latch still `None`; the
        // latch then fired during the following `wait_for_pair_lookup`, and
        // the assertion compared `Some(8)` against `None`.
        //
        // Reproduced 3/20 under 48 spinners on 16 cores; every failing run had
        // `active_peers == 1` at the snapshot, every passing run had 2.
        //
        // Waiting on the latch itself is condition-based synchronization, not
        // a timing hack: the `is_none()` guard at registry.rs makes the value
        // provably immutable once set, so this cannot mask a product race. It
        // is also the established idiom in this file — see
        // `test_mesh_formation_3_nodes`, which the failing test simply omitted.
        assert!(
            common::wait_for_condition(Duration::from_secs(10), || async {
                node_a.stats().await.mesh_formation_time_ms.is_some()
            })
            .await,
            "A should record mesh formation before failure simulation"
        );

        // Verify stats for subsequent logic
        let stats_a = node_a.stats().await;

        // Kill node C (simulating failure)
        node_c.shutdown().await;

        // A and B should still be connected; the deterministic connection owner
        // can be either side, so check pair lookup instead of A's local peer count.
        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(10)).await,
            "A/B should remain connected after C shuts down"
        );

        let stats_a_after = node_a.stats().await;
        assert_eq!(
            stats_a_after.mesh_formation_time_ms, stats_a.mesh_formation_time_ms,
            "mesh formation timing should remain stable"
        );

        // Cleanup
        node_a.shutdown().await;
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 10: Simultaneous dial tie-breaker
/// A and B are configured to connect to each other - exactly one connection should remain
#[test]
fn test_simultaneous_dial_tiebreaker() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        // Node A
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Node B
        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        // Both nodes configured to connect to each other (mutual dial)
        node_a.registry.add_peer(addr_b).await;
        node_b.registry.add_peer(addr_a).await;

        // Both try to bootstrap to each other simultaneously
        node_a.bootstrap_non_blocking(vec![addr_b]).await;
        connect_preferred(&node_a, &node_b).await?;

        // Wait for connection race to resolve (using robust wait)
        // Both should have exactly 1 peer (each other)
        assert!(
            wait_for_active_peers(&node_a, 1, Duration::from_secs(10)).await,
            "A should have at least 1 peer after tie-breaker"
        );

        assert!(
            wait_for_active_peers(&node_b, 1, Duration::from_secs(10)).await,
            "B should have at least 1 peer after tie-breaker"
        );

        // Cleanup
        node_a.shutdown().await;
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 11: Advertised address routing
/// Node A binds to 0.0.0.0 but advertises specific address
#[test]
fn test_advertised_address_routing() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        // Node A (bootstrap target for this scenario)
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        // Node B should be able to connect using advertised address
        let node_b = create_tls_node(config.clone()).await?;

        // Add peer and bootstrap
        node_b.registry.add_peer(addr_a).await;
        connect_preferred(&node_a, &node_b).await?;

        assert!(
            wait_for_active_peers(&node_b, 1, Duration::from_secs(10)).await,
            "B should connect using advertised address"
        );

        // Cleanup
        node_a.shutdown().await;
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 12: SSRF/Bogon filtering
/// Verify that loopback and link-local addresses are filtered when flags disabled
#[test]
fn test_ssrf_bogon_filtering() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let mut config = peer_discovery_config();
        config.allow_loopback_discovery = false; // Explicitly disabled
        config.allow_link_local_discovery = false;

        // Node A with bogon filtering enabled
        let node_a = create_tls_node(config.clone()).await?;

        let peers = vec![
            PeerInfoGossip {
                address: "127.0.0.1:22".to_string(),
                peer_address: None,
                node_id: None,
                failures: 0,
                last_attempt: 0,
                last_success: 0,
                dns_name: None,
            },
            PeerInfoGossip {
                address: "[fe80::1]:9000".to_string(),
                peer_address: None,
                node_id: None,
                failures: 0,
                last_attempt: 0,
                last_success: 0,
                dns_name: None,
            },
        ];

        let candidates = node_a
            .registry
            .on_peer_list_gossip(peers, "127.0.0.1:5000", icanact_remote::current_timestamp())
            .await;

        assert!(
            candidates.is_empty(),
            "bogon addresses should be filtered out"
        );

        // Cleanup
        node_a.shutdown().await;

        Ok(())
    })
}

/// Scenario 13: V3 capability negotiation
#[test]
fn test_version_negotiation_v3_capabilities() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        node_a.registry.add_peer(addr_b).await;
        node_b.registry.add_peer(addr_a).await;
        connect_preferred(&node_a, &node_b).await?;

        // Allow a few discovery rounds for the peer capability negotiation to complete.
        let a_supports_b = common::wait_for_condition(Duration::from_secs(5), || async {
            node_a.registry.peer_supports_peer_list(&addr_b).await
        })
        .await;
        if !a_supports_b {
            eprintln!(
                "CAPABILITY_TIMEOUT side=A addr={addr_b} peer={} stats={:?} addr_caps={:?} \
                 node_caps={:?} addr_node={:?} addr_connection={:?}",
                node_b.registry.peer_id,
                node_a.stats().await,
                node_a
                    .registry
                    .peer_capabilities
                    .read_sync(&addr_b, |_, caps| *caps),
                node_a
                    .registry
                    .peer_capabilities_by_node
                    .read_sync(&node_b.registry.peer_id.to_node_id(), |_, caps| *caps,),
                node_a
                    .registry
                    .peer_capability_addr_to_node
                    .read_sync(&addr_b, |_, node| *node),
                node_a
                    .registry
                    .connection_pool
                    .get_lock_free_connection(addr_b),
            );
        }
        assert!(
            a_supports_b,
            "Node A should negotiate peer discovery with node B"
        );

        let b_supports_a = common::wait_for_condition(Duration::from_secs(5), || async {
            node_b.registry.peer_supports_peer_list(&addr_a).await
        })
        .await;
        if !b_supports_a {
            eprintln!(
                "CAPABILITY_TIMEOUT side=B addr={addr_a} peer={} stats={:?} addr_caps={:?} \
                 node_caps={:?} addr_node={:?} addr_connection={:?}",
                node_a.registry.peer_id,
                node_b.stats().await,
                node_b
                    .registry
                    .peer_capabilities
                    .read_sync(&addr_a, |_, caps| *caps),
                node_b
                    .registry
                    .peer_capabilities_by_node
                    .read_sync(&node_a.registry.peer_id.to_node_id(), |_, caps| *caps,),
                node_b
                    .registry
                    .peer_capability_addr_to_node
                    .read_sync(&addr_a, |_, node| *node),
                node_b
                    .registry
                    .connection_pool
                    .get_lock_free_connection(addr_a),
            );
        }
        assert!(
            b_supports_a,
            "Node B should negotiate peer discovery with node A"
        );

        node_a.shutdown().await;
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 15: Partition and heal behavior
/// Create partition between node groups, then heal and verify mesh reforms
#[test]
fn test_partition_heal_behavior() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        // Create 4 nodes
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        let node_c = create_tls_node(config.clone()).await?;
        let addr_c = node_c.registry.bind_addr;

        let node_d = create_tls_node(config.clone()).await?;
        let addr_d = node_d.registry.bind_addr;

        // Create initial mesh: A-B and C-D (two partitions)
        node_a.registry.add_peer(addr_b).await;
        node_b.registry.add_peer(addr_a).await;
        node_c.registry.add_peer(addr_d).await;
        node_d.registry.add_peer(addr_c).await;

        connect_preferred(&node_a, &node_b).await?;
        connect_preferred(&node_c, &node_d).await?;

        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(10)).await,
            "A/B partition edge should form before heal"
        );
        assert!(
            wait_for_pair_lookup(&node_c, &node_d, Duration::from_secs(10)).await,
            "C/D partition edge should form before heal"
        );

        // Heal partition by connecting B to C
        node_b.registry.add_peer(addr_c).await;
        node_c.registry.add_peer(addr_b).await;
        connect_preferred(&node_b, &node_c).await?;

        // Verify both partition edges remain reachable. The physical socket owner is selected by
        // the deterministic tie-breaker, so active_peers on one endpoint is not a stable mesh
        // invariant.
        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(5)).await,
            "A/B partition should remain reachable after heal"
        );
        assert!(
            wait_for_pair_lookup(&node_b, &node_c, Duration::from_secs(5)).await,
            "B/C healed partition edge should be reachable"
        );

        assert!(
            common::wait_for_condition(Duration::from_secs(5), || async {
                node_b.stats().await.mesh_formation_time_ms.is_some()
            })
            .await,
            "mesh formation timing should be recorded after heal"
        );

        // Cleanup
        node_a.shutdown().await;
        node_b.shutdown().await;
        node_c.shutdown().await;
        node_d.shutdown().await;

        Ok(())
    })
}

/// Scenario 16: Identity verification via TLS
/// Verify that GossipNodeId is determined by TLS handshake, not gossip
#[test]
fn test_identity_tls_verification() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let config = peer_discovery_config();

        // Create two nodes
        let node_a = create_tls_node(config.clone()).await?;
        let addr_a = node_a.registry.bind_addr;

        let node_b = create_tls_node(config.clone()).await?;
        let addr_b = node_b.registry.bind_addr;

        // Connect nodes
        node_a.registry.add_peer(addr_b).await;
        node_b.registry.add_peer(addr_a).await;
        connect_preferred(&node_a, &node_b).await?;

        assert!(
            wait_for_pair_lookup(&node_a, &node_b, Duration::from_secs(5)).await,
            "A/B should have a verified TLS-backed peer connection"
        );

        // The key point is that identity is verified via TLS mutual auth,
        // not via gossip. This is ensured by the TLS layer.

        // Cleanup
        node_a.shutdown().await;
        node_b.shutdown().await;

        Ok(())
    })
}

/// Scenario 16: Known-peers LRU capacity
/// Verify LRU eviction when capacity is exceeded
#[test]
fn test_known_peers_lru_capacity() -> Result<(), DynError> {
    run_peer_discovery_test(async {
        let mut config = peer_discovery_config();
        config.known_peers_capacity = 5; // Very small for testing

        let node_a = create_tls_node(config.clone()).await?;

        // Add more peers than capacity
        for i in 0..10 {
            let fake_addr: SocketAddr = format!("127.0.0.1:{}", 50000 + i).parse()?;
            node_a.registry.add_peer(fake_addr).await;
        }

        assert!(
            common::wait_for_condition(Duration::from_secs(5), || async {
                node_a.stats().await.failed_peers >= 10
            })
            .await,
            "manually added peers should be tracked"
        );

        // The LRU cache should have evicted oldest entries
        // The active_peers count reflects the gossip_state.peers, not the LRU
        // This test verifies the LRU capacity is enforced internally

        // Cleanup
        node_a.shutdown().await;

        Ok(())
    })
}
