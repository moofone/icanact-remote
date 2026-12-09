//! End-to-end TLS loopback regression tests for:
//! 1. Bug 1: `cleanup_dead_peers` reaping a dead ephemeral-port alias of a
//!    still-connected `node_id` MUST NOT remove the peer's live actors or
//!    broadcast `ActorRemoved` tombstones across the mesh.
//! 2. Bug 2: Clean service shutdown (`unregister_actor` -> `ExplicitUnregister`
//!    tombstone) followed by restart under the SAME `PeerId` MUST immediately
//!    recover across both direct peers and multi-hop relays (no 2-hour blackout).

use std::time::{Duration, Instant};

use icanact_remote::{
    BuilderTlsBootstrap, GossipConfig, GossipRegistryHandle, KeyPair, RegistrationPriority,
};
use tokio::time::sleep;

type Node = GossipRegistryHandle<BuilderTlsBootstrap>;
type DynError = Box<dyn std::error::Error + Send + Sync>;

async fn start_node(key_seed: &str, config: GossipConfig) -> Result<Node, DynError> {
    icanact_remote::tls::ensure_crypto_provider();
    let kp = KeyPair::new_for_testing(key_seed);
    let node = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse()?,
        kp.to_secret_key(),
        Some(config),
        BuilderTlsBootstrap,
    )
    .await?;
    Ok(node)
}

async fn wait_until(timeout: Duration, mut pred: impl AsyncFnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if pred().await {
            return true;
        }
        sleep(Duration::from_millis(25)).await;
    }
    false
}

/// Real 3-node TLS loopback reproduction of Bug 1:
/// `auth #1` dials `observer` outbound (so `observer` records `auth #1` under
/// its ephemeral TCP source port), registers `PUBLIC_FINDER_NAMES`, shuts down,
/// and `auth #2` restarts with the SAME persistent keypair and dials `observer`
/// from a new ephemeral port. When `observer` runs `cleanup_dead_peers` after
/// `dead_peer_timeout`, `auth #2`'s live actor MUST survive on BOTH `observer`
/// and a third node `stratum` connected to `observer` and `auth #2`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dead_ephemeral_alias_reap_preserves_live_restarted_peer_actors_in_three_node_tls_mesh()
-> Result<(), DynError> {
    const SERVICE: &str = "icemining/public-finder-names/v1";

    let observer_cfg = GossipConfig {
        dead_peer_timeout: Duration::from_millis(250),
        gossip_interval: Duration::from_millis(50),
        cleanup_interval: Duration::from_secs(3600),
        ..Default::default()
    };
    let observer = start_node("e2e-bug1-observer", observer_cfg).await?;
    let observer_bind = observer.registry.bind_addr;

    let peer_cfg = GossipConfig {
        gossip_interval: Duration::from_millis(50),
        cleanup_interval: Duration::from_secs(3600),
        ..Default::default()
    };

    // 1. Start auth #1, register SERVICE, dial observer outbound.
    let auth_1 = start_node("e2e-bug1-auth-persistent", peer_cfg.clone()).await?;
    auth_1
        .register_with_priority(
            SERVICE.to_string(),
            auth_1.registry.bind_addr,
            RegistrationPriority::Immediate,
        )
        .await?;
    auth_1.bootstrap_non_blocking(vec![observer_bind]).await;

    assert!(
        wait_until(Duration::from_secs(5), async || {
            observer.registry.lookup_actor(SERVICE).await.is_some()
        })
        .await,
        "observer must learn auth #1 service"
    );

    // 2. Shut down auth #1 and start auth #2 with the SAME persistent keypair.
    auth_1.shutdown_and_wait().await;

    let auth_2 = start_node("e2e-bug1-auth-persistent", peer_cfg.clone()).await?;
    let auth_2_bind = auth_2.registry.bind_addr;
    auth_2
        .register_with_priority(
            SERVICE.to_string(),
            auth_2_bind,
            RegistrationPriority::Immediate,
        )
        .await?;
    auth_2.bootstrap_non_blocking(vec![observer_bind]).await;

    assert!(
        wait_until(Duration::from_secs(5), async || {
            observer
                .registry
                .has_connection_to_peer(&auth_2.registry.peer_id)
                .await
                && observer.registry.lookup_actor(SERVICE).await.is_some()
        })
        .await,
        "observer must have live connection and service for auth #2 before reap"
    );

    // Wait > dead_peer_timeout so auth #1's dead ephemeral port ages past timeout.
    sleep(Duration::from_millis(450)).await;

    let auth_node_id = auth_2.registry.peer_id.to_node_id();
    let dead_aliases_before: Vec<std::net::SocketAddr> = {
        let state = observer.registry.gossip_state.lock().await;
        state
            .peers
            .iter()
            .filter(|(_, info)| {
                info.node_id == Some(auth_node_id)
                    && info.failures >= observer.registry.config.max_peer_failures
            })
            .map(|(addr, _)| *addr)
            .collect()
    };
    assert!(
        !dead_aliases_before.is_empty(),
        "test precondition: auth #1's dead ephemeral alias must exist on observer before reap"
    );

    // 3. Trigger cleanup_dead_peers on observer.
    observer.registry.cleanup_dead_peers().await;

    let loc_after_reap = observer.registry.lookup_actor(SERVICE).await.expect(
        "Bug 1: reaping dead ephemeral alias MUST NOT destroy live auth #2's actor on observer",
    );
    assert_eq!(
        loc_after_reap.address,
        auth_2_bind.to_string(),
        "Bug 1: observer must retain live auth #2's address after dead alias reap"
    );
    assert!(
        !observer
            .registry
            .actor_state
            .removed_actors
            .contains_sync(SERVICE),
        "Bug 1: reaping dead ephemeral alias MUST NOT record an ActorRemoved tombstone"
    );
    {
        let state = observer.registry.gossip_state.lock().await;
        for dead_addr in &dead_aliases_before {
            assert!(
                !state.peers.contains_key(dead_addr),
                "Bug 1: stale dead ephemeral alias {dead_addr} must be cleaned up from observer peers"
            );
        }
    }

    // 4. Boot stratum connected to BOTH auth #2 and observer — observer must NOT
    //    gossip a bogus ActorRemoved tombstone that kills SERVICE on stratum!
    let stratum = start_node("e2e-bug1-stratum", peer_cfg).await?;
    stratum
        .bootstrap_non_blocking(vec![auth_2_bind, observer_bind])
        .await;

    assert!(
        wait_until(Duration::from_secs(5), async || {
            stratum.registry.lookup_actor(SERVICE).await.is_some()
        })
        .await,
        "stratum must discover auth #2 service"
    );

    // Let several gossip rounds run between observer and stratum and confirm SERVICE stays live.
    sleep(Duration::from_millis(350)).await;
    assert_eq!(
        stratum
            .registry
            .lookup_actor(SERVICE)
            .await
            .map(|l| l.address),
        Some(auth_2_bind.to_string()),
        "Bug 1: observer must NOT poison stratum with a false ActorRemoved tombstone"
    );

    // 5. P1 #4 verification: shutting down auth #2 afterwards and reaping past
    //    dead_peer_timeout MUST still reap SERVICE on observer (proving
    //    peer_to_actors was not orphaned when auth #1's dead alias was removed).
    stratum.shutdown_and_wait().await;
    auth_2.shutdown_and_wait().await;
    assert!(
        wait_until(Duration::from_secs(5), async || {
            let state = observer.registry.gossip_state.lock().await;
            state
                .peers
                .values()
                .filter(|p| p.node_id == Some(auth_node_id))
                .all(|p| p.failures >= observer.registry.config.max_peer_failures)
                && !observer
                    .registry
                    .has_connection_to_peer(
                        &KeyPair::new_for_testing("e2e-bug1-auth-persistent").peer_id(),
                    )
                    .await
        })
        .await,
        "observer must observe auth #2 disconnect"
    );
    sleep(Duration::from_millis(350)).await;
    observer.registry.cleanup_dead_peers().await;
    assert!(
        observer.registry.lookup_actor(SERVICE).await.is_none(),
        "P1 #4: once auth #2 also shuts down, cleanup_dead_peers MUST still reap SERVICE"
    );

    observer.shutdown_and_wait().await;
    Ok(())
}

/// Real 3-node TLS loopback reproduction of Bug 2:
/// `stratum #1` registers `WORKER_ADDR_ID_REGISTRY`, propagates to `coins`
/// (direct) and `relay` (2-hop via `coins`). `stratum #1` cleanly unregisters
/// the service on shutdown (`ExplicitUnregister` tombstone propagates to both
/// `coins` and `relay`), then `stratum #2` restarts with the SAME persistent
/// `PeerId` and re-registers the service. BOTH `coins` and `relay` MUST
/// discover the restarted service within seconds (zero 2-hour blackout).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clean_shutdown_unregister_and_same_peer_id_restart_recovers_in_three_node_tls_mesh()
-> Result<(), DynError> {
    const SERVICE: &str = "icemining/worker-addr-id-registry/v1";

    let cfg = GossipConfig {
        gossip_interval: Duration::from_millis(50),
        cleanup_interval: Duration::from_secs(3600),
        ..Default::default()
    };

    let coins = start_node("e2e-bug2-coins", cfg.clone()).await?;
    let relay = start_node("e2e-bug2-relay", cfg.clone()).await?;
    let coins_bind = coins.registry.bind_addr;
    let relay_bind = relay.registry.bind_addr;

    // Topology: stratum <-> coins <-> relay (3-hop / multi-hop).
    relay.bootstrap_non_blocking(vec![coins_bind]).await;
    assert!(
        wait_until(Duration::from_secs(5), async || {
            coins
                .registry
                .has_connection_to_peer(&relay.registry.peer_id)
                .await
        })
        .await,
        "coins and relay must connect"
    );

    // 1. Start stratum #1, connect to coins, register SERVICE.
    let stratum_1 = start_node("e2e-bug2-stratum-persistent", cfg.clone()).await?;
    stratum_1.bootstrap_non_blocking(vec![coins_bind]).await;
    assert!(
        wait_until(Duration::from_secs(5), async || {
            coins
                .registry
                .has_connection_to_peer(&stratum_1.registry.peer_id)
                .await
        })
        .await,
        "stratum #1 and coins must connect"
    );
    stratum_1
        .register_with_priority(
            SERVICE.to_string(),
            stratum_1.registry.bind_addr,
            RegistrationPriority::Immediate,
        )
        .await?;

    assert!(
        wait_until(Duration::from_secs(5), async || {
            coins.registry.lookup_actor(SERVICE).await.is_some()
                && relay.registry.lookup_actor(SERVICE).await.is_some()
        })
        .await,
        "both coins and 2-hop relay must learn stratum #1 service"
    );

    // 2. Clean shutdown: unregister SERVICE first (emitting ExplicitUnregister tombstone), then shut down.
    let removed = stratum_1.unregister(SERVICE).await?;
    assert!(removed.is_some());

    assert!(
        wait_until(Duration::from_secs(5), async || {
            coins.registry.lookup_actor(SERVICE).await.is_none()
                && relay.registry.lookup_actor(SERVICE).await.is_none()
                && coins
                    .registry
                    .actor_state
                    .removed_actors
                    .contains_sync(SERVICE)
                && relay
                    .registry
                    .actor_state
                    .removed_actors
                    .contains_sync(SERVICE)
        })
        .await,
        "clean unregister must propagate ExplicitUnregister tombstones to both coins and relay"
    );

    stratum_1.shutdown_and_wait().await;

    // 3. Restart stratum #2 with the SAME persistent PeerId and re-register SERVICE.
    let stratum_2 = start_node("e2e-bug2-stratum-persistent", cfg).await?;
    let stratum_2_bind = stratum_2.registry.bind_addr;
    stratum_2
        .register_with_priority(
            SERVICE.to_string(),
            stratum_2_bind,
            RegistrationPriority::Immediate,
        )
        .await?;
    stratum_2.bootstrap_non_blocking(vec![coins_bind]).await;

    assert!(
        wait_until(Duration::from_secs(5), async || {
            coins
                .registry
                .lookup_actor(SERVICE)
                .await
                .is_some_and(|loc| loc.address == stratum_2_bind.to_string())
                && !coins
                    .registry
                    .actor_state
                    .removed_actors
                    .contains_sync(SERVICE)
        })
        .await,
        "Bug 2: coins MUST immediately accept re-registered service from cleanly restarted same-PeerId stratum at stratum_2_bind (no 2h blackout)"
    );
    assert!(
        wait_until(Duration::from_secs(5), async || {
            relay
                .registry
                .lookup_actor(SERVICE)
                .await
                .is_some_and(|loc| loc.address == stratum_2_bind.to_string())
                && !relay
                    .registry
                    .actor_state
                    .removed_actors
                    .contains_sync(SERVICE)
        })
        .await,
        "Bug 2: 2-hop relay MUST immediately accept re-registered service from cleanly restarted same-PeerId stratum at stratum_2_bind"
    );

    // 4. Subsequent clean unregister from stratum #2 must still propagate cleanly.
    stratum_2.unregister(SERVICE).await?;
    assert!(
        wait_until(Duration::from_secs(5), async || {
            coins.registry.lookup_actor(SERVICE).await.is_none()
                && relay.registry.lookup_actor(SERVICE).await.is_none()
        })
        .await,
        "subsequent unregister from restarted stratum #2 must propagate cleanly"
    );

    let _ = relay_bind;
    stratum_2.shutdown_and_wait().await;
    relay.shutdown_and_wait().await;
    coins.shutdown_and_wait().await;
    Ok(())
}
