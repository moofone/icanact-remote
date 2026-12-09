//! End-to-end regression tests for P1-1:
//! - A restarted peer with the same `PeerId` (new `remote_boot_id`) must cleanly
//!   evict a half-open / unresponsive incumbent TCP connection instead of being
//!   permanently rejected as `duplicate_peer_identity_rejected`.
//! - A genuinely live duplicate simultaneous process sharing the same `PeerId`
//!   must STILL be rejected once the incumbent responds to the liveness probe.

mod common;

use common::{DynError, TlsHandle, wait_for_condition};
use icanact_remote::{
    GossipConfig, GossipRegistryHandle, RegistrationPriority, RemoteActorLocation, SecretKey,
};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn fast_config() -> GossipConfig {
    GossipConfig {
        gossip_interval: Duration::from_millis(150),
        cleanup_interval: Duration::from_millis(300),
        peer_retry_interval: Duration::from_millis(100),
        peer_supervisor_interval: Duration::from_millis(150),
        connection_timeout: Duration::from_secs(2),
        response_timeout: Duration::from_secs(2),
        ..Default::default()
    }
}

async fn start_node(key: SecretKey, config: GossipConfig) -> TlsHandle {
    icanact_remote::tls::ensure_crypto_provider();
    GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        key,
        Some(config),
        icanact_remote::BuilderTlsBootstrap,
    )
    .await
    .expect("node starts")
}

/// A local TCP proxy that forwards bytes normally until `blackhole` is flipped
/// to `true`, after which it holds both TCP sockets open without forwarding
/// any bytes or sending FIN/RST — reproducing a real half-open TCP socket.
async fn spawn_blackhole_proxy(
    upstream_addr: SocketAddr,
    blackhole: Arc<AtomicBool>,
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let Ok((mut client_sock, _)) = listener.accept().await else {
            return;
        };
        let Ok(mut upstream_sock) = TcpStream::connect(upstream_addr).await else {
            return;
        };
        let (mut cr, mut cw) = client_sock.split();
        let (mut ur, mut uw) = upstream_sock.split();

        let bh1 = Arc::clone(&blackhole);
        let c_to_u = async move {
            let mut buf = [0u8; 8192];
            loop {
                match cr.read(&mut buf).await {
                    Ok(0) | Err(_) => {
                        // Keep socket open if blackholed so upstream sees half-open!
                        if bh1.load(Ordering::Acquire) {
                            std::future::pending::<()>().await;
                        }
                        break;
                    }
                    Ok(n) => {
                        if bh1.load(Ordering::Acquire) {
                            // Drop bytes silently without closing upstream.
                            continue;
                        }
                        if uw.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
        };

        let bh2 = Arc::clone(&blackhole);
        let u_to_c = async move {
            let mut buf = [0u8; 8192];
            loop {
                match ur.read(&mut buf).await {
                    Ok(0) | Err(_) => {
                        if bh2.load(Ordering::Acquire) {
                            std::future::pending::<()>().await;
                        }
                        break;
                    }
                    Ok(n) => {
                        if bh2.load(Ordering::Acquire) {
                            // Absorb probes from upstream without forwarding or replying!
                            continue;
                        }
                        if cw.write_all(&buf[..n]).await.is_err() {
                            break;
                        }
                    }
                }
            }
        };

        let _ = tokio::join!(c_to_u, u_to_c);
    });
    (proxy_addr, task)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn audit_red_p1_1_restarted_same_peer_id_supersedes_half_open_incumbent()
-> Result<(), DynError> {
    let key_a = SecretKey::generate();
    let key_b_bytes = SecretKey::generate().to_bytes();
    let key_b_old = SecretKey::from_bytes(&key_b_bytes).expect("valid key");
    let key_b_new = SecretKey::from_bytes(&key_b_bytes).expect("valid key");

    let node_a = start_node(key_a, fast_config()).await;
    let node_b_old = start_node(key_b_old, fast_config()).await;
    let peer_b = node_b_old.registry.peer_id.clone();

    let blackhole = Arc::new(AtomicBool::new(false));
    let (proxy_addr, proxy_task) =
        spawn_blackhole_proxy(node_a.registry.bind_addr, Arc::clone(&blackhole)).await;

    // Old Node B connects to Node A via the proxy.
    let peer_ref = node_b_old.add_peer(&node_a.registry.peer_id).await;
    peer_ref.connect(&proxy_addr).await?;
    assert!(
        wait_for_condition(Duration::from_secs(5), || async {
            node_a.registry.has_connection_to_peer(&peer_b).await
        })
        .await,
        "node_a must accept old node_b connection"
    );

    // Freeze/blackhole the old TCP link (no FIN, no RST -> half-open on node_a!).
    blackhole.store(true, Ordering::Release);
    // Shut down old node B cleanly locally (proxy absorbs the FIN so node_a STILL
    // holds the half-open incumbent with `has_live_stream() == true`).
    node_b_old.shutdown_and_wait().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        node_a.registry.has_connection_to_peer(&peer_b).await,
        "precondition: node_a must still hold the half-open incumbent connection"
    );

    // Restarted Node B' comes up with the SAME PeerId (different remote_boot_id)
    // and connects directly to Node A.
    let node_b_new = start_node(key_b_new, fast_config()).await;
    let fresh_loc = RemoteActorLocation::new_with_peer(
        node_b_new.registry.bind_addr,
        node_b_new.registry.peer_id.clone(),
    );
    node_b_new
        .registry
        .register_actor_with_priority(
            "p1_1_restarted_actor".to_string(),
            fresh_loc,
            RegistrationPriority::Immediate,
        )
        .await?;

    let peer_ref_new = node_b_new.add_peer(&node_a.registry.peer_id).await;
    peer_ref_new.connect(&node_a.registry.bind_addr).await?;

    // Node A must detect the half-open incumbent via liveness probe, evict it,
    // admit Node B', and discover `p1_1_restarted_actor`!
    assert!(
        wait_for_condition(Duration::from_secs(6), || async {
            node_a
                .registry
                .lookup_actor("p1_1_restarted_actor")
                .await
                .is_some()
        })
        .await,
        "P1-1: node_a must evict half-open incumbent and admit restarted same-PeerId node_b_new"
    );

    proxy_task.abort();
    node_b_new.shutdown_and_wait().await;
    node_a.shutdown_and_wait().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn audit_red_p1_1_genuinely_live_duplicate_peer_id_still_rejected() -> Result<(), DynError> {
    let key_a = SecretKey::generate();
    let key_b_bytes = SecretKey::generate().to_bytes();
    let key_b_live = SecretKey::from_bytes(&key_b_bytes).expect("valid key");
    let key_b_clone = SecretKey::from_bytes(&key_b_bytes).expect("valid key");

    let node_a = start_node(key_a, fast_config()).await;
    let node_b_live = start_node(key_b_live, fast_config()).await;

    // Live incumbent connects to Node A and registers an actor.
    let incumbent_loc = RemoteActorLocation::new_with_peer(
        node_b_live.registry.bind_addr,
        node_b_live.registry.peer_id.clone(),
    );
    node_b_live
        .registry
        .register_actor_with_priority(
            "p1_1_incumbent_actor".to_string(),
            incumbent_loc,
            RegistrationPriority::Immediate,
        )
        .await?;
    let peer_ref_live = node_b_live.add_peer(&node_a.registry.peer_id).await;
    peer_ref_live.connect(&node_a.registry.bind_addr).await?;

    assert!(
        wait_for_condition(Duration::from_secs(5), || async {
            node_a
                .registry
                .lookup_actor("p1_1_incumbent_actor")
                .await
                .is_some()
        })
        .await,
        "node_a must admit live incumbent and see its actor"
    );

    // Start a simultaneous second process sharing the SAME PeerId (different boot_id).
    let node_b_clone = start_node(key_b_clone, fast_config()).await;
    let clone_loc = RemoteActorLocation::new_with_peer(
        node_b_clone.registry.bind_addr,
        node_b_clone.registry.peer_id.clone(),
    );
    node_b_clone
        .registry
        .register_actor_with_priority(
            "p1_1_clone_actor".to_string(),
            clone_loc,
            RegistrationPriority::Immediate,
        )
        .await?;
    let peer_ref_clone = node_b_clone.add_peer(&node_a.registry.peer_id).await;
    let _ = peer_ref_clone.connect(&node_a.registry.bind_addr).await;

    // Wait briefly so any probe + rejection completes.
    tokio::time::sleep(Duration::from_millis(700)).await;

    // Clone's actor must NOT be admitted, and live incumbent must STILL be able to
    // propagate fresh actors to node_a over its uninterrupted session.
    assert!(
        node_a
            .registry
            .lookup_actor("p1_1_clone_actor")
            .await
            .is_none(),
        "P1-1: duplicate simultaneous process with same PeerId must be rejected"
    );
    let incumbent_loc_2 = RemoteActorLocation::new_with_peer(
        node_b_live.registry.bind_addr,
        node_b_live.registry.peer_id.clone(),
    );
    node_b_live
        .registry
        .register_actor_with_priority(
            "p1_1_incumbent_actor_2".to_string(),
            incumbent_loc_2,
            RegistrationPriority::Immediate,
        )
        .await?;
    assert!(
        wait_for_condition(Duration::from_secs(5), || async {
            node_a
                .registry
                .lookup_actor("p1_1_incumbent_actor_2")
                .await
                .is_some()
        })
        .await,
        "P1-1: live responsive incumbent must remain healthy after rejecting duplicate process"
    );

    node_b_clone.shutdown_and_wait().await;
    node_b_live.shutdown_and_wait().await;
    node_a.shutdown_and_wait().await;
    Ok(())
}
