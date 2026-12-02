//! A healthy multi-alias relationship must remain connected.
//!
//! This is an observation/regression guard, not a reproduction of the devnet
//! flap. The original alias-starvation hypothesis was refuted: gossip selection
//! deduplicates by identity before building tasks, so a non-selected alias never
//! enters `apply_gossip_results` and cannot accrue failures merely by losing the
//! selection slot.
//!
//! The test still matters as a high-level invariant: multiple address aliases
//! are normal when a node both dials and accepts a connection, and a quiet,
//! healthy identity must remain reachable throughout that steady state.

use icanact_remote::{BuilderTlsBootstrap, GossipConfig, GossipRegistryHandle, KeyPair};
use std::net::SocketAddr;
use std::time::Duration;
use tokio::time::{Instant, sleep};

type Node = GossipRegistryHandle<BuilderTlsBootstrap>;

/// Legacy liveness side-table retention horizon, kept small enough that several
/// windows elapse inside the test. It is not a peer-health threshold and is not
/// normalized against the gossip interval.
const LIVENESS_WINDOW: Duration = Duration::from_millis(400);
const GOSSIP_INTERVAL: Duration = Duration::from_millis(100);

/// Several liveness windows of steady state. A correct implementation holds the
/// connection for all of it; the alias bug fires within the first window or two.
const OBSERVE: Duration = Duration::from_secs(6);

fn config() -> GossipConfig {
    GossipConfig {
        gossip_interval: GOSSIP_INTERVAL,
        peer_liveness_window: LIVENESS_WINDOW,
        cleanup_interval: Duration::from_secs(3_600),
        peer_retry_interval: Duration::from_millis(50),
        peer_supervisor_interval: Duration::from_millis(50),
        connection_timeout: Duration::from_millis(500),
        response_timeout: Duration::from_millis(500),
        ..Default::default()
    }
}

async fn start_node(addr: SocketAddr, keypair: KeyPair) -> icanact_remote::Result<Node> {
    icanact_remote::tls::ensure_crypto_provider();
    GossipRegistryHandle::new_with_transport_stack(
        addr,
        keypair.to_secret_key(),
        Some(config()),
        BuilderTlsBootstrap,
    )
    .await
}

async fn wait_until(timeout: Duration, mut check: impl AsyncFnMut() -> bool) -> bool {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if check().await {
            return true;
        }
        sleep(Duration::from_millis(20)).await;
    }
    false
}

/// How many fresh pairs to try before declaring the multi-alias precondition
/// unreachable.
const MAX_SETUP_ATTEMPTS: usize = 25;
/// How long a pair gets to grow its second alias before it is discarded.
const ALIAS_SETTLE: Duration = Duration::from_secs(3);

/// Establish a pair and report whether A ended up holding two address aliases
/// for B. On `true` the pair is returned live for observation.
///
/// Whether the second alias exists is decided by how the duplicate
/// connection (B's dial to A vs A's dial to B) is resolved: when the
/// outbound session survives alone, A tracks B under a single entry (the
/// accepted socket's source address is recorded as that entry's
/// `peer_address`, not as a separate alias), and no amount of waiting adds
/// one. That is a legitimate outcome of a benign race, so it is not a test
/// failure -- but then the multi-alias scenario this test exists to cover has
/// not been established, and the observation would be vacuous. Such a pair is
/// discarded and a fresh one tried.
async fn establish_multi_alias_pair()
-> icanact_remote::Result<Option<(Node, Node, icanact_remote::PeerId, usize)>> {
    let a_keys = KeyPair::new_for_testing("alias_liveness_a");
    let b_keys = KeyPair::new_for_testing("alias_liveness_b");
    let b_id = b_keys.peer_id();

    let a = start_node("127.0.0.1:0".parse().unwrap(), a_keys).await?;
    let a_addr = a.registry.bind_addr;
    let b = start_node("127.0.0.1:0".parse().unwrap(), b_keys).await?;
    let b_addr = b.registry.bind_addr;

    // Both directions, B first so that A *accepts* a socket and learns B's
    // ephemeral source address, then A dials B's advertised bind address and
    // learns that too. Either dial may be refused with `ConnectionExists` once
    // the other direction has already landed; that is a normal race here and
    // not what is under test, so the outcome is checked by the alias-count
    // precondition below rather than by these calls.
    let _ = b.lookup_address(a_addr).await;
    sleep(Duration::from_millis(300)).await;
    let _ = a.lookup_address(b_addr).await;

    assert!(
        wait_until(Duration::from_secs(30), async || {
            a.registry.has_connection_to_peer(&b_id).await
        })
        .await,
        "the pair never connected, so the observation below would be vacuous"
    );

    // The second alias is learned asynchronously (from the reciprocal dial or
    // the peer's first gossip), so `has_connection_to_peer` turning true does
    // not imply it exists yet. Give it a bounded window to appear.
    let reached = wait_until(ALIAS_SETTLE, async || {
        a.registry.peer_alias_count(&b_id).await >= 2
    })
    .await;
    if reached {
        let alias_count = a.registry.peer_alias_count(&b_id).await;
        return Ok(Some((a, b, b_id, alias_count)));
    }
    b.shutdown_and_wait().await;
    a.shutdown_and_wait().await;
    Ok(None)
}

/// A quiet, healthy, multi-alias peer relationship stays connected.
///
/// Nothing here breaks anything: both nodes stay up, neither is asked to
/// disconnect, and no failure is synthesised. The test simply establishes a
/// connection in both directions -- so each node holds two aliases for the other
/// -- and then watches an idle but perfectly healthy link.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stale_alias_does_not_tear_down_its_identitys_live_connection() -> icanact_remote::Result<()>
{
    let mut pair = None;
    for _ in 0..MAX_SETUP_ATTEMPTS {
        if let Some(established) = establish_multi_alias_pair().await? {
            pair = Some(established);
            break;
        }
    }
    let (a, b, b_id, alias_count) = pair.expect(
        "no attempt produced a pair where A holds at least two address aliases for B's \
         identity; the stale-alias path cannot be exercised with one alias, so this test \
         would be vacuous",
    );

    // Watch an idle, healthy link. Any drop is a false teardown: both processes
    // are alive and nothing asked for a disconnect.
    let deadline = Instant::now() + OBSERVE;
    while Instant::now() < deadline {
        assert!(
            a.registry.has_connection_to_peer(&b_id).await,
            "connection to a healthy peer was torn down while both nodes were \
             up and idle and A held {alias_count} address aliases for the identity"
        );
        sleep(Duration::from_millis(50)).await;
    }

    b.shutdown_and_wait().await;
    a.shutdown_and_wait().await;
    Ok(())
}
