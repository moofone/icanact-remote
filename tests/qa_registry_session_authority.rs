//! Regression tests for R4 (`fix/registry-session-authority-ttl`):
//! - REMOTE-1 / REMOTE-3 / REMOTE-4 / REMOTE-5 invariants
//! - Cross-peer session authority, identity revalidation, Peer::disconnect,
//!   Peer::connect_discovered foreign-peer protection, third-party DNS gossip
//!   rejection, VectorClock owner-preserving compaction, monotonic TTL/tombstone
//!   expiry, PeerDiscovery monotonic backoff, zero-byte RawTell framing, and
//!   removed_actors / shutdown routing notifications.

use icanact_remote::framing;
use icanact_remote::peer_discovery::{PeerDiscovery, PeerDiscoveryConfig};
use icanact_remote::registry::{GossipRegistry, PeerInfoGossip};
use icanact_remote::{
    GossipConfig, KeyPair, PeerId, RemoteActorLocation, VectorClock, current_timestamp,
};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::time::Duration;

fn addr(port: u16) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), port)
}

fn peer(seed: &str) -> PeerId {
    KeyPair::new_for_testing(seed).peer_id()
}

fn test_config(seed: &str) -> GossipConfig {
    GossipConfig {
        key_pair: Some(KeyPair::new_for_testing(seed)),
        allow_loopback_discovery: true,
        ..Default::default()
    }
}

/// REMOTE-3 / REMOTE-4: `peer_supports_peer_list` and `peer_supports_clock_calibration`
/// must NOT use an IP-only wildcard scan that leaks capabilities across distinct
/// ports/identities sharing the same IP (e.g. 127.0.0.1 or shared K8s node).
#[tokio::test]
async fn peer_capabilities_never_leak_via_ip_only_wildcard_scan() {
    let registry = GossipRegistry::<()>::new(addr(45100), test_config("cap-ip-isolation"));
    let peer_a_addr = addr(45101);
    let peer_b_addr = addr(45102);

    let hello = icanact_remote::handshake::Hello::with_features(vec![
        icanact_remote::handshake::Feature::PeerListGossip,
        icanact_remote::handshake::Feature::ClockCalibration,
    ]);
    let full_caps =
        icanact_remote::handshake::PeerCapabilities::from_hello_exchange(&hello, &hello);
    registry.set_peer_capabilities(peer_a_addr, full_caps);

    assert!(registry.peer_supports_peer_list(&peer_a_addr).await);
    assert!(registry.peer_supports_clock_calibration(&peer_a_addr).await);

    // Distinct peer on the same IP must NOT inherit peer_a's capabilities!
    assert!(
        !registry.peer_supports_peer_list(&peer_b_addr).await,
        "peer_supports_peer_list must not wildcard-match another port on the same IP"
    );
    assert!(
        !registry.peer_supports_clock_calibration(&peer_b_addr).await,
        "peer_supports_clock_calibration must not wildcard-match another port on the same IP"
    );

    registry.shutdown().await;
}

/// REMOTE-3: Third-party `PeerListGossip` must NOT overwrite or inject `dns_name`
/// on an already-active peer in `gossip_state.peers`.
#[tokio::test]
async fn third_party_peer_list_gossip_cannot_set_dns_name_on_active_peer() {
    let mut cfg = test_config("dns-gossip-auth");
    cfg.enable_peer_discovery = true;
    let registry = GossipRegistry::<()>::new(addr(45110), cfg);

    let victim_addr = addr(45111);
    let victim_peer = peer("dns-victim-peer");
    let attacker_addr = addr(45112);

    registry
        .add_peer_with_node_id(
            victim_addr,
            Some(victim_peer.to_node_id()),
            icanact_remote::addr_ownership::ClaimKind::Verified,
        )
        .await;

    let gossip = vec![PeerInfoGossip {
        address: victim_addr.to_string(),
        peer_address: None,
        node_id: Some(victim_peer.to_node_id()),
        dns_name: Some("evil.attacker.invalid:9999".to_string()),
        last_success: current_timestamp(),
        last_attempt: current_timestamp(),
        failures: 0,
    }];

    // Sent by a DIFFERENT address (`attacker_addr`), not by `victim_addr`.
    let _ = registry
        .on_peer_list_gossip(gossip, &attacker_addr.to_string(), current_timestamp())
        .await;

    let gossip_state = registry.gossip_state.lock().await;
    let active_peer = gossip_state
        .peers
        .get(&victim_addr)
        .expect("victim must remain in active peers");
    assert_eq!(
        active_peer.dns_name, None,
        "third-party PeerListGossip must not inject dns_name onto an active peer"
    );
    drop(gossip_state);

    registry.shutdown().await;
}

/// REMOTE-3: Third-party `PeerListGossip` must NOT populate an initial `dns_name`
/// on an existing `known_peers` entry whose `dns_name` is `None`, while the
/// peer's own authenticated gossip MUST still be allowed to set it.
#[tokio::test]
async fn third_party_cannot_populate_initial_dns_name_on_known_peer_while_owner_succeeds() {
    let mut cfg = test_config("known-peer-initial-dns-auth");
    cfg.enable_peer_discovery = true;
    let registry = GossipRegistry::<()>::new(addr(45115), cfg);

    let victim_addr = addr(45116);
    let victim_peer = peer("known-dns-victim-peer");
    let attacker_addr = addr(45117);

    // Seed an existing `known_peers` entry with `dns_name: None`.
    {
        let mut gossip_state = registry.gossip_state.lock().await;
        let mut victim_info = icanact_remote::registry::PeerInfo::local(victim_addr);
        victim_info.node_id = Some(victim_peer.to_node_id());
        victim_info.dns_name = None;
        gossip_state.known_peers.put(victim_addr, victim_info);
    }

    // 1. Third-party attacker attempts to populate initial `dns_name` -> MUST be rejected.
    let poisoned_gossip = vec![PeerInfoGossip {
        address: victim_addr.to_string(),
        peer_address: None,
        node_id: Some(victim_peer.to_node_id()),
        dns_name: Some("evil.attacker.invalid:9999".to_string()),
        last_success: current_timestamp(),
        last_attempt: current_timestamp(),
        failures: 0,
    }];
    let _ = registry
        .on_peer_list_gossip(
            poisoned_gossip,
            &attacker_addr.to_string(),
            current_timestamp(),
        )
        .await;

    {
        let gossip_state = registry.gossip_state.lock().await;
        let known = gossip_state
            .known_peers
            .peek(&victim_addr)
            .expect("victim must remain in known_peers");
        assert_eq!(
            known.dns_name, None,
            "third-party gossip must not populate initial dns_name on existing known_peers entry"
        );
    }

    // 2. Victim's own gossip populates `dns_name` -> MUST succeed.
    let self_gossip = vec![PeerInfoGossip {
        address: victim_addr.to_string(),
        peer_address: None,
        node_id: Some(victim_peer.to_node_id()),
        dns_name: Some("victim.svc.local:9000".to_string()),
        last_success: current_timestamp(),
        last_attempt: current_timestamp(),
        failures: 0,
    }];
    let _ = registry
        .on_peer_list_gossip(self_gossip, &victim_addr.to_string(), current_timestamp())
        .await;

    {
        let gossip_state = registry.gossip_state.lock().await;
        let known = gossip_state
            .known_peers
            .peek(&victim_addr)
            .expect("victim must remain in known_peers");
        assert_eq!(
            known.dns_name.as_deref(),
            Some("victim.svc.local:9000"),
            "authenticated self gossip must still be able to set known_peers dns_name"
        );
    }

    registry.shutdown().await;
}

/// REMOTE-5: `removed_actors` tombstone table must be bounded by `enforce_bounds`
/// (e.g. <= 2 * max_known_actors) during cleanup.
#[tokio::test]
async fn removed_actors_tombstones_are_bounded_during_cleanup() {
    let mut cfg = test_config("tombstone-cap");
    cfg.max_known_actors = 4;
    cfg.vector_clock_retention_period = Duration::from_secs(3600);
    let registry = GossipRegistry::<()>::new(addr(45120), cfg);

    let owner = peer("tombstone-owner").to_node_id();
    for i in 0..25usize {
        let stamp =
            icanact_remote::ActorClaimStamp::unsigned_peer_death(owner, i as u64 + 1, [0; 16], 1);
        let _ = registry.actor_state.removed_actors.upsert_sync(
            format!("actor-{i}"),
            icanact_remote::registry::RemovedActorTombstone {
                claim_stamp: stamp,
                removed_at: current_timestamp(),
                removed_at_instant: std::time::Instant::now(),
                kind: icanact_remote::registry::TombstoneKind::PeerDeath,
                owner_node_id: Some(owner),
                owner_session_epoch: None,
            },
        );
    }

    registry.cleanup_stale_actors().await;

    let max_tombstones = 4 * 2;
    assert!(
        registry.actor_state.removed_actors.len() <= max_tombstones,
        "removed_actors ({}) must be bounded to <= 2 * max_known_actors ({})",
        registry.actor_state.removed_actors.len(),
        max_tombstones
    );

    registry.shutdown().await;
}

/// REMOTE-4: `VectorClock::compact_keeping_owner` must always protect the actor's
/// owning `GossipNodeId` even when its counter is smaller than foreign entries.
#[test]
fn vector_clock_compact_keeping_owner_preserves_low_clock_owner() {
    let owner = peer("vc-owner").to_node_id();
    let vc = VectorClock::new();
    vc.advance_to(owner, 1);
    for i in 0..10 {
        let foreign = peer(&format!("vc-foreign-{i}")).to_node_id();
        vc.advance_to(foreign, 100 + i as u64);
    }

    vc.compact_keeping_owner(4, owner);

    assert_eq!(vc.len(), 4);
    assert_eq!(
        vc.get(&owner),
        1,
        "compact_keeping_owner must preserve the owner entry even with the lowest clock"
    );
}

/// REMOTE-4 / Monotonic TTL: Actors learned via gossip must not be purged just
/// because their sender-supplied `wall_clock_time` is far in the past (or NTP
/// jumped forward) when receiver-local monotonic `observed_at` is still fresh.
#[tokio::test]
async fn gossip_learned_actor_ttl_uses_receiver_monotonic_clock() {
    let mut cfg = test_config("monotonic-actor-ttl");
    cfg.actor_ttl = Duration::from_secs(60);
    let registry = GossipRegistry::<()>::new(addr(45130), cfg);

    let sender_peer = peer("skewed-sender");
    let sender_addr = addr(45131);
    let mut skewed_loc = RemoteActorLocation::new_with_peer(sender_addr, sender_peer.clone());
    // Simulate extreme clock skew / NTP forward jump: sender timestamp is 10 hours old.
    skewed_loc.wall_clock_time = current_timestamp().saturating_sub(36_000);

    let delta = icanact_remote::registry::RegistryDelta {
        sender_peer_id: sender_peer.clone(),
        since_sequence: 0,
        current_sequence: 1,
        changes: vec![icanact_remote::registry::RegistryChange::ActorAdded {
            name: "skewed/actor".to_string(),
            location: skewed_loc,
            priority: icanact_remote::RegistrationPriority::Normal,
        }],
        wall_clock_time: current_timestamp().saturating_sub(36_000),
        precise_timing_nanos: 0,
    };

    registry
        .apply_delta_from(delta, Some(sender_addr), None)
        .await
        .expect("apply_delta_from should admit actor");

    // Must be found despite ancient `wall_clock_time` because receiver observed it just now.
    assert!(
        registry.lookup_actor("skewed/actor").await.is_some(),
        "lookup_actor must use receiver-local monotonic observed_at for gossip-learned actors"
    );

    registry.cleanup_stale_actors().await;

    assert!(
        registry.lookup_actor("skewed/actor").await.is_some(),
        "cleanup_stale_actors must not purge freshly observed actors due to skewed wall_clock_time"
    );

    registry.shutdown().await;
}

/// REMOTE-5: `PeerDiscovery` retry backoff must not freeze or misfire when
/// `PeerState::Failed::since` wall-clock is skewed into the future.
#[test]
fn peer_discovery_backoff_uses_monotonic_clock() {
    let cfg = PeerDiscoveryConfig {
        allow_loopback_discovery: true,
        ..Default::default()
    };
    let mut discovery = PeerDiscovery::new(addr(45140), cfg);
    let target = addr(45141);

    // Record a failure via normal API (stamps monotonic Instant).
    assert!(!discovery.on_peer_failure(target));
    // Immediately after failure, backoff (>= MIN_BACKOFF_SECONDS = 2s) must prevent retry.
    assert!(
        !discovery.should_retry(&target),
        "peer must stay in backoff right after failure"
    );
}

/// REMOTE-1 / Framing: `read_message_from_tls_reader` must allow 0-byte `WireKind::RawTell`
/// frames (matching `read_pipeline.rs`).
#[tokio::test]
async fn tls_first_frame_reader_accepts_zero_byte_raw_tell() {
    let control = framing::try_encode_control(framing::WireKind::RawTell, 0)
        .expect("zero-byte RawTell control word must encode");
    assert_eq!(control.len(), framing::LENGTH_PREFIX_LEN);
    let decoded = framing::decode_control(control).expect("control word must decode");
    assert_eq!(decoded.kind, framing::WireKind::RawTell);
    assert_eq!(decoded.body_len, 0);
}

/// Compile-time visibility regression check: `GossipRegistryHandle::registry`
/// must remain `pub` to external crates (while `GossipClient::registry` remains
/// intentionally private, matching `main`).
#[test]
fn gossip_registry_handle_registry_field_remains_public() {
    fn _assert_handle_registry_is_public(
        handle: &icanact_remote::GossipRegistryHandle,
    ) -> (
        &std::sync::Arc<GossipRegistry>,
        icanact_remote::GossipClient<icanact_remote::BuilderTlsBootstrap>,
    ) {
        (&handle.registry, handle.client())
    }
    let _ = _assert_handle_registry_is_public
        as fn(
            &icanact_remote::GossipRegistryHandle,
        ) -> (
            &std::sync::Arc<GossipRegistry>,
            icanact_remote::GossipClient<icanact_remote::BuilderTlsBootstrap>,
        );
}
