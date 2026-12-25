//! Wave R9 adversarial regression tests for:
//! - Ed25519 curve safety on untrusted `PeerId` / `GossipNodeId` wire bytes
//!   and `RemoteActorLocation::generate_fallback_node_id`
//! - Signed actor claim self-heal auth guards (unsigned `ActorRemoved` forging
//!   owner or jumping clock, unsigned reflected self-claims, stale third-party
//!   hijack replays, non-local owner signed claim preservation in `register_actor`)
//! - Bounded `removed_actors` & `pending_changes` delta ingest preserving
//!   legitimate `ExplicitUnregister` tombstones
//! - `PeerListGossip` unverified third-party claims not eclipsing verified
//!   `lookup_advertised_addr` entries
//! - `PeerClockSnapshot` zero-copy `rkyv` round-trip (without `serde`)

use icanact_remote::registry::{
    GossipRegistry, PeerInfo, PeerInfoGossip, RegistryChange, RegistryDelta,
};
use icanact_remote::{
    ActorClaimStamp, GossipConfig, GossipNodeId, KeyPair, PeerClockSnapshot, PeerId,
    RegistrationPriority, RemoteActorLocation, current_timestamp, current_timestamp_nanos,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::Duration;

fn addr(port: u16) -> SocketAddr {
    format!("127.0.0.1:{port}").parse().unwrap()
}

fn test_config(seed: &str) -> GossipConfig {
    GossipConfig {
        key_pair: Some(KeyPair::new_for_testing(seed)),
        allow_loopback_discovery: true,
        enable_peer_discovery: true,
        gossip_interval: Duration::from_secs(3600),
        cleanup_interval: Duration::from_secs(3600),
        ..Default::default()
    }
}

/// Construct a raw non-curve `[0xff; 32]` (or custom byte pattern) `PeerId`
/// via `rkyv` round-trip, simulating a hostile peer sending malformed wire bytes.
fn non_curve_peer_id(byte: u8) -> PeerId {
    let raw = [byte; 32];
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&raw).unwrap();
    rkyv::from_bytes::<PeerId, rkyv::rancor::Error>(&bytes).unwrap()
}

/// Construct a raw non-curve `GossipNodeId` via `rkyv` round-trip, simulating a
/// hostile peer sending malformed wire bytes.
fn non_curve_node_id(byte: u8) -> GossipNodeId {
    let raw = [byte; 32];
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&raw).unwrap();
    rkyv::from_bytes::<GossipNodeId, rkyv::rancor::Error>(&bytes).unwrap()
}

#[tokio::test]
async fn non_curve_peer_id_and_node_id_gossip_frames_never_panic() {
    let invalid_byte = (0u8..=255)
        .find(|&b| PeerId::from_bytes(&[b; 32]).is_err())
        .expect("must find at least one [b; 32] that is not a valid Ed25519 curve point");
    let bad_peer = non_curve_peer_id(invalid_byte);
    let bad_node = non_curve_node_id(invalid_byte);
    assert!(bad_peer.try_to_node_id().is_none());
    assert!(bad_node.try_to_peer_id().is_none());

    // Valid curve points round-trip cleanly.
    let valid_kp = KeyPair::new_for_testing("r9-valid-curve");
    assert_eq!(
        valid_kp.peer_id().try_to_node_id(),
        Some(valid_kp.peer_id().to_node_id())
    );
    assert_eq!(
        valid_kp.peer_id().to_node_id().try_to_peer_id(),
        Some(valid_kp.peer_id())
    );

    // `generate_fallback_node_id` via `new_with_peer` must never panic across
    // hundreds of non-curve raw PeerIds (previously panicked ~50% of the time).
    for b in 0u8..=255 {
        let maybe_non_curve = non_curve_peer_id(b);
        let loc = RemoteActorLocation::new_with_peer(addr(49_001), maybe_non_curve);
        assert!(loc.node_id.to_verifying_key().is_ok());
    }

    let victim = GossipRegistry::<()>::new(addr(49_002), test_config("r9-curve-victim"));
    let valid_sender = KeyPair::new_for_testing("r9-curve-sender").peer_id();

    let bad_loc = RemoteActorLocation {
        address: addr(49_099).to_string(),
        peer_id: bad_peer.clone(),
        node_id: bad_node,
        claim_stamp: ActorClaimStamp::unsigned_add(bad_node, addr(49_099), 123),
        wall_clock_time: current_timestamp(),
        priority: RegistrationPriority::Normal,
        local_registration_time: u128::from(current_timestamp_nanos()),
        metadata: Vec::new(),
    };

    // 1) Delta with non-curve sender_peer_id.
    let _ = victim
        .apply_delta(RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorAdded {
                name: "svc/bad-sender".to_string(),
                location: bad_loc.clone(),
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: bad_peer.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();

    // 2) Delta with valid sender but non-curve location peer_id/node_id and
    //    non-curve ActorRemoved owner/removing_node_id.
    let _ = victim
        .apply_delta(RegistryDelta {
            since_sequence: 1,
            current_sequence: 2,
            changes: vec![
                RegistryChange::ActorAdded {
                    name: "svc/bad-loc".to_string(),
                    location: bad_loc.clone(),
                    priority: RegistrationPriority::Normal,
                },
                RegistryChange::ActorRemoved {
                    name: "svc/bad-rem".to_string(),
                    claim_stamp: ActorClaimStamp::unsigned_peer_death(
                        bad_node,
                        current_timestamp_nanos(),
                        [0; 16],
                        1,
                    ),
                    removing_node_id: bad_node,
                    priority: RegistrationPriority::Normal,
                },
            ],
            sender_peer_id: valid_sender.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert!(
        !victim
            .actor_state
            .known_actors
            .contains_sync("svc/bad-sender")
    );
    assert!(!victim.actor_state.known_actors.contains_sync("svc/bad-loc"));
    assert!(
        !victim
            .actor_state
            .removed_actors
            .contains_sync("svc/bad-rem")
    );

    // 3) FullSync containing non-curve location must reject cleanly without panic.
    let _ = victim
        .merge_full_sync(
            HashMap::from([("svc/bad-fs".to_string(), bad_loc)]),
            HashMap::new(),
            valid_sender,
            addr(49_099),
            1,
            current_timestamp(),
        )
        .await;
    assert!(!victim.actor_state.known_actors.contains_sync("svc/bad-fs"));

    // 4) PeerListGossip with non-curve node_id must drop the invalid node_id.
    let _ = victim
        .on_peer_list_gossip(
            vec![PeerInfoGossip {
                address: addr(49_088).to_string(),
                peer_address: None,
                node_id: Some(bad_node),
                dns_name: None,
                last_success: current_timestamp(),
                last_attempt: current_timestamp(),
                failures: 0,
            }],
            &addr(49_088).to_string(),
            current_timestamp(),
        )
        .await;
    {
        let state = victim.gossip_state.lock().await;
        if let Some(info) = state.known_peers.peek(&addr(49_088)) {
            assert_eq!(info.node_id, None, "non-curve node_id must be stripped");
        }
    }

    victim.shutdown().await;
}

#[tokio::test]
async fn unauthenticated_actor_removed_and_reflected_self_claim_do_not_self_heal() {
    let actor = "svc/local-protected";
    let victim = GossipRegistry::<()>::new(addr(49_101), test_config("r9-selfheal-victim"));
    let attacker_kp = KeyPair::new_for_testing("r9-selfheal-attacker");
    let attacker_peer = attacker_kp.peer_id();
    let victim_node = victim.peer_id.to_node_id();

    let loc = RemoteActorLocation::new_with_peer(addr(49_101), victim.peer_id.clone());
    victim.register_actor(actor.to_string(), loc).await.unwrap();
    let initial = victim
        .actor_state
        .local_actors
        .read_sync(actor, |_, l| l.clone())
        .unwrap();

    // Clear initial registration deltas.
    {
        let mut state = victim.gossip_state.lock().await;
        state.pending_changes.clear();
        state.urgent_changes.clear();
    }

    let rising_wall = initial
        .claim_stamp
        .wall_time_ns
        .saturating_add(10 * 3_600 * 1_000_000_000); // +10h (within 24h wall_cap)

    // Attack 1: unsigned ActorRemoved forging removing_node_id = victim.
    victim
        .apply_delta(RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorRemoved {
                name: actor.to_string(),
                claim_stamp: ActorClaimStamp::unsigned_peer_death(
                    victim_node,
                    rising_wall,
                    initial.claim_stamp.boot_id,
                    initial.claim_stamp.seq + 10,
                ),
                removing_node_id: victim_node,
                priority: RegistrationPriority::Immediate,
            }],
            sender_peer_id: attacker_peer.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();

    // Attack 2: unsigned PeerDeath with attacker removing_node_id but +10h clock jump.
    victim
        .apply_delta(RegistryDelta {
            since_sequence: 1,
            current_sequence: 2,
            changes: vec![RegistryChange::ActorRemoved {
                name: actor.to_string(),
                claim_stamp: ActorClaimStamp::unsigned_peer_death(
                    victim_node,
                    rising_wall,
                    initial.claim_stamp.boot_id,
                    initial.claim_stamp.seq + 11,
                ),
                removing_node_id: attacker_peer.to_node_id(),
                priority: RegistrationPriority::Immediate,
            }],
            sender_peer_id: attacker_peer.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();

    // Attack 3: unsigned reflected self-claim via delta AND FullSync.
    let mut forged_self = RemoteActorLocation::new_with_peer(addr(49_101), victim.peer_id.clone());
    forged_self.claim_stamp.wall_time_ns = rising_wall;
    forged_self.claim_stamp.seq = initial.claim_stamp.seq + 20;
    victim
        .apply_delta(RegistryDelta {
            since_sequence: 2,
            current_sequence: 3,
            changes: vec![RegistryChange::ActorAdded {
                name: actor.to_string(),
                location: forged_self.clone(),
                priority: RegistrationPriority::Immediate,
            }],
            sender_peer_id: attacker_peer.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    let _ = victim
        .merge_full_sync(
            HashMap::from([(actor.to_string(), forged_self)]),
            HashMap::new(),
            attacker_peer.clone(),
            addr(49_199),
            1,
            current_timestamp(),
        )
        .await;

    // Attack 4: stale replayed signed third-party hijack with ordering_key < local.
    let stale_wall = initial.claim_stamp.wall_time_ns.saturating_sub(1_000_000);
    let mut stale_hijack = RemoteActorLocation::new_with_peer(addr(49_199), attacker_peer.clone());
    stale_hijack.sign_claim(&attacker_kp, actor, stale_wall, [0xCC; 16], 1);
    victim
        .apply_delta(RegistryDelta {
            since_sequence: 3,
            current_sequence: 4,
            changes: vec![RegistryChange::ActorAdded {
                name: actor.to_string(),
                location: stale_hijack,
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: attacker_peer,
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();

    let after = victim
        .actor_state
        .local_actors
        .read_sync(actor, |_, l| l.clone())
        .unwrap();
    assert_eq!(
        after.claim_stamp, initial.claim_stamp,
        "none of the unauthenticated/stale attacks may advance the local actor stamp"
    );
    {
        let state = victim.gossip_state.lock().await;
        assert!(
            state.pending_changes.is_empty() && state.urgent_changes.is_empty(),
            "none of the unauthenticated/stale attacks may enqueue self-heal gossip"
        );
    }

    victim.shutdown().await;
}

#[tokio::test]
async fn register_actor_preserves_signed_non_local_owner_claim() {
    let reg = GossipRegistry::<()>::new(addr(49_201), test_config("r9-nonlocal-reg"));
    let owner_kp = KeyPair::new_for_testing("r9-nonlocal-owner");
    let actor = "svc/delegated";
    let mut loc = RemoteActorLocation::new_with_peer(addr(49_202), owner_kp.peer_id());
    loc.sign_claim(&owner_kp, actor, 1_700_000_000_000_000_000, [0x55; 16], 7);
    let expected_stamp = loc.claim_stamp;
    assert!(expected_stamp.verify_signature(actor));

    reg.register_actor(actor.to_string(), loc).await.unwrap();
    let stored = reg
        .actor_state
        .local_actors
        .read_sync(actor, |_, l| l.clone())
        .unwrap();
    assert_eq!(
        stored.claim_stamp, expected_stamp,
        "register_actor must preserve a non-local owner's signed ActorClaimStamp verbatim"
    );
    assert!(stored.claim_stamp.verify_signature(actor));

    reg.shutdown().await;
}

#[tokio::test]
async fn unknown_actor_removed_flood_respects_max_tombstones_and_preserves_explicit_unregister() {
    let mut cfg = test_config("r9-tombstone-cap");
    cfg.max_known_actors = 4; // max_tombstones = 8
    let observer = GossipRegistry::<()>::new(addr(49_301), cfg);
    let owner_kp = KeyPair::new_for_testing("r9-tombstone-owner");
    let attacker_peer = KeyPair::new_for_testing("r9-tombstone-attacker").peer_id();

    let legit_actor = "svc/legit-removed";
    let mut legit_loc = RemoteActorLocation::new_with_peer(addr(49_302), owner_kp.peer_id());
    let wall = current_timestamp_nanos();
    legit_loc.sign_claim(&owner_kp, legit_actor, wall, [0x11; 16], 1);

    observer
        .apply_delta(RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorAdded {
                name: legit_actor.to_string(),
                location: legit_loc,
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: owner_kp.peer_id(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();

    let legit_rem =
        ActorClaimStamp::sign_remove(&owner_kp, legit_actor, wall + 1000, [0x11; 16], 2);
    observer
        .apply_delta(RegistryDelta {
            since_sequence: 1,
            current_sequence: 2,
            changes: vec![RegistryChange::ActorRemoved {
                name: legit_actor.to_string(),
                claim_stamp: legit_rem,
                removing_node_id: owner_kp.peer_id().to_node_id(),
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: owner_kp.peer_id(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert!(
        observer
            .actor_state
            .removed_actors
            .contains_sync(legit_actor)
    );

    // Flood 200 unknown-actor removals.
    let changes: Vec<RegistryChange> = (0..200u64)
        .map(|i| RegistryChange::ActorRemoved {
            name: format!("unknown/flood-{i}"),
            claim_stamp: ActorClaimStamp::unsigned_peer_death(
                attacker_peer.to_node_id(),
                wall + i,
                [0x22; 16],
                i,
            ),
            removing_node_id: attacker_peer.to_node_id(),
            priority: RegistrationPriority::Normal,
        })
        .collect();
    observer
        .apply_delta(RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes,
            sender_peer_id: attacker_peer,
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();

    assert!(
        observer.actor_state.removed_actors.len() <= 8,
        "unknown-actor ActorRemoved flood must be capped at max_tombstones (got {})",
        observer.actor_state.removed_actors.len()
    );
    assert!(
        observer
            .actor_state
            .removed_actors
            .contains_sync(legit_actor),
        "legitimate ExplicitUnregister tombstone must survive unknown-actor flood"
    );
    {
        let state = observer.gossip_state.lock().await;
        assert!(state.pending_changes.len() <= 1000);
    }

    observer.shutdown().await;
}

#[tokio::test]
async fn unverified_peer_list_gossip_cannot_eclipse_verified_lookup_advertised_addr() {
    let reg = GossipRegistry::<()>::new(addr(49_401), test_config("r9-lookup-spoof"));
    let victim_peer = KeyPair::new_for_testing("r9-lookup-victim").peer_id();
    let victim_node = victim_peer.to_node_id();
    let verified_addr = addr(49_402);
    let attacker_addr = addr(49_403);

    {
        let mut state = reg.gossip_state.lock().await;
        let mut info = PeerInfo::local(verified_addr);
        info.node_id = Some(victim_node);
        info.identity_verified = true;
        state.known_peers.put(verified_addr, info);
    }

    let _ = reg
        .on_peer_list_gossip(
            vec![PeerInfoGossip {
                address: attacker_addr.to_string(),
                peer_address: None,
                node_id: Some(victim_node),
                dns_name: None,
                last_success: current_timestamp() + 100,
                last_attempt: current_timestamp() + 100,
                failures: 0,
            }],
            &attacker_addr.to_string(),
            current_timestamp(),
        )
        .await;

    assert_eq!(
        reg.lookup_advertised_addr(&victim_node).await,
        Some(verified_addr),
        "unverified third-party PeerInfoGossip must not eclipse verified known_peers address"
    );

    reg.shutdown().await;
}

#[test]
fn peer_clock_snapshot_rkyv_round_trip() {
    let snap = PeerClockSnapshot {
        peer_addr: addr(49_500),
        sample_id: 42,
        offset_ns: -12_345,
        rtt_ns: 678_900,
        error_bound_ns: 1_000,
        sampled_at_wall_ns: 1_700_000_000_000_000_000,
        sample_count: 9,
    };
    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&snap).unwrap();
    let decoded = rkyv::from_bytes::<PeerClockSnapshot, rkyv::rancor::Error>(&bytes).unwrap();
    assert_eq!(decoded, snap);
}
