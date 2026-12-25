//! Wave R3 deterministic regression tests for:
//! - `REMOTE-P0-2`: Fixed-size owner-signed `ActorClaimStamp` rejecting forged
//!   third-party `ExplicitUnregister` tombstones and self-healing third-party
//!   `ActorAdded` hijacks of locally hosted actors.
//! - `REMOTE-P0-3`: Fixed-size, `Copy`, zero-allocation `ActorClaimStamp`
//!   eliminating per-actor `BTreeMap` `VectorClock`s.
//! - `REM-REG-P1-04`: Multi-hop same-`PeerId` restart recovery across
//!   `0.0.0.0:port` NAT IP substitution and `PeerId`-keyed boot tracking.
//! - `REM-REG-P1-06`: `RoutedPubSub` ingress `hops_remaining` clamping to
//!   `MAX_PUBSUB_HOPS` (16) and disabling blind open-relay forwarding when
//!   `route_provider` is `None`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use icanact_remote::registry::{
    GossipRegistry, RegistryChange, RegistryDelta, RemovedActorTombstone, TombstoneKind,
};
use icanact_remote::{
    ActorClaimStamp, AlignedBytes, BuilderTlsBootstrap, GossipConfig, GossipRegistryHandle,
    KeyPair, MAX_PUBSUB_HOPS, PeerId, PubSubIngressHandler, RegistrationPriority,
    RemoteActorLocation, RoutedPubSub, SIGNED_IP_KIND_NONE, current_timestamp, topic_key,
};
use tokio::time::sleep;

type DynError = Box<dyn std::error::Error + Send + Sync>;

fn test_config(seed: &str) -> GossipConfig {
    GossipConfig {
        key_pair: Some(KeyPair::new_for_testing(seed)),
        gossip_interval: Duration::from_secs(3600),
        cleanup_interval: Duration::from_secs(3600),
        ..Default::default()
    }
}

fn addr(port: u16) -> SocketAddr {
    format!("127.0.0.1:{port}").parse().unwrap()
}

fn read_known(reg: &GossipRegistry, name: &str) -> Option<RemoteActorLocation> {
    reg.actor_state
        .known_actors
        .read_sync(name, |_, loc| loc.clone())
}

#[allow(clippy::too_many_arguments)]
fn build_psf1_frame(
    topic: u64,
    type_hash: u64,
    msg_id: u128,
    origin: &PeerId,
    source: &PeerId,
    hops_remaining: u8,
    destinations: &[PeerId],
    payload: &[u8],
) -> Vec<u8> {
    let mut out = Vec::with_capacity(120 + destinations.len() * 32 + payload.len());
    out.extend_from_slice(b"PSF1");
    out.push(1); // version
    out.push(0); // AtMostOnce
    out.push(hops_remaining);
    out.push(0); // reserved
    out.extend_from_slice(&topic.to_be_bytes());
    out.extend_from_slice(&type_hash.to_be_bytes());
    out.extend_from_slice(&msg_id.to_be_bytes());
    out.extend_from_slice(origin.as_bytes());
    out.extend_from_slice(source.as_bytes());
    out.extend_from_slice(&(destinations.len() as u16).to_be_bytes());
    out.extend_from_slice(&[0u8; 6]);
    out.extend_from_slice(&0u64.to_be_bytes()); // publisher_enqueued_ns
    for dest in destinations {
        out.extend_from_slice(dest.as_bytes());
    }
    out.extend_from_slice(payload);
    out
}

async fn start_tls_node(
    seed: &str,
    config: GossipConfig,
) -> Result<GossipRegistryHandle<BuilderTlsBootstrap>, DynError> {
    icanact_remote::tls::ensure_crypto_provider();
    let kp = KeyPair::new_for_testing(seed);
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse()?,
        kp.to_secret_key(),
        Some(config),
        BuilderTlsBootstrap,
    )
    .await?;
    Ok(handle)
}

async fn wait_until(timeout: Duration, mut pred: impl AsyncFnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < timeout {
        if pred().await {
            return true;
        }
        sleep(Duration::from_millis(20)).await;
    }
    false
}

/// (1) REMOTE-P0-2: Third-party forged `ExplicitUnregister` with
/// `removing_node_id = Victim` and either a saturated future clock or a
/// within-cap clock (unsigned or wrongly signed) MUST be rejected.
#[tokio::test]
async fn forged_third_party_explicit_unregister_with_high_clock_is_rejected() {
    let actor = "svc/orders";
    let victim = GossipRegistry::<()>::new(addr(46_101), test_config("r3-forged-victim"));
    let observer = GossipRegistry::<()>::new(addr(46_102), test_config("r3-forged-observer"));
    let attacker_kp = KeyPair::new_for_testing("r3-forged-attacker");
    let attacker_peer = attacker_kp.peer_id();
    let victim_node = victim.peer_id.to_node_id();

    let loc = RemoteActorLocation::new_with_peer(addr(46_101), victim.peer_id.clone());
    victim.register_actor(actor.to_string(), loc).await.unwrap();
    let signed_loc = victim
        .actor_state
        .local_actors
        .read_sync(actor, |_, l| l.clone())
        .unwrap();
    assert!(signed_loc.claim_stamp.verify_signature(actor));

    // Observer learns victim's legitimate signed actor.
    observer
        .apply_delta(RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorAdded {
                name: actor.to_string(),
                location: signed_loc.clone(),
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: victim.peer_id.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert!(read_known(&observer, actor).is_some());

    // Attack A: saturated u64::MAX - 2e9 wall_time_ns claiming removing_node_id = Victim.
    let future_forged = ActorClaimStamp::unsigned_peer_death(
        victim_node,
        u64::MAX - 2_000_000_000,
        signed_loc.claim_stamp.boot_id,
        999,
    );
    observer
        .apply_delta(RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorRemoved {
                name: actor.to_string(),
                claim_stamp: future_forged,
                removing_node_id: victim_node,
                priority: RegistrationPriority::Immediate,
            }],
            sender_peer_id: attacker_peer.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert!(
        read_known(&observer, actor).is_some(),
        "future-clock forged ActorRemoved must be rejected"
    );
    assert!(!observer.actor_state.removed_actors.contains_sync(actor));

    // Attack B: within-24h wall_time_ns claiming removing_node_id = Victim, unsigned.
    let within_cap_wall = signed_loc
        .claim_stamp
        .wall_time_ns
        .saturating_add(5_000_000_000);
    let unsigned_forged = ActorClaimStamp::unsigned_peer_death(
        victim_node,
        within_cap_wall,
        signed_loc.claim_stamp.boot_id,
        signed_loc.claim_stamp.seq + 1,
    );
    observer
        .apply_delta(RegistryDelta {
            since_sequence: 1,
            current_sequence: 2,
            changes: vec![RegistryChange::ActorRemoved {
                name: actor.to_string(),
                claim_stamp: unsigned_forged,
                removing_node_id: victim_node,
                priority: RegistrationPriority::Immediate,
            }],
            sender_peer_id: attacker_peer.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert!(
        read_known(&observer, actor).is_some(),
        "unsigned third-party ActorRemoved forging removing_node_id = Victim must be rejected"
    );
    assert!(!observer.actor_state.removed_actors.contains_sync(actor));

    // Attack C: attacker signs with its OWN key while claiming owner_node_id = Victim.
    let mut bad_sig_forged = ActorClaimStamp::sign_remove(
        &attacker_kp,
        actor,
        within_cap_wall,
        signed_loc.claim_stamp.boot_id,
        signed_loc.claim_stamp.seq + 2,
    );
    bad_sig_forged.owner_node_id = victim_node;
    observer
        .apply_delta(RegistryDelta {
            since_sequence: 2,
            current_sequence: 3,
            changes: vec![RegistryChange::ActorRemoved {
                name: actor.to_string(),
                claim_stamp: bad_sig_forged,
                removing_node_id: victim_node,
                priority: RegistrationPriority::Immediate,
            }],
            sender_peer_id: attacker_peer,
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert!(
        read_known(&observer, actor).is_some(),
        "forged Ed25519 signature claiming removing_node_id = Victim must be rejected"
    );
    assert!(!observer.actor_state.removed_actors.contains_sync(actor));

    // Legitimate owner unregister succeeds and records ExplicitUnregister.
    victim.unregister_actor(actor).await.unwrap();
    let owner_remove = {
        let state = victim.gossip_state.lock().await;
        state
            .pending_changes
            .iter()
            .rev()
            .find(|c| matches!(c, RegistryChange::ActorRemoved { name, .. } if name == actor))
            .cloned()
            .expect("owner unregister must enqueue signed ActorRemoved")
    };
    observer
        .apply_delta(RegistryDelta {
            since_sequence: 1,
            current_sequence: 2,
            changes: vec![owner_remove],
            sender_peer_id: victim.peer_id.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert!(read_known(&observer, actor).is_none());
    let tomb = observer
        .actor_state
        .removed_actors
        .read_sync(actor, |_, t| t.clone())
        .expect("legitimate owner unregister must record tombstone");
    assert_eq!(tomb.kind, TombstoneKind::ExplicitUnregister);
    assert_eq!(tomb.owner_node_id, Some(victim_node));

    victim.shutdown().await;
    observer.shutdown().await;
}

/// (2) REMOTE-P0-2: Third-party `ActorAdded` hijack of a locally hosted actor
/// (via either `apply_delta_from` or `merge_full_sync`) MUST trigger immediate
/// local self-heal re-signing above the hijack timestamp and restoring peers.
#[tokio::test]
async fn third_party_actor_added_hijack_of_local_actor_triggers_immediate_self_heal() {
    let actor = "svc/payments";
    let victim = GossipRegistry::<()>::new(addr(46_111), test_config("r3-hijack-victim"));
    let peer_b = GossipRegistry::<()>::new(addr(46_112), test_config("r3-hijack-peer-b"));
    let attacker_kp = KeyPair::new_for_testing("r3-hijack-attacker");
    let attacker_peer = attacker_kp.peer_id();

    let loc = RemoteActorLocation::new_with_peer(addr(46_111), victim.peer_id.clone());
    victim.register_actor(actor.to_string(), loc).await.unwrap();
    let initial_local = victim
        .actor_state
        .local_actors
        .read_sync(actor, |_, l| l.clone())
        .unwrap();

    // Clear initial queued gossip so we observe ONLY the self-heal emission.
    {
        let mut state = victim.gossip_state.lock().await;
        state.pending_changes.clear();
        state.urgent_changes.clear();
    }

    // Attacker signs a hijacking ActorAdded with higher wall_time_ns (within 24h cap).
    let hijack_wall = initial_local
        .claim_stamp
        .wall_time_ns
        .saturating_add(10_000_000);
    let mut hijack_loc = RemoteActorLocation::new_with_peer(addr(46_199), attacker_peer.clone());
    hijack_loc.sign_claim(&attacker_kp, actor, hijack_wall, [0xAAu8; 16], 1);

    // Peer B initially gets poisoned by the attacker's higher-timestamp hijack.
    peer_b
        .apply_delta(RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorAdded {
                name: actor.to_string(),
                location: hijack_loc.clone(),
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: attacker_peer.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert_eq!(
        read_known(&peer_b, actor).map(|l| l.peer_id),
        Some(attacker_peer.clone())
    );

    // When the hijack reaches Victim via DeltaGossip, Victim MUST immediately
    // re-sign its local actor above `hijack_wall` and enqueue urgent self-heal.
    victim
        .apply_delta(RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorAdded {
                name: actor.to_string(),
                location: hijack_loc,
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: attacker_peer.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();

    let healed_local = victim
        .actor_state
        .local_actors
        .read_sync(actor, |_, l| l.clone())
        .expect("victim must keep its live local actor");
    assert_eq!(healed_local.peer_id, victim.peer_id);
    assert!(
        healed_local.claim_stamp.wall_time_ns > hijack_wall,
        "victim self-heal must re-sign strictly above attacker's hijack wall_time_ns"
    );
    assert!(healed_local.claim_stamp.verify_signature(actor));

    let urgent_heal = {
        let state = victim.gossip_state.lock().await;
        state
            .urgent_changes
            .iter()
            .chain(state.pending_changes.iter())
            .find(|c| matches!(c, RegistryChange::ActorAdded { name, .. } if name == actor))
            .cloned()
            .expect("third-party hijack must enqueue self-heal delta")
    };

    // Delivering Victim's self-heal restores Peer B back to Victim.
    peer_b
        .apply_delta(RegistryDelta {
            since_sequence: 1,
            current_sequence: 2,
            changes: vec![urgent_heal],
            sender_peer_id: victim.peer_id.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        })
        .await
        .unwrap();
    assert_eq!(
        read_known(&peer_b, actor).map(|l| l.peer_id),
        Some(victim.peer_id.clone()),
        "victim's signed self-heal must overwrite attacker's hijack on peers"
    );

    // Also verify FullSync hijack self-heal path on a second local actor.
    let actor2 = "svc/ledger";
    let loc2 = RemoteActorLocation::new_with_peer(addr(46_111), victim.peer_id.clone());
    victim
        .register_actor(actor2.to_string(), loc2)
        .await
        .unwrap();
    let initial2 = victim
        .actor_state
        .local_actors
        .read_sync(actor2, |_, l| l.clone())
        .unwrap();
    {
        let mut state = victim.gossip_state.lock().await;
        state.pending_changes.clear();
        state.urgent_changes.clear();
    }
    let hijack_wall2 = initial2.claim_stamp.wall_time_ns.saturating_add(10_000_000);
    let mut hijack_loc2 = RemoteActorLocation::new_with_peer(addr(46_199), attacker_peer.clone());
    hijack_loc2.sign_claim(&attacker_kp, actor2, hijack_wall2, [0xBBu8; 16], 2);

    victim
        .merge_full_sync(
            HashMap::from([(actor2.to_string(), hijack_loc2)]),
            HashMap::new(),
            attacker_peer,
            addr(46_199),
            1,
            current_timestamp(),
        )
        .await;

    let healed2 = victim
        .actor_state
        .local_actors
        .read_sync(actor2, |_, l| l.clone())
        .unwrap();
    assert!(
        healed2.claim_stamp.wall_time_ns > hijack_wall2,
        "FullSync third-party hijack must also trigger immediate local self-heal"
    );

    victim.shutdown().await;
    peer_b.shutdown().await;
}

/// (3) REM-REG-P1-04: Multi-hop same-`PeerId` restart recovery after
/// `0.0.0.0:port` NAT IP substitution, plus port-tamper rejection on relays.
#[tokio::test]
async fn multi_hop_same_peer_id_restart_recovery_after_wildcard_nat_substitution() {
    let actor = "svc/wildcard-nat";
    let wildcard_bind: SocketAddr = "0.0.0.0:19420".parse().unwrap();
    let nat_source_boot1: SocketAddr = "10.20.30.40:54321".parse().unwrap();
    let nat_source_boot2: SocketAddr = "10.20.30.41:55555".parse().unwrap();

    let owner_boot1 = GossipRegistry::<()>::new(wildcard_bind, test_config("r3-nat-owner"));
    let hop1 = GossipRegistry::<()>::new(addr(46_121), test_config("r3-nat-hop1"));
    let hop2 = GossipRegistry::<()>::new(addr(46_122), test_config("r3-nat-hop2"));

    // Boot 1 registers with wildcard `0.0.0.0:19420`.
    let loc1 = RemoteActorLocation::new_with_peer(wildcard_bind, owner_boot1.peer_id.clone());
    owner_boot1
        .register_actor(actor.to_string(), loc1)
        .await
        .unwrap();
    let signed_boot1 = owner_boot1
        .actor_state
        .local_actors
        .read_sync(actor, |_, l| l.clone())
        .unwrap();
    assert_eq!(signed_boot1.claim_stamp.signed_ip_kind, SIGNED_IP_KIND_NONE);
    assert_eq!(signed_boot1.claim_stamp.signed_port, 19420);

    // Hop 1 receives directly from owner_boot1 over NAT and repairs IP to 10.20.30.40:19420.
    hop1.apply_delta_from(
        RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorAdded {
                name: actor.to_string(),
                location: signed_boot1.clone(),
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: owner_boot1.peer_id.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        },
        Some(nat_source_boot1),
        None,
    )
    .await
    .unwrap();
    let repaired_boot1 = read_known(&hop1, actor).expect("hop1 must accept wildcard owner claim");
    assert_eq!(repaired_boot1.address, "10.20.30.40:19420");

    // A malicious relay tampering with the port (19420 -> 19999) MUST be rejected at Hop 2.
    let mut tampered = repaired_boot1.clone();
    tampered.address = "10.20.30.40:19999".to_string();
    hop2.apply_delta(RegistryDelta {
        since_sequence: 0,
        current_sequence: 1,
        changes: vec![RegistryChange::ActorAdded {
            name: actor.to_string(),
            location: tampered,
            priority: RegistrationPriority::Normal,
        }],
        sender_peer_id: hop1.peer_id.clone(),
        wall_clock_time: current_timestamp(),
        precise_timing_nanos: 0,
    })
    .await
    .unwrap();
    assert!(
        read_known(&hop2, actor).is_none(),
        "hop2 must reject relayed wildcard claim whose port was tampered"
    );

    // Honest Hop 1 relays repaired 10.20.30.40:19420 to Hop 2 -> signature STILL verifies!
    hop2.apply_delta(RegistryDelta {
        since_sequence: 0,
        current_sequence: 1,
        changes: vec![RegistryChange::ActorAdded {
            name: actor.to_string(),
            location: repaired_boot1.clone(),
            priority: RegistrationPriority::Normal,
        }],
        sender_peer_id: hop1.peer_id.clone(),
        wall_clock_time: current_timestamp(),
        precise_timing_nanos: 0,
    })
    .await
    .unwrap();
    assert_eq!(
        read_known(&hop2, actor).map(|l| l.address),
        Some("10.20.30.40:19420".to_string()),
        "hop2 must accept repaired wildcard claim relayed by hop1"
    );

    // Observer reaps Boot 1, installing a PeerDeath tombstone on BOTH Hop 1 and Hop 2.
    let peer_death_stamp = ActorClaimStamp::unsigned_peer_death(
        owner_boot1.peer_id.to_node_id(),
        repaired_boot1.claim_stamp.wall_time_ns,
        repaired_boot1.claim_stamp.boot_id,
        repaired_boot1.claim_stamp.seq,
    );
    for node in [&hop1, &hop2] {
        let _ = node.actor_state.known_actors.remove_sync(actor);
        let _ = node.actor_state.removed_actors.upsert_sync(
            actor.to_string(),
            RemovedActorTombstone {
                claim_stamp: peer_death_stamp,
                removed_at: current_timestamp(),
                removed_at_instant: Instant::now(),
                kind: TombstoneKind::PeerDeath,
                owner_node_id: Some(owner_boot1.peer_id.to_node_id()),
                owner_session_epoch: None,
            },
        );
    }

    // Boot 2 restarts with the SAME PeerId (fresh RemoteBootId) and wildcard bind!
    let owner_boot2 = GossipRegistry::<()>::new(wildcard_bind, test_config("r3-nat-owner"));
    assert_eq!(owner_boot2.peer_id, owner_boot1.peer_id);
    assert_ne!(owner_boot2.boot_id, owner_boot1.boot_id);
    let loc2 = RemoteActorLocation::new_with_peer(wildcard_bind, owner_boot2.peer_id.clone());
    owner_boot2
        .register_actor(actor.to_string(), loc2)
        .await
        .unwrap();
    let signed_boot2 = owner_boot2
        .actor_state
        .local_actors
        .read_sync(actor, |_, l| l.clone())
        .unwrap();

    // Hop 1 receives Boot 2 over a NEW NAT IP 10.20.30.41:55555 -> repairs to 10.20.30.41:19420.
    hop1.apply_delta_from(
        RegistryDelta {
            since_sequence: 0,
            current_sequence: 1,
            changes: vec![RegistryChange::ActorAdded {
                name: actor.to_string(),
                location: signed_boot2,
                priority: RegistrationPriority::Normal,
            }],
            sender_peer_id: owner_boot2.peer_id.clone(),
            wall_clock_time: current_timestamp(),
            precise_timing_nanos: 0,
        },
        Some(nat_source_boot2),
        None,
    )
    .await
    .unwrap();
    let repaired_boot2 =
        read_known(&hop1, actor).expect("hop1 must clear PeerDeath tombstone for Boot 2");
    assert_eq!(repaired_boot2.address, "10.20.30.41:19420");

    // Hop 1 relays Boot 2's repaired wildcard claim to Hop 2 -> Hop 2 clears PeerDeath too!
    hop2.apply_delta(RegistryDelta {
        since_sequence: 1,
        current_sequence: 2,
        changes: vec![RegistryChange::ActorAdded {
            name: actor.to_string(),
            location: repaired_boot2,
            priority: RegistrationPriority::Normal,
        }],
        sender_peer_id: hop1.peer_id.clone(),
        wall_clock_time: current_timestamp(),
        precise_timing_nanos: 0,
    })
    .await
    .unwrap();
    let hop2_recovered = read_known(&hop2, actor)
        .expect("hop2 must recover through PeerDeath tombstone on multi-hop Boot 2 relay");
    assert_eq!(hop2_recovered.address, "10.20.30.41:19420");
    assert!(!hop2.actor_state.removed_actors.contains_sync(actor));

    owner_boot1.shutdown().await;
    owner_boot2.shutdown().await;
    hop1.shutdown().await;
    hop2.shutdown().await;
}

/// (4) REM-REG-P1-06: `RoutedPubSub` MUST clamp inbound `hops_remaining = 255`
/// to `MAX_PUBSUB_HOPS` (16) so forwarded frames carry `hops_remaining = 15`,
/// AND when `route_provider` is `None`, MUST NOT blindly forward multi-hop
/// frames to connected peers without known interest in the topic.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn routed_pubsub_clamps_hops_remaining_255_and_blocks_blind_relay_without_route_provider()
-> Result<(), DynError> {
    struct CaptureHopsHandler {
        observed_hops: Arc<Mutex<Vec<u8>>>,
    }
    impl PubSubIngressHandler for CaptureHopsHandler {
        fn handle_pubsub_frame(
            &self,
            _authenticated_source_peer_id: &PeerId,
            payload: AlignedBytes,
        ) -> icanact_remote::Result<()> {
            let bytes = payload.as_ref();
            if bytes.len() >= 7 && &bytes[..4] == b"PSF1" {
                self.observed_hops.lock().unwrap().push(bytes[6]);
            }
            Ok(())
        }
    }

    let cfg = GossipConfig {
        gossip_interval: Duration::from_millis(50),
        cleanup_interval: Duration::from_secs(3600),
        ..Default::default()
    };

    let relay = start_tls_node("r3-pubsub-relay", cfg.clone()).await?;
    let dest = start_tls_node("r3-pubsub-dest", cfg.clone()).await?;
    let uninterested = start_tls_node("r3-pubsub-uninterested", cfg).await?;

    let relay_pubsub = RoutedPubSub::install(relay.registry.clone()).await;
    let dest_hops = Arc::new(Mutex::new(Vec::new()));
    let uninterested_hops = Arc::new(Mutex::new(Vec::new()));
    dest.registry
        .set_pubsub_ingress_handler(Arc::new(CaptureHopsHandler {
            observed_hops: Arc::clone(&dest_hops),
        }))
        .await;
    uninterested
        .registry
        .set_pubsub_ingress_handler(Arc::new(CaptureHopsHandler {
            observed_hops: Arc::clone(&uninterested_hops),
        }))
        .await;

    // Connect both `dest` and `uninterested` to `relay` over real loopback TLS.
    dest.bootstrap_non_blocking(vec![relay.registry.bind_addr])
        .await;
    uninterested
        .bootstrap_non_blocking(vec![relay.registry.bind_addr])
        .await;

    let dest_peer = dest.registry.peer_id.clone();
    let uninterested_peer = uninterested.registry.peer_id.clone();
    assert!(
        wait_until(Duration::from_secs(5), async || {
            relay.registry.get_stats().await.active_peers >= 2
        })
        .await,
        "both dest and uninterested must connect to relay"
    );

    let topic = topic_key("r3-hops-clamp-topic");
    let source = KeyPair::new_for_testing("r3-pubsub-origin").peer_id();
    let dests = vec![dest_peer.clone(), uninterested_peer.clone()];

    // Phase 1: Neither peer has registered interest in `topic`. With
    // `route_provider == None`, `relay` MUST drop both (no blind open relay!).
    let frame_no_interest = build_psf1_frame(topic, 7, 1001, &source, &source, 255, &dests, b"a");
    relay_pubsub.handle_pubsub_frame_borrowed(&source, &frame_no_interest)?;
    assert_eq!(
        relay_pubsub.stats().forwarded_frames,
        0,
        "relay without route_provider must not blindly forward to uninterested connected peers"
    );
    assert!(relay_pubsub.stats().route_miss_drops >= 2);

    // Phase 2: Register interest ONLY for `dest` on `topic` and refresh relay routes.
    let dest_interest_name = format!(
        "icanact/pubsub/interest/v1/{topic:016x}/{}",
        dest_peer.to_hex()
    );
    dest.register_with_priority(
        dest_interest_name.clone(),
        dest.registry.bind_addr,
        RegistrationPriority::Immediate,
    )
    .await?;
    assert!(
        wait_until(Duration::from_secs(5), async || {
            relay
                .registry
                .lookup_actor(&dest_interest_name)
                .await
                .is_some()
        })
        .await,
        "relay must learn dest's topic interest actor"
    );
    relay_pubsub.refresh_control_plane().await;

    // Inject crafted frame with `hops_remaining = 255` targeting BOTH peers.
    let frame_clamped = build_psf1_frame(topic, 7, 1002, &source, &source, 255, &dests, b"b");
    relay_pubsub.handle_pubsub_frame_borrowed(&source, &frame_clamped)?;

    assert_eq!(
        relay_pubsub.stats().forwarded_frames,
        1,
        "relay must forward ONLY to the peer with known interest in `topic`"
    );

    assert!(
        wait_until(Duration::from_secs(3), async || {
            !dest_hops.lock().unwrap().is_empty()
        })
        .await,
        "dest must receive the forwarded PSF1 frame"
    );
    assert_eq!(
        *dest_hops.lock().unwrap(),
        vec![MAX_PUBSUB_HOPS - 1],
        "inbound hops_remaining=255 must be clamped to MAX_PUBSUB_HOPS ({MAX_PUBSUB_HOPS}) before decrementing to {}",
        MAX_PUBSUB_HOPS - 1
    );
    assert!(
        uninterested_hops.lock().unwrap().is_empty(),
        "uninterested peer must not receive forwarded frames"
    );

    relay.shutdown_and_wait().await;
    dest.shutdown_and_wait().await;
    uninterested.shutdown_and_wait().await;
    Ok(())
}

/// (5) REMOTE-P0-3: Verify `ActorClaimStamp` is fixed-size, `Copy`, and
/// round-trips cleanly via zero-copy `rkyv::access`.
#[test]
fn actor_claim_stamp_is_fixed_size_copy_and_rkyv_round_trips() {
    fn assert_copy<T: Copy>() {}
    assert_copy::<ActorClaimStamp>();
    assert!(
        std::mem::size_of::<ActorClaimStamp>() <= 160,
        "ActorClaimStamp must stay compact fixed-size (got {} bytes)",
        std::mem::size_of::<ActorClaimStamp>()
    );

    let kp = KeyPair::new_for_testing("r3-stamp-rkyv");
    let concrete: SocketAddr = "10.0.0.5:9000".parse().unwrap();
    let stamp = ActorClaimStamp::sign_add(&kp, "svc/rkyv", concrete, 123_456, [9u8; 16], 42);
    let copied = stamp; // Copy without heap allocation
    assert_eq!(stamp, copied);

    let bytes = rkyv::to_bytes::<rkyv::rancor::Error>(&stamp).unwrap();
    let archived =
        rkyv::access::<<ActorClaimStamp as rkyv::Archive>::Archived, rkyv::rancor::Error>(&bytes)
            .unwrap();
    let restored: ActorClaimStamp =
        rkyv::deserialize::<ActorClaimStamp, rkyv::rancor::Error>(archived).unwrap();
    assert_eq!(restored, stamp);
    assert!(restored.verify_signature("svc/rkyv"));
    assert!(restored.matches_addr(concrete));
}
