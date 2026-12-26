//! Integration checks for shared per-`PeerId` live connection slots (§4.1)
//! and zero-copy archived decoding (§4.3d).

use icanact_remote::registry::{ActorMessageHandlerSync, ActorResponse};
use icanact_remote::typed::{decode_typed_archived, encode_typed};
use icanact_remote::{
    AlignedBytes, BuilderTlsBootstrap, GossipConfig, GossipRegistryHandle, KeyPair,
};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::time::{Duration, sleep};

const TEST_ACTOR_ID: u64 = 0xA4C4_0001;
const TEST_TYPE_HASH: u32 = 0xA4C4_0002;

struct EchoHandler;

impl ActorMessageHandlerSync for EchoHandler {
    fn handle_actor_message_sync(
        &self,
        actor_id: u64,
        type_hash: u32,
        payload: AlignedBytes,
        correlation_id: Option<u32>,
    ) -> icanact_remote::Result<Option<ActorResponse>> {
        if actor_id != TEST_ACTOR_ID || type_hash != TEST_TYPE_HASH || correlation_id.is_none() {
            return Ok(None);
        }
        let mut reply = Vec::with_capacity(7 + payload.as_ref().len());
        reply.extend_from_slice(b"ECHOED:");
        reply.extend_from_slice(payload.as_ref());
        Ok(Some(ActorResponse::from(reply)))
    }
}

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, Clone, PartialEq, Eq)]
struct ArchPayload {
    seq: u64,
    data: Vec<u8>,
}

icanact_remote::wire_type!(ArchPayload, "qa.arch.zero_copy.payload");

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn peer_keyed_ref_observes_new_peer_session_connection_without_relookup() {
    let addr_a: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let addr_b: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let (kp_a, kp_b) = ordered_pair("qa_arch_slot_a", "qa_arch_slot_b");
    let peer_b = kp_b.peer_id();
    let config = GossipConfig {
        gossip_interval: Duration::from_secs(300),
        peer_supervisor_interval: Duration::from_secs(300),
        ..Default::default()
    };

    let node_a = GossipRegistryHandle::new_with_transport_stack(
        addr_a,
        kp_a.to_secret_key(),
        Some(config.clone()),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();
    let node_b = GossipRegistryHandle::new_with_transport_stack(
        addr_b,
        kp_b.to_secret_key(),
        Some(config),
        BuilderTlsBootstrap,
    )
    .await
    .unwrap();

    node_b
        .registry
        .set_actor_message_handler_sync(Arc::new(EchoHandler))
        .await;

    node_a
        .add_peer(&peer_b)
        .await
        .connect(&node_b.registry.bind_addr)
        .await
        .unwrap();
    sleep(Duration::from_millis(200)).await;

    let remote_ref = node_a.lookup_peer(&peer_b).await.expect("lookup_peer");
    let first_reply = remote_ref
        .ask_actor_frame(
            TEST_ACTOR_ID,
            TEST_TYPE_HASH,
            bytes::Bytes::from_static(b"one"),
            Duration::from_secs(5),
        )
        .await
        .expect("initial ask");
    assert_eq!(first_reply.as_ref(), b"ECHOED:one");

    let initial_boot = remote_ref.connection_ref().and_then(|c| c.remote_boot_id());
    assert!(initial_boot.is_some());

    // Disconnect and re-establish at the registry level WITHOUT touching `remote_ref`.
    assert!(node_a.disconnect_peer_connection(&peer_b));
    sleep(Duration::from_millis(100)).await;
    node_a
        .add_peer(&peer_b)
        .await
        .connect(&node_b.registry.bind_addr)
        .await
        .unwrap();
    sleep(Duration::from_millis(200)).await;

    // `remote_ref` must observe the newly published session immediately via `peer_live_slot`.
    let live_conn = remote_ref
        .connection_ref()
        .expect("peer-keyed ref must see new live session");
    assert!(
        !live_conn.is_closed(),
        "peer-keyed ref must automatically observe open replacement connection"
    );
    let second_reply = remote_ref
        .ask_actor_frame(
            TEST_ACTOR_ID,
            TEST_TYPE_HASH,
            bytes::Bytes::from_static(b"two"),
            Duration::from_secs(5),
        )
        .await
        .expect("ask after session swap should succeed immediately");
    assert_eq!(second_reply.as_ref(), b"ECHOED:two");

    // Verify RoutedPubSub also stays healthy against the same shared session slot.
    let pubsub = icanact_remote::RoutedPubSub::install(Arc::clone(&node_a.registry)).await;
    let stats = pubsub.stats();
    assert_eq!(stats.decode_drops, 0);

    node_a.shutdown_and_wait().await;
    node_b.shutdown_and_wait().await;
}

#[test]
fn archived_bytes_round_trips_via_zero_copy_without_double_check() {
    let input = ArchPayload {
        seq: 42,
        data: vec![7u8; 128],
    };
    let encoded = encode_typed(&input).expect("encode_typed");
    let archived = decode_typed_archived::<ArchPayload>(encoded).expect("decode_typed_archived");
    let view1 = archived.archived().expect("first archived view");
    let view2 = archived.archived().expect("second archived view");
    assert_eq!(view1.seq.to_native(), 42);
    assert_eq!(view1.data.as_slice(), &[7u8; 128]);
    assert_eq!(
        view1 as *const _ as usize, view2 as *const _ as usize,
        "repeated archived() calls must return the same zero-copy pointer"
    );
}
