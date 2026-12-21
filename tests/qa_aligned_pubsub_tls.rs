use std::sync::{Arc, Mutex};
use std::time::Duration;

use icanact_remote::aligned::{
    AlignedBuffer, AlignedBytes, AlignedBytesPool, PAYLOAD_ALIGNMENT, PooledAlignedBuffer,
};
use icanact_remote::pubsub::{PubSubDeliveryPolicy, PubSubScope, RoutedPubSub, topic_key};
use icanact_remote::tls::{TlsConfig, name as tls_name};
use icanact_remote::{
    GossipConfig, KeyPair, SecretKey, WireType, decode_typed, encode_typed, wire_type,
};

#[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
struct QaAlignedMsg {
    id: u128,
    seq: u64,
    payload: Vec<u8>,
}

wire_type!(QaAlignedMsg, "qa_aligned_pubsub_tls::QaAlignedMsg");

#[test]
fn qa_empty_aligned_bytes_preserve_16_byte_alignment_end_to_end() {
    let pool = Arc::new(AlignedBytesPool::new(1));
    let _held = pool.get_buffer(64);
    assert_eq!(pool.available_count(), 0);

    // Exhausted pool 0-len -> AlignedBytes -> Bytes -> AlignedBytes round-trip.
    let empty =
        AlignedBytes::from_pooled_buffer(PooledAlignedBuffer::with_len(0, Arc::clone(&pool)));
    assert_eq!(empty.as_ref().as_ptr() as usize % PAYLOAD_ALIGNMENT, 0);
    let as_bytes = empty.into_bytes();
    assert_eq!(as_bytes.as_ptr() as usize % PAYLOAD_ALIGNMENT, 0);
    let rewrapped = AlignedBytes::from_bytes(as_bytes).expect("round-trip empty aligned bytes");
    assert_eq!(rewrapped.as_ref().as_ptr() as usize % PAYLOAD_ALIGNMENT, 0);

    // Zero-capacity AlignedBuffer must not panic.
    let from_vec = AlignedBytes::from_aligned_vec(AlignedBuffer::with_capacity(0));
    assert_eq!(from_vec.as_ref().as_ptr() as usize % PAYLOAD_ALIGNMENT, 0);
}

#[test]
fn qa_decode_typed_accepts_unaligned_buffers_without_error() {
    let msg = QaAlignedMsg {
        id: 0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10,
        seq: 77,
        payload: vec![0xcd; 512],
    };
    let wire = encode_typed(&msg).expect("encode_typed");
    let required = std::mem::align_of::<<QaAlignedMsg as rkyv::Archive>::Archived>();
    assert!(required > 1);

    let mut shifted = vec![0u8; wire.len() + required];
    let offset = (0..required)
        .find(|off| !(shifted.as_ptr() as usize + off + 16).is_multiple_of(required))
        .expect("find unaligned offset");
    shifted[offset..offset + wire.len()].copy_from_slice(&wire);

    let decoded: QaAlignedMsg =
        decode_typed(&shifted[offset..offset + wire.len()]).expect("decode unaligned typed slice");
    assert_eq!(decoded, msg);
}

#[test]
fn qa_tls_name_strict_suffix_and_explicit_ring_provider() {
    let key = SecretKey::generate();
    let node_id = key.public();
    let encoded = tls_name::encode(&node_id);
    let label = encoded
        .strip_suffix(".icanact.invalid")
        .expect("canonical suffix");

    assert_eq!(tls_name::decode(&encoded), Some(node_id));
    assert_eq!(tls_name::decode(label), Some(node_id));
    assert_eq!(tls_name::decode(&format!("{label}.attacker.com")), None);
    assert_eq!(tls_name::decode(&format!("{label}..icanact.invalid")), None);
    assert_eq!(tls_name::decode(&format!("{label}.icanact.invalid.")), None);

    let tls = TlsConfig::new(key).expect("TlsConfig::new with explicit ring provider");
    assert_eq!(tls.node_id, node_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qa_pubsub_typed_pooled_round_trip_and_panic_isolation() {
    let cfg = GossipConfig {
        key_pair: Some(KeyPair::new_for_testing("qa-aligned-pubsub-tls")),
        ..Default::default()
    };
    let registry = Arc::new(icanact_remote::registry::GossipRegistry::<()>::new(
        "127.0.0.1:0".parse().unwrap(),
        cfg,
    ));
    let pubsub = RoutedPubSub::install(registry).await;
    let topic = topic_key("qa/aligned/pubsub/tls");

    let received = Arc::new(Mutex::new(Vec::<QaAlignedMsg>::new()));
    let received_cb = Arc::clone(&received);
    let _sub = pubsub.subscribe_bytes(topic, QaAlignedMsg::TYPE_HASH, move |bytes| {
        let msg: QaAlignedMsg = decode_typed(bytes.as_ref()).expect("decode_typed");
        if msg.seq == 1 {
            panic!("intentional first-message panic");
        }
        received_cb.lock().unwrap().push(msg);
    });

    let msg1 = QaAlignedMsg {
        id: 1,
        seq: 1,
        payload: vec![1; 64],
    };
    let msg2 = QaAlignedMsg {
        id: 2,
        seq: 2,
        payload: vec![2; 512],
    };

    pubsub
        .publish_typed(
            topic,
            &msg1,
            PubSubScope::LocalOnly,
            PubSubDeliveryPolicy::default(),
        )
        .expect("publish msg1");
    pubsub
        .publish_typed(
            topic,
            &msg2,
            PubSubScope::LocalOnly,
            PubSubDeliveryPolicy::default(),
        )
        .expect("publish msg2");

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if received.lock().unwrap().len() == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("second message must arrive after first callback panicked");

    assert_eq!(received.lock().unwrap().as_slice(), &[msg2]);
}
