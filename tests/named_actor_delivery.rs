use bytes::Bytes;
use icanact_remote::{
    AlignedBytes,
    registry::{ActorMessageHandlerSync, ActorResponse},
};
use icanact_remote::{
    BuilderTlsBootstrap, GossipConfig, GossipRegistryHandle, KeyPair, RegistrationPriority,
};
use std::sync::Arc;
use tokio::time::{Duration, timeout};

const ECHO_ACTOR: u64 = 42;
const ECHO_TYPE: u32 = 7;

struct Echo(Arc<tokio::sync::Notify>);
impl ActorMessageHandlerSync for Echo {
    fn handle_actor_message_sync(
        &self,
        actor: u64,
        message_type: u32,
        payload: AlignedBytes,
        correlation: Option<u32>,
    ) -> icanact_remote::Result<Option<ActorResponse>> {
        if (actor, message_type) != (ECHO_ACTOR, ECHO_TYPE) {
            return Err(icanact_remote::GossipError::ActorNotFound(
                actor.to_string(),
            ));
        }
        if correlation.is_some() {
            Ok(Some(ActorResponse::Aligned(payload)))
        } else {
            assert_eq!(payload.as_ref(), b"hello");
            self.0.notify_one();
            Ok(None)
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn named_service_delivers_tell_and_replies_to_addressed_ask() -> icanact_remote::Result<()> {
    let key_a = KeyPair::new_for_testing("node-a");
    let key_b = KeyPair::new_for_testing("node-b");
    let peer_b_id = key_b.peer_id();

    let a = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        key_a.to_secret_key(),
        Some(GossipConfig::default()),
        BuilderTlsBootstrap,
    )
    .await?;

    let b = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        key_b.to_secret_key(),
        Some(GossipConfig::default()),
        BuilderTlsBootstrap,
    )
    .await?;

    let peer_b = a.add_peer(&peer_b_id).await;
    peer_b.connect(&b.registry.bind_addr).await?;

    let delivered = Arc::new(tokio::sync::Notify::new());
    b.registry
        .set_actor_message_handler_sync(Arc::new(Echo(delivered.clone())))
        .await;
    b.register_urgent(
        "echo_service".to_string(),
        b.registry.bind_addr,
        RegistrationPriority::Immediate,
    )
    .await?;

    let actor_ref = timeout(Duration::from_secs(5), async {
        loop {
            let revision = a.registry.actor_directory_revision();
            if let Some(reference) = a.lookup("echo_service").await {
                break reference;
            }
            a.registry.wait_for_actor_directory_change(revision).await;
        }
    })
    .await
    .map_err(|_| icanact_remote::GossipError::Timeout)?;
    actor_ref
        .tell_actor_frame(ECHO_ACTOR, ECHO_TYPE, Bytes::from_static(b"hello"))
        .await?;
    timeout(Duration::from_secs(2), delivered.notified())
        .await
        .expect("tell reached echo handler");
    let response = actor_ref
        .ask_actor_frame(
            ECHO_ACTOR,
            ECHO_TYPE,
            Bytes::from_static(b"request"),
            Duration::from_secs(2),
        )
        .await?;
    assert_eq!(response.as_ref(), b"request");

    a.shutdown_and_wait().await;
    b.shutdown_and_wait().await;
    Ok(())
}
