use futures::{future::BoxFuture, poll};
use icanact_remote::{
    GossipConfig, KeyPair, PeerId,
    registry::{GossipRegistry, PeerDisconnectHandler},
};
use std::{
    net::SocketAddr,
    sync::{Arc, Mutex, mpsc},
    time::Duration,
};
use tokio::runtime::Builder;

fn addr(port: u16) -> SocketAddr {
    ([127, 0, 0, 1], port).into()
}

fn registry() -> GossipRegistry {
    GossipRegistry::new(
        addr(8100),
        GossipConfig {
            key_pair: Some(KeyPair::new_for_testing("callback-lifecycle")),
            ..Default::default()
        },
    )
}

struct Observer(tokio::sync::mpsc::UnboundedSender<(SocketAddr, tokio::runtime::Id)>);
impl PeerDisconnectHandler for Observer {
    fn handle_peer_disconnect(&self, addr: SocketAddr, _: Option<PeerId>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.0
                .send((addr, tokio::runtime::Handle::current().id()))
                .unwrap();
        })
    }
}

#[test]
fn notifications_run_on_the_registry_runtime_after_the_caller_exits() {
    let owner = Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let caller = Builder::new_current_thread().enable_all().build().unwrap();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let registry = owner.block_on(async {
        let registry = registry();
        registry
            .set_peer_disconnect_handler(Arc::new(Observer(tx)))
            .await;
        registry
    });
    caller
        .block_on(registry.handle_peer_connection_failure(addr(8101), None))
        .unwrap();
    drop(caller);
    owner.block_on(async {
        registry
            .handle_peer_connection_failure(addr(8102), None)
            .await
            .unwrap();
        for port in [8101, 8102] {
            let seen = tokio::time::timeout(Duration::from_secs(2), rx.recv())
                .await
                .unwrap();
            assert_eq!(seen, Some((addr(port), owner.handle().id())));
        }
        registry.shutdown().await;
    });
}

#[test]
fn first_notification_survives_a_move_after_the_registry_runtime_exits() {
    let owner = Builder::new_current_thread().enable_all().build().unwrap();
    let registry = owner.block_on(async { registry() });
    drop(owner);

    let current = Builder::new_current_thread().enable_all().build().unwrap();
    current.block_on(async {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        registry
            .set_peer_disconnect_handler(Arc::new(Observer(tx)))
            .await;
        registry
            .handle_peer_connection_failure(addr(8101), None)
            .await
            .unwrap();
        let seen = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap();
        assert_eq!(seen, Some((addr(8101), current.handle().id())));
        registry.shutdown().await;
    });
}

struct HeldCallback {
    entered: tokio::sync::Notify,
    release: Mutex<mpsc::Receiver<()>>,
}
impl PeerDisconnectHandler for HeldCallback {
    fn handle_peer_disconnect(&self, _: SocketAddr, _: Option<PeerId>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            self.entered.notify_one();
            self.release
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(10))
                .unwrap();
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_shutdown_still_joins_when_the_first_waiter_is_cancelled() {
    let registry = registry();
    let (release, rx) = mpsc::channel();
    let gate = Arc::new(HeldCallback {
        entered: Default::default(),
        release: Mutex::new(rx),
    });
    registry.set_peer_disconnect_handler(gate.clone()).await;
    registry
        .handle_peer_connection_failure(addr(8101), None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), gate.entered.notified())
        .await
        .unwrap();
    let mut first = Box::pin(registry.shutdown());
    assert!(poll!(&mut first).is_pending());
    let mut second = Box::pin(registry.shutdown());
    assert!(poll!(&mut second).is_pending());
    drop(first);
    assert!(poll!(&mut second).is_pending());
    release.send(()).unwrap();
    tokio::time::timeout(Duration::from_secs(2), second)
        .await
        .unwrap();
}

#[test]
fn routing_owner_survives_an_idle_then_closed_first_caller_runtime() {
    let registry = registry();
    let first = Builder::new_current_thread().enable_all().build().unwrap();
    let second = Builder::new_current_thread().enable_all().build().unwrap();
    let configure = |port| {
        let registry = &registry;
        async move {
            let peer = KeyPair::new_for_testing(format!("owner-{port}")).peer_id();
            tokio::time::timeout(
                Duration::from_secs(2),
                registry.configure_peer(peer.clone(), addr(port)),
            )
            .await
            .expect("ownership mailbox must keep making progress");
            assert_eq!(registry.registry_owner.routes_to(&addr(port)), Some(peer));
        }
    };
    first.block_on(configure(8251));
    second.block_on(configure(8252));
    drop(first);
    second.block_on(configure(8253));
    second.block_on(registry.shutdown());
}

#[tokio::test]
async fn a_yielding_disconnect_callback_cannot_delay_another_peer() {
    struct Observer {
        started: tokio::sync::Notify,
        release: tokio::sync::Notify,
        seen: tokio::sync::mpsc::UnboundedSender<SocketAddr>,
    }
    impl PeerDisconnectHandler for Observer {
        fn handle_peer_disconnect(&self, peer: SocketAddr, _: Option<PeerId>) -> BoxFuture<'_, ()> {
            Box::pin(async move {
                if peer == addr(8261) {
                    self.started.notify_one();
                    self.release.notified().await;
                }
                self.seen.send(peer).unwrap();
            })
        }
    }
    let registry = registry();
    let (seen, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let handler = Arc::new(Observer {
        started: Default::default(),
        release: Default::default(),
        seen,
    });
    registry.set_peer_disconnect_handler(handler.clone()).await;
    registry
        .handle_peer_connection_failure(addr(8261), None)
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), handler.started.notified())
        .await
        .unwrap();
    registry
        .handle_peer_connection_failure(addr(8262), None)
        .await
        .unwrap();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap(),
        Some(addr(8262))
    );
    handler.release.notify_one();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap(),
        Some(addr(8261))
    );
    registry.shutdown().await;
}
