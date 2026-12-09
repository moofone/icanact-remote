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
