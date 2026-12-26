mod framing;

use super::*;
use crate::KeyPair;
use crate::transport::RegistryTransportBootstrap;
use std::net::SocketAddr;
use std::sync::atomic::AtomicBool;
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};

#[derive(Debug, Clone, Copy, Default)]
struct TestTlsBootstrap;
struct TestNoopBootstrap;
struct TestRecoveringBootstrap;

impl RegistryTransportBootstrap for TestTlsBootstrap {
    fn stack_name(&self) -> &'static str {
        "test+tls"
    }

    fn prepare_config(
        &self,
        secret_key: &crate::SecretKey,
        config: &mut GossipConfig,
    ) -> Result<()> {
        let derived_keypair = secret_key.to_keypair();
        match config.key_pair.as_ref() {
            Some(existing) => {
                if existing.peer_id() != derived_keypair.peer_id() {
                    return Err(GossipError::InvalidKeyPair(
                        "GossipConfig.key_pair does not match TLS secret key".to_string(),
                    ));
                }
            }
            None => {
                config.key_pair = Some(derived_keypair);
            }
        }
        Ok(())
    }

    fn configure_registry(
        &self,
        registry: &mut crate::registry::GossipRegistry,
        secret_key: crate::SecretKey,
    ) -> Result<()> {
        registry.enable_tls(secret_key)
    }
}

impl RegistryTransportBootstrap for TestNoopBootstrap {
    fn stack_name(&self) -> &'static str {
        "test+noop"
    }

    fn prepare_config(
        &self,
        secret_key: &crate::SecretKey,
        config: &mut GossipConfig,
    ) -> Result<()> {
        let derived_keypair = secret_key.to_keypair();
        match config.key_pair.as_ref() {
            Some(existing) => {
                if existing.peer_id() != derived_keypair.peer_id() {
                    return Err(GossipError::InvalidKeyPair(
                        "GossipConfig.key_pair does not match secret key".to_string(),
                    ));
                }
            }
            None => {
                config.key_pair = Some(derived_keypair);
            }
        }
        Ok(())
    }

    fn configure_registry(
        &self,
        _registry: &mut crate::registry::GossipRegistry,
        _secret_key: crate::SecretKey,
    ) -> Result<()> {
        Ok(())
    }
}

impl RegistryTransportBootstrap for TestRecoveringBootstrap {
    fn stack_name(&self) -> &'static str {
        "test+recovering"
    }

    fn connection_recovery_policy(&self) -> Option<crate::ConnectionRecoveryPolicy> {
        Some(crate::ConnectionRecoveryPolicy::aggressive_ask_timeout_recovery())
    }

    fn prepare_config(
        &self,
        secret_key: &crate::SecretKey,
        config: &mut GossipConfig,
    ) -> Result<()> {
        TestNoopBootstrap.prepare_config(secret_key, config)
    }

    fn configure_registry(
        &self,
        registry: &mut crate::registry::GossipRegistry,
        secret_key: crate::SecretKey,
    ) -> Result<()> {
        TestNoopBootstrap.configure_registry(registry, secret_key)
    }
}

fn test_cfg() -> GossipConfig {
    GossipConfig {
        gossip_interval: Duration::from_millis(25),
        ask_window: 1024,
        ..Default::default()
    }
}

/// B2b: accepted-connection setup tasks must have an owner that is joined
/// by `shutdown_and_wait`. The setup body is injected so the tests can park
/// it before publication and observe its destruction with a local probe
/// (never process-wide task totals).
mod setup_ownership {
    use super::*;
    use futures::future::BoxFuture;
    use std::sync::atomic::AtomicUsize;
    use tokio::sync::{mpsc, watch};

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Mode {
        ParkAll,
        /// The first accepted connection parks; later ones finish at once.
        ParkFirst,
    }

    struct SetupProbe {
        mode: Mode,
        /// Futures created and not yet destroyed (includes the stream and
        /// the handshake permit they own).
        live: AtomicUsize,
        /// Futures destroyed, by completion or by cancellation.
        destroyed: AtomicUsize,
        accepted: AtomicUsize,
        entered_tx: mpsc::UnboundedSender<()>,
        release_tx: watch::Sender<bool>,
    }

    struct Destroyed(Arc<SetupProbe>);

    impl Drop for Destroyed {
        fn drop(&mut self) {
            self.0.live.fetch_sub(1, Ordering::SeqCst);
            self.0.destroyed.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl SetupProbe {
        fn new(mode: Mode) -> (Arc<Self>, mpsc::UnboundedReceiver<()>) {
            let (entered_tx, entered_rx) = mpsc::unbounded_channel();
            let (release_tx, _) = watch::channel(false);
            (
                Arc::new(Self {
                    mode,
                    live: AtomicUsize::new(0),
                    destroyed: AtomicUsize::new(0),
                    accepted: AtomicUsize::new(0),
                    entered_tx,
                    release_tx,
                }),
                entered_rx,
            )
        }

        fn live(&self) -> usize {
            self.live.load(Ordering::SeqCst)
        }

        fn destroyed(&self) -> usize {
            self.destroyed.load(Ordering::SeqCst)
        }

        fn setup(
            self: &Arc<Self>,
        ) -> impl Fn(
            TcpStream,
            SocketAddr,
            Arc<GossipRegistry>,
            tokio::sync::OwnedSemaphorePermit,
        ) -> BoxFuture<'static, ()>
        + Send
        + 'static {
            let probe = Arc::clone(self);
            move |stream, _peer, _registry, permit| {
                // Counted at creation so a future aborted before its first
                // poll is still accounted for when it is destroyed.
                probe.live.fetch_add(1, Ordering::SeqCst);
                let guard = Destroyed(Arc::clone(&probe));
                let probe = Arc::clone(&probe);
                Box::pin(async move {
                    let _guard = guard;
                    let _stream = stream;
                    let _permit = permit;
                    let nth = probe.accepted.fetch_add(1, Ordering::SeqCst);
                    let _ = probe.entered_tx.send(());
                    let park = match probe.mode {
                        Mode::ParkAll => true,
                        Mode::ParkFirst => nth == 0,
                    };
                    if park {
                        // Parked before publication: only cancellation or
                        // the explicit release ends this future.
                        let mut rx = probe.release_tx.subscribe();
                        let _ = rx.wait_for(|released| *released).await;
                    }
                })
            }
        }
    }

    async fn start(
        seed: &str,
        probe: &Arc<SetupProbe>,
    ) -> crate::Result<GossipRegistryHandle<TestNoopBootstrap>> {
        let keypair = crate::KeyPair::new_for_testing(seed);
        GossipRegistryHandle::start_with_connection_setup(
            "127.0.0.1:0".parse().unwrap(),
            keypair.to_secret_key(),
            Some(test_cfg()),
            TestNoopBootstrap,
            probe.setup(),
        )
        .await
    }

    async fn next_entry(entered: &mut mpsc::UnboundedReceiver<()>) {
        tokio::time::timeout(Duration::from_secs(10), entered.recv())
            .await
            .expect("backstop: setup future never entered")
            .expect("probe channel closed");
    }

    async fn wait_until(what: &str, mut cond: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !cond() {
            assert!(
                Instant::now() < deadline,
                "backstop: timed out waiting for {what}"
            );
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    async fn assert_peer_closed(client: &mut TcpStream) {
        let mut buf = [0u8; 1];
        let read = tokio::time::timeout(Duration::from_secs(10), client.read(&mut buf))
            .await
            .expect("backstop: accepted socket was not closed");
        assert!(
            matches!(read, Ok(0) | Err(_)),
            "the accepted socket must be closed once shutdown_and_wait returns"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_and_wait_joins_parked_setup_task() -> crate::Result<()> {
        let (probe, mut entered) = SetupProbe::new(Mode::ParkAll);
        let handle = start("b2b-parked-join", &probe).await?;
        let mut client = TcpStream::connect(handle.registry.bind_addr).await?;
        next_entry(&mut entered).await;
        assert_eq!(probe.live(), 1, "setup future must be parked and live");

        // Shutdown is requested while the setup future is parked.
        handle.shutdown_and_wait().await;

        assert_eq!(
            probe.live(),
            0,
            "shutdown_and_wait reported success while a setup task (and the stream and \
             handshake permit it owns) was still live"
        );
        assert_eq!(probe.destroyed(), 1);
        assert_peer_closed(&mut client).await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn repeated_start_stop_leaves_no_live_setup_tasks() -> crate::Result<()> {
        let (probe, mut entered) = SetupProbe::new(Mode::ParkAll);
        for round in 1..=5usize {
            let handle = start(&format!("b2b-repeat-{round}"), &probe).await?;
            let mut client = TcpStream::connect(handle.registry.bind_addr).await?;
            next_entry(&mut entered).await;
            assert_eq!(probe.live(), 1);
            handle.shutdown_and_wait().await;
            assert_eq!(
                probe.live(),
                0,
                "round {round}: setup task outlived shutdown"
            );
            assert_eq!(probe.destroyed(), round);
            assert_peer_closed(&mut client).await;
        }
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn completed_setup_tasks_are_reaped_while_listener_runs() -> crate::Result<()> {
        let (probe, mut entered) = SetupProbe::new(Mode::ParkFirst);
        let handle = start("b2b-reap-running", &probe).await?;
        let addr = handle.registry.bind_addr;

        // One parked child stays owned; every later child completes.
        let _parked = TcpStream::connect(addr).await?;
        next_entry(&mut entered).await;
        let mut finishing = Vec::new();
        for _ in 0..24 {
            finishing.push(TcpStream::connect(addr).await?);
            next_entry(&mut entered).await;
        }

        wait_until("finished setup tasks to be reaped", || {
            handle.tracked_setup_tasks() == 1
        })
        .await;
        assert_eq!(probe.live(), 1, "only the parked child is still live");
        assert_eq!(probe.destroyed(), 24);
        assert!(
            !*probe.release_tx.borrow(),
            "the parked child was never released: it must still be owned, not reaped"
        );

        handle.shutdown_and_wait().await;
        assert_eq!(probe.live(), 0);
        assert_eq!(probe.destroyed(), 25);
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn early_error_setup_tasks_are_reaped_and_server_keeps_accepting() -> crate::Result<()> {
        // Production setup body: with no TLS configured `handle_connection`
        // returns early (the early-error path) and releases stream + permit.
        let keypair = crate::KeyPair::new_for_testing("b2b-early-error");
        let mut config = test_cfg();
        config.max_inflight_inbound_handshakes = 1;
        let handle = GossipRegistryHandle::<TestNoopBootstrap>::new_with_transport_stack(
            "127.0.0.1:0".parse().unwrap(),
            keypair.to_secret_key(),
            Some(config),
            TestNoopBootstrap,
        )
        .await?;
        let addr = handle.registry.bind_addr;
        for _ in 0..8 {
            let mut client = TcpStream::connect(addr).await?;
            assert_peer_closed(&mut client).await;
        }
        wait_until("failed setup tasks to be reaped", || {
            handle.tracked_setup_tasks() == 0
        })
        .await;
        handle.shutdown_and_wait().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn normal_completion_then_shutdown_has_nothing_left_to_join() -> crate::Result<()> {
        let (probe, mut entered) = SetupProbe::new(Mode::ParkAll);
        let handle = start("b2b-normal-completion", &probe).await?;
        let _client = TcpStream::connect(handle.registry.bind_addr).await?;
        next_entry(&mut entered).await;
        // Normal completion: the setup future returns on its own.
        probe.release_tx.send_replace(true);
        wait_until("setup task to complete and be reaped", || {
            probe.live() == 0 && handle.tracked_setup_tasks() == 0
        })
        .await;
        assert_eq!(probe.destroyed(), 1);
        handle.shutdown_and_wait().await;
        assert_eq!(
            probe.destroyed(),
            1,
            "completed task must not be cancelled again"
        );
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn nonblocking_shutdown_hands_children_to_the_owner_to_cancel() -> crate::Result<()> {
        let (probe, mut entered) = SetupProbe::new(Mode::ParkAll);
        let handle = start("b2b-ref-shutdown", &probe).await?;
        let mut client = TcpStream::connect(handle.registry.bind_addr).await?;
        next_entry(&mut entered).await;

        handle.shutdown().await;
        wait_until("owner to cancel the parked setup task", || {
            probe.live() == 0
        })
        .await;
        assert_peer_closed(&mut client).await;
        handle.shutdown_and_wait().await;
        Ok(())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn owner_drop_aborts_parked_setup_tasks_without_blocking() -> crate::Result<()> {
        let (probe, mut entered) = SetupProbe::new(Mode::ParkAll);
        let handle = start("b2b-owner-drop", &probe).await?;
        let mut client = TcpStream::connect(handle.registry.bind_addr).await?;
        next_entry(&mut entered).await;

        // Synchronous drop: returns immediately, cancellation lands later.
        drop(handle);
        wait_until("dropped owner to cancel the parked setup task", || {
            probe.live() == 0
        })
        .await;
        assert_eq!(probe.destroyed(), 1);
        assert_peer_closed(&mut client).await;
        Ok(())
    }

    /// The handle is the sole owner of the phase sender. If it disappears
    /// without advancing the phase (the accept loop is not aborted), the
    /// loop must treat that as `Closing`: cancel and join its children and
    /// exit, rather than run on with nobody able to stop it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn accept_loop_closes_when_phase_owner_is_gone() -> crate::Result<()> {
        let (probe, mut entered) = SetupProbe::new(Mode::ParkAll);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let registry = Arc::new(GossipRegistry::new(
            addr,
            GossipConfig {
                key_pair: Some(KeyPair::new_for_testing("b2b-owner-gone")),
                ..test_cfg()
            },
        ));
        let (control, accept_control) = ServerControl::new();
        let server = tokio::spawn(start_gossip_server_with_listener(
            registry,
            listener,
            probe.setup(),
            accept_control,
        ));
        let mut client = TcpStream::connect(addr).await?;
        next_entry(&mut entered).await;
        assert_eq!(probe.live(), 1);

        // Owner gone without `advance(Closing)` and without aborting the loop.
        drop(control);

        tokio::time::timeout(Duration::from_secs(10), server)
            .await
            .expect("backstop: accept loop kept running after its phase owner was gone")
            .expect("accept loop task")?;
        assert_eq!(probe.live(), 0, "owned setup task must be joined on exit");
        assert_eq!(probe.destroyed(), 1);
        assert_peer_closed(&mut client).await;
        Ok(())
    }
}

#[tokio::test]
async fn registration_aliases_preserve_caller_priority_and_location() -> crate::Result<()> {
    let key = KeyPair::new_for_testing("registration-alias-cleanup");
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        key.to_secret_key(),
        Some(test_cfg()),
        TestNoopBootstrap,
    )
    .await?;
    let addr: SocketAddr = "127.0.0.1:41099".parse().unwrap();
    for (i, priority) in [
        RegistrationPriority::Normal,
        RegistrationPriority::Immediate,
    ]
    .into_iter()
    .enumerate()
    {
        let urgent_name = format!("alias-urgent-{i}");
        let general_name = format!("alias-general-{i}");
        handle
            .register_urgent(urgent_name.clone(), addr, priority)
            .await?;
        handle
            .register_with_priority(general_name.clone(), addr, priority)
            .await?;
        for name in [urgent_name, general_name] {
            let location = handle
                .registry
                .lookup_actor(&name)
                .await
                .expect("alias must register actor");
            assert_eq!(location.address, addr.to_string());
            assert_eq!(location.priority, priority);
            assert_eq!(location.peer_id, handle.registry.peer_id);
        }
    }
    handle.shutdown_and_wait().await;
    Ok(())
}

#[test]
fn inbound_peer_state_addr_rejects_loopback_advertisement_from_remote_source() {
    let peer_addr: SocketAddr = "10.10.0.8:49152".parse().unwrap();
    let configured_addr: SocketAddr = "10.10.0.8:9301".parse().unwrap();

    let resolved =
        resolve_inbound_peer_state_addr(Some("127.0.0.1:9301"), peer_addr, Some(configured_addr));

    assert_eq!(
        resolved, configured_addr,
        "non-dialable advertised loopback must not replace the stable configured address"
    );
}

#[test]
fn inbound_peer_state_addr_rejects_zero_port_advertisement() {
    let peer_addr: SocketAddr = "10.10.0.9:49153".parse().unwrap();
    let configured_addr: SocketAddr = "10.10.0.9:9301".parse().unwrap();

    let resolved =
        resolve_inbound_peer_state_addr(Some("10.10.0.9:0"), peer_addr, Some(configured_addr));

    assert_eq!(
        resolved, configured_addr,
        "advertised port zero must not replace the stable configured address"
    );
}

#[test]
fn inbound_peer_state_addr_resolves_unspecified_bind_with_source_ip() {
    let peer_addr: SocketAddr = "10.10.0.10:49154".parse().unwrap();

    let resolved = resolve_inbound_peer_state_addr(Some("0.0.0.0:9301"), peer_addr, None);

    assert_eq!(resolved, "10.10.0.10:9301".parse::<SocketAddr>().unwrap());
}

#[test]
fn discovered_route_does_not_verify_reconnected_inbound_claim() {
    let registry = GossipRegistry::<()>::new(
        "127.0.0.1:39002".parse().unwrap(),
        GossipConfig {
            key_pair: Some(KeyPair::new_for_testing("discovered-route-local")),
            ..Default::default()
        },
    );
    let claimant = KeyPair::new_for_testing("discovered-route-claimant").peer_id();
    let claimed: SocketAddr = "10.90.0.7:9400".parse().unwrap();
    let observed: SocketAddr = "10.90.0.8:49002".parse().unwrap();
    registry
        .connection_pool
        .set_discovered_peer_addr(&claimant, claimed);
    let cached_route = registry.connection_pool.get_configured_peer_addr(&claimant);
    assert_eq!(cached_route, Some(claimed));
    let required_route = registry.connection_pool.get_required_peer_addr(&claimant);
    assert_eq!(
        required_route, None,
        "precondition: the route was learned, not operator configured"
    );

    assert_eq!(
        inbound_addr_claim_kind(claimed, observed, required_route),
        crate::addr_ownership::ClaimKind::Provisional,
        "a cached learned route must not upgrade the next self-report to Verified"
    );
}

#[tokio::test]
async fn rejected_inbound_claim_does_not_associate_hello_capabilities() {
    let keypair = KeyPair::new_for_testing("rejected-capability-association-local");
    let registry = GossipRegistry::<()>::new(
        "127.0.0.1:39001".parse().unwrap(),
        GossipConfig {
            key_pair: Some(keypair),
            ..Default::default()
        },
    );
    let observed: SocketAddr = "127.0.0.1:49001".parse().unwrap();
    let claimant = KeyPair::new_for_testing("rejected-capability-association-remote")
        .peer_id()
        .to_node_id();
    let caps = crate::handshake::PeerCapabilities::from_hello_exchange(
        &crate::handshake::Hello::new(),
        &crate::handshake::Hello::new(),
    );
    registry.set_peer_capabilities(observed, caps);

    associate_inbound_capabilities_after_claim(&registry, observed, claimant, None).await;

    assert_eq!(
        registry
            .peer_capability_addr_to_node
            .read_sync(&observed, |_, node| *node),
        None,
        "a fully rejected arbitration must not associate the losing identity with the address"
    );
    assert!(
        !registry.peer_capabilities_by_node.contains_sync(&claimant),
        "a fully rejected arbitration must not publish node-scoped capabilities"
    );
    assert_eq!(
        registry
            .peer_capabilities
            .read_sync(&observed, |_, caps| *caps),
        Some(caps),
        "raw Hello capabilities remain available for the connection cleanup path"
    );
}

#[test]
fn gossip_deadline_reschedules_from_now_after_runtime_delay() {
    let old_tick = Instant::now() - Duration::from_secs(30);
    let delayed_now = Instant::now();
    let next = next_gossip_deadline(
        delayed_now,
        Duration::from_millis(250),
        Duration::from_millis(10),
    );

    assert!(
        next > delayed_now,
        "next gossip tick must be in the future after a delayed runtime wake"
    );
    assert!(
        next > old_tick + Duration::from_secs(30),
        "next gossip tick must not replay a stale missed-tick schedule"
    );
}

async fn new_registry(
    bind: SocketAddr,
    seed: &str,
) -> crate::Result<GossipRegistryHandle<TestNoopBootstrap>> {
    let keypair = KeyPair::new_for_testing(seed);
    let mut config = test_cfg();
    config.key_pair = Some(keypair.clone());
    GossipRegistryHandle::new_with_transport_stack(
        bind,
        keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await
}

async fn write_initial_gossip(
    writer: &mut tokio::io::DuplexStream,
    msg: &crate::registry::RegistryMessage,
) {
    let data = rkyv::to_bytes::<rkyv::rancor::Error>(msg).expect("serialize gossip");
    let header = crate::framing::try_write_gossip_frame_prefix(data.len()).expect("gossip header");
    tokio::io::AsyncWriteExt::write_all(writer, &header)
        .await
        .expect("write gossip header");
    tokio::io::AsyncWriteExt::write_all(writer, data.as_ref())
        .await
        .expect("write gossip payload");
    tokio::io::AsyncWriteExt::flush(writer)
        .await
        .expect("flush gossip");
}

fn ordered_keypairs(local_seed: &str, remote_seed: &str) -> (crate::KeyPair, crate::KeyPair) {
    let first = crate::KeyPair::new_for_testing(local_seed);
    let second = crate::KeyPair::new_for_testing(remote_seed);
    if first.peer_id().to_node_id().as_bytes() < second.peer_id().to_node_id().as_bytes() {
        (first, second)
    } else {
        (second, first)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shutdown_and_wait_breaks_callback_registry_cycle() -> crate::Result<()> {
    use futures::future::BoxFuture;

    struct CyclicHandler {
        _registry: Arc<GossipRegistry>,
    }

    impl crate::registry::PeerDisconnectHandler for CyclicHandler {
        fn handle_peer_disconnect(
            &self,
            _peer_addr: SocketAddr,
            _peer_id: Option<crate::PeerId>,
        ) -> BoxFuture<'_, ()> {
            Box::pin(async {})
        }
    }

    let keypair = crate::KeyPair::new_for_testing("shutdown-release-callback-cycle");
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        keypair.to_secret_key(),
        Some(test_cfg()),
        TestNoopBootstrap,
    )
    .await?;
    let weak = Arc::downgrade(&handle.registry);
    handle
        .registry
        .set_peer_disconnect_handler(Arc::new(CyclicHandler {
            _registry: Arc::clone(&handle.registry),
        }))
        .await;

    handle.shutdown_and_wait().await;

    assert!(
        weak.upgrade().is_none(),
        "terminal shutdown must clear callbacks that retain the registry"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_duplicate_rejects_non_preferred_inbound_replacement() -> crate::Result<()> {
    let (local_keypair, remote_keypair) = ordered_keypairs(
        "inbound-duplicate-local-lower-a",
        "inbound-duplicate-remote-higher-b",
    );
    let remote_peer_id = remote_keypair.peer_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    assert!(
        !handle
            .registry
            .should_keep_connection(&remote_peer_id, false),
        "the lower local GossipNodeId must not prefer inbound connections from the \
         higher remote GossipNodeId"
    );

    let existing_addr: SocketAddr = "127.0.0.1:41001".parse().unwrap();
    let (existing_io, _existing_peer) = tokio::io::duplex(1024);
    let (existing_stream_handle, _writer_task, _reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            existing_io,
            existing_addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            handle.registry.config.schema_hash,
            None,
        );
    let mut existing = crate::connection_pool::LockFreeConnection::new(
        existing_addr,
        crate::connection_pool::ConnectionDirection::Outbound,
    );
    existing.stream_handle = Some(Arc::new(existing_stream_handle));
    existing.set_state(crate::connection_pool::ConnectionState::Connected);
    let existing = Arc::new(existing);
    assert!(
        handle.registry.should_keep_connection(
            &remote_peer_id,
            existing.direction == crate::connection_pool::ConnectionDirection::Outbound,
        ),
        "the duplicate-rejection fixture requires a preferred surviving connection"
    );
    assert!(handle.registry.connection_pool.add_connection_by_peer_id(
        remote_peer_id.clone(),
        existing_addr,
        existing.clone(),
    ));

    let attacker_addr: SocketAddr = "127.0.0.1:41002".parse().unwrap();
    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let msg = crate::registry::RegistryMessage::FullSyncRequest {
        sender_peer_id: remote_peer_id.clone(),
        sender_bind_addr: None,
        sequence: 1,
        wall_clock_time: crate::current_timestamp(),
    };
    write_initial_gossip(&mut writer, &msg).await;

    let outcome = handle_incoming_connection_tls(
        reader,
        attacker_addr,
        handle.registry.clone(),
        Some(Arc::downgrade(&handle.registry)),
        Some(remote_keypair.peer_id().to_node_id()),
        None,
    )
    .await;

    assert!(matches!(
        outcome,
        ConnectionCloseOutcome::DroppedByTieBreaker
    ));
    let resolved = handle
        .registry
        .connection_pool
        .get_connection_by_peer_id(&remote_peer_id)
        .expect("existing connection must remain indexed by peer id");
    assert!(
        Arc::ptr_eq(&resolved, &existing),
        "non-preferred duplicate inbound connection must not replace the live existing connection"
    );
    assert_eq!(resolved.addr, existing_addr);
    assert!(
        handle
            .registry
            .connection_pool
            .get_existing_connection(attacker_addr)
            .is_none(),
        "rejected duplicate must not be indexed by its ephemeral address"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

/// Two same-identity inbound candidates can both sample an unowned
/// address before either serialized claim runs. Only the command that
/// actually creates ownership may arm rollback; the later same-identity
/// refresh must not remove the creator's surviving route when it loses
/// the connection tie-break.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rejected_same_identity_refresh_does_not_rollback_concurrent_creator() -> crate::Result<()>
{
    let (local_keypair, remote_keypair) = ordered_keypairs(
        "ownership-created-local-lower",
        "ownership-created-remote-higher",
    );
    let remote_peer_id = remote_keypair.peer_id();
    let remote_node_id = remote_peer_id.to_node_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let mut handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;
    // This fixture schedules the competing ownership command itself. The
    // periodic gossip/supervisor task must not dial the synthetic addresses
    // or retire its incumbent while the asserted tie-break runs.
    if let Some(timer) = handle.inner.timer_handle.take() {
        timer.abort();
        let result = timer.await;
        assert!(result.unwrap_err().is_cancelled());
    }

    assert!(
        !handle
            .registry
            .should_keep_connection(&remote_peer_id, false),
        "the lower local identity must reject the later inbound duplicate"
    );

    let shared_addr: SocketAddr = "127.0.0.1:42100".parse().unwrap();
    handle
        .registry
        .connection_pool
        .set_configured_peer_addr(&remote_peer_id, shared_addr);

    let survivor_addr: SocketAddr = "127.0.0.1:42101".parse().unwrap();
    let (survivor_io, _survivor_peer) = tokio::io::duplex(1024);
    let (survivor_stream, _writer_task, _reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            survivor_io,
            survivor_addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            handle.registry.config.schema_hash,
            None,
        );
    // This test needs a lasting concurrent creator, not a temporary
    // wrong-direction session that the required-peer supervisor may
    // legitimately replace while the rejection/rollback is observed.
    let mut survivor = crate::connection_pool::LockFreeConnection::new(
        survivor_addr,
        crate::connection_pool::ConnectionDirection::Outbound,
    );
    survivor.stream_handle = Some(Arc::new(survivor_stream));
    survivor.set_state(crate::connection_pool::ConnectionState::Connected);
    let survivor = Arc::new(survivor);
    assert!(
        handle.registry.should_keep_connection(
            &remote_peer_id,
            survivor.direction == crate::connection_pool::ConnectionDirection::Outbound,
        ),
        "the concurrent-creator fixture must install a preferred survivor, not a link the supervisor must replace"
    );

    let _guard = {
        let registry = handle.registry.clone();
        let peer_id = remote_peer_id.clone();
        let survivor = survivor.clone();
        crate::lifecycle::TransportLifecycleRecorderGuard::install(Arc::new(move |event| {
            let crate::TransportLifecycleEvent::InboundOwnershipSnapshotTaken { peer, addr } =
                event
            else {
                return;
            };
            if peer != peer_id || addr != shared_addr {
                return;
            }
            crate::set_transport_lifecycle_recorder(None);
            let registry = registry.clone();
            let peer_id = peer_id.clone();
            let survivor = survivor.clone();
            tokio::task::block_in_place(move || {
                tokio::runtime::Handle::current().block_on(async move {
                    assert_eq!(
                        registry
                            .add_peer_with_node_id(
                                shared_addr,
                                Some(remote_node_id),
                                crate::addr_ownership::ClaimKind::Verified,
                            )
                            .await,
                        crate::addr_ownership::AddrClaimOutcome::Accepted,
                        "the concurrent candidate creates the shared ownership"
                    );
                    assert!(registry.connection_pool.add_connection_by_peer_id(
                        peer_id,
                        survivor_addr,
                        survivor,
                    ));
                });
            });
        }))
    };

    let rejected_addr: SocketAddr = "127.0.0.1:42102".parse().unwrap();
    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    write_initial_gossip(
        &mut writer,
        &crate::registry::RegistryMessage::FullSyncRequest {
            sender_peer_id: remote_peer_id.clone(),
            sender_bind_addr: Some(shared_addr.to_string()),
            sequence: 1,
            wall_clock_time: crate::current_timestamp(),
        },
    )
    .await;

    let outcome = handle_incoming_connection_tls(
        reader,
        rejected_addr,
        handle.registry.clone(),
        Some(Arc::downgrade(&handle.registry)),
        Some(remote_node_id),
        None,
    )
    .await;

    assert!(matches!(
        outcome,
        ConnectionCloseOutcome::DroppedByTieBreaker
    ));
    assert!(
        handle
            .registry
            .connection_pool
            .get_connection_by_peer_id(&remote_peer_id)
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &survivor)),
        "the concurrent creator's connection must survive"
    );
    assert_eq!(
        handle.registry.registry_owner.routes_to(&shared_addr),
        Some(remote_peer_id),
        "a rejected refresh must not rollback ownership created by the concurrent survivor"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

/// R-11: a duplicate inbound candidate that loses the tie-break must not
/// strand the sequence-reset exemption on its own dropped ephemeral
/// port, and must not disturb the surviving live connection's own
/// session. Mirrors
/// `outbound_finalize_reject_does_not_strand_the_sequence_reset_exemption`
/// (`connection_pool::tests`) for the inbound-accept side.
///
/// Arming used to happen unconditionally, before the tie-break below
/// decided whether this candidate would actually become the peer's live
/// connection. A losing candidate (this exact scenario: a live,
/// tie-break-preferred existing inbound session already owns the peer)
/// would still arm `current_session_source`/`accept_lower_sequence_from`
/// to the LOSING candidate's own ephemeral TCP source -- a value the
/// surviving connection's traffic can never present, since its own
/// session source is different. Every subsequent FullSync on the
/// surviving connection would then be gated against a session that
/// never went live, silently breaking its gossip.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_duplicate_reject_does_not_strand_the_sequence_reset_exemption() -> crate::Result<()>
{
    let (local_keypair, remote_keypair) = ordered_keypairs(
        "inbound-reject-exemption-local-lower-a",
        "inbound-reject-exemption-remote-higher-b",
    );
    let remote_peer_id = remote_keypair.peer_id();
    let remote_node_id = remote_peer_id.to_node_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    assert!(
        !handle
            .registry
            .should_keep_connection(&remote_peer_id, false),
        "the lower local GossipNodeId must not prefer inbound connections from the \
         higher remote GossipNodeId"
    );

    // Both the surviving existing connection and the losing duplicate
    // candidate resolve to the SAME bind-derived peer_state_addr -- the
    // realistic scenario: one peer identity, one configured/bind
    // address, multiple physical TCP sockets over time.
    let bind_addr: SocketAddr = "127.0.0.1:42001".parse().unwrap();
    handle
        .registry
        .connection_pool
        .set_configured_peer_addr(&remote_peer_id, bind_addr);

    let existing_addr: SocketAddr = "127.0.0.1:42002".parse().unwrap();
    let (existing_io, _existing_peer) = tokio::io::duplex(1024);
    let (existing_stream_handle, _writer_task, _reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            existing_io,
            existing_addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            handle.registry.config.schema_hash,
            None,
        );
    let mut existing = crate::connection_pool::LockFreeConnection::new(
        existing_addr,
        crate::connection_pool::ConnectionDirection::Outbound,
    );
    existing.stream_handle = Some(Arc::new(existing_stream_handle));
    existing.set_state(crate::connection_pool::ConnectionState::Connected);
    let existing = Arc::new(existing);
    assert!(
        handle.registry.should_keep_connection(
            &remote_peer_id,
            existing.direction == crate::connection_pool::ConnectionDirection::Outbound,
        ),
        "the duplicate-rejection fixture requires a preferred surviving connection"
    );
    assert!(handle.registry.connection_pool.add_connection_by_peer_id(
        remote_peer_id.clone(),
        existing_addr,
        existing.clone(),
    ));

    // Simulate the surviving connection's earlier successful admission:
    // its session is armed at `bind_addr` with its OWN (`existing_addr`)
    // source, as for a real admitted connection.
    handle
        .registry
        .add_peer_with_node_id(
            bind_addr,
            Some(remote_node_id),
            crate::addr_ownership::ClaimKind::Verified,
        )
        .await;
    handle
        .registry
        .arm_sequence_reset_for_new_session(
            bind_addr,
            remote_node_id,
            existing_addr,
            &remote_peer_id,
            &existing,
        )
        .await;

    // A prior FullSync from the surviving connection established a
    // baseline sequence.
    let mut local_actors = std::collections::HashMap::new();
    local_actors.insert(
        "inbound-reject/X".to_string(),
        crate::RemoteActorLocation::new_with_peer(bind_addr, remote_peer_id.clone()),
    );
    handle
        .registry
        .merge_full_sync_from(
            local_actors,
            std::collections::HashMap::new(),
            remote_peer_id.clone(),
            bind_addr,
            Some(existing_addr),
            Some(existing_addr),
            10,
            crate::current_timestamp(),
        )
        .await;

    // A duplicate inbound candidate arrives on a DIFFERENT ephemeral
    // socket and loses the tie-break (non-preferred direction).
    let attacker_addr: SocketAddr = "127.0.0.1:42003".parse().unwrap();
    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let msg = crate::registry::RegistryMessage::FullSyncRequest {
        sender_peer_id: remote_peer_id.clone(),
        sender_bind_addr: None,
        sequence: 1,
        wall_clock_time: crate::current_timestamp(),
    };
    write_initial_gossip(&mut writer, &msg).await;

    let outcome = handle_incoming_connection_tls(
        reader,
        attacker_addr,
        handle.registry.clone(),
        Some(Arc::downgrade(&handle.registry)),
        Some(remote_node_id),
        None,
    )
    .await;

    assert!(
        matches!(outcome, ConnectionCloseOutcome::DroppedByTieBreaker),
        "sanity: this must be the same reject outcome as the sibling test"
    );

    // The exemption must still point at the SURVIVING connection's own
    // source, never at the rejected candidate's ephemeral port.
    {
        let gossip_state = handle.registry.gossip_state.lock().await;
        let peer_info = gossip_state
            .peers
            .get(&bind_addr)
            .expect("peer must still be tracked");
        assert_ne!(
            peer_info.current_session_source,
            Some(attacker_addr),
            "R-11: a rejected duplicate inbound candidate must not strand \
             current_session_source on its own dropped ephemeral port"
        );
        assert_eq!(
            peer_info.current_session_source,
            Some(existing_addr),
            "R-11: the surviving connection's own session must remain \
             armed, untouched by the rejected candidate"
        );
    }

    // The surviving connection's subsequent, advancing-sequence
    // FullSync must still be accepted -- proven by a brand-new actor
    // actually being added, which can only happen if the
    // from_current_session gate didn't drop it.
    let mut local_actors2 = std::collections::HashMap::new();
    local_actors2.insert(
        "inbound-reject/X".to_string(),
        crate::RemoteActorLocation::new_with_peer(bind_addr, remote_peer_id.clone()),
    );
    local_actors2.insert(
        "inbound-reject/Q".to_string(),
        crate::RemoteActorLocation::new_with_peer(bind_addr, remote_peer_id.clone()),
    );
    handle
        .registry
        .merge_full_sync_from(
            local_actors2,
            std::collections::HashMap::new(),
            remote_peer_id.clone(),
            bind_addr,
            Some(existing_addr),
            Some(existing_addr),
            11,
            crate::current_timestamp(),
        )
        .await;

    assert!(
        handle
            .registry
            .lookup_actor("inbound-reject/Q")
            .await
            .is_some(),
        "R-11: the surviving connection's subsequent FullSync must still \
         be accepted, not dropped by the from_current_session gate"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

/// R-11: arming and publication are two separate operations on the
/// inbound accept path too. `keep_connection` only proves this
/// candidate won the tie-break at the moment the compare-and-publish
/// resolved; a concurrent accept/finalize for the same peer can still
/// publish a NEWER connection before this handler's own arm `.await`
/// completes. If that stale handler's arm is allowed to complete
/// regardless, it overwrites the newer session's `current_session_source`
/// with this handler's own (superseded) ephemeral source, and the
/// ACTUALLY-live connection's subsequent gossip then fails the
/// `from_current_session` gate until another reconnect.
///
/// Exercises `arm_sequence_reset_for_new_session` directly against real,
/// published `connection_pool` state (the exact primitive
/// `handle_incoming_connection_tls`'s arm call delegates to) rather than
/// re-driving the whole accept pipeline twice, since the race is
/// entirely about the ordering between publication and this specific
/// call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_stale_handler_arm_after_supersession_does_not_clobber_newer_session()
-> crate::Result<()> {
    let (local_keypair, remote_keypair) = ordered_keypairs(
        "inbound-stale-arm-local-lower-a",
        "inbound-stale-arm-remote-higher-b",
    );
    let remote_peer_id = remote_keypair.peer_id();
    let remote_node_id = remote_peer_id.to_node_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    let bind_addr: SocketAddr = "127.0.0.1:42010".parse().unwrap();
    handle
        .registry
        .connection_pool
        .set_configured_peer_addr(&remote_peer_id, bind_addr);
    handle
        .registry
        .add_peer_with_node_id(
            bind_addr,
            Some(remote_node_id),
            crate::addr_ownership::ClaimKind::Verified,
        )
        .await;

    // The STALE inbound handler's own accepted connection: published
    // first, but its arm call is delayed (simulating a slow scheduling
    // / lost race between two near-simultaneous accepts).
    let stale_addr: SocketAddr = "127.0.0.1:42011".parse().unwrap();
    let (stale_io, _stale_keep) = tokio::io::duplex(1024);
    let (stale_sh, _stale_w, _stale_r) = crate::connection_pool::LockFreeStreamHandle::new(
        stale_io,
        stale_addr,
        crate::connection_pool::ChannelId::Global,
        crate::connection_pool::BufferConfig::default(),
        handle.registry.config.schema_hash,
        None,
    );
    let mut stale_conn = crate::connection_pool::LockFreeConnection::new(
        stale_addr,
        crate::connection_pool::ConnectionDirection::Inbound,
    );
    stale_conn.stream_handle = Some(Arc::new(stale_sh));
    stale_conn.set_state(crate::connection_pool::ConnectionState::Connected);
    let stale = Arc::new(stale_conn);
    assert!(handle.registry.connection_pool.add_connection_by_peer_id(
        remote_peer_id.clone(),
        stale_addr,
        stale.clone(),
    ));

    // A NEWER inbound accept for the same peer wins a concurrent race
    // and is published, superseding the stale one -- and arms
    // correctly, since it IS current at that moment.
    let newer_addr: SocketAddr = "127.0.0.1:42012".parse().unwrap();
    let (newer_io, _newer_keep) = tokio::io::duplex(1024);
    let (newer_sh, _newer_w, _newer_r) = crate::connection_pool::LockFreeStreamHandle::new(
        newer_io,
        newer_addr,
        crate::connection_pool::ChannelId::Global,
        crate::connection_pool::BufferConfig::default(),
        handle.registry.config.schema_hash,
        None,
    );
    let mut newer_conn = crate::connection_pool::LockFreeConnection::new(
        newer_addr,
        crate::connection_pool::ConnectionDirection::Inbound,
    );
    newer_conn.stream_handle = Some(Arc::new(newer_sh));
    newer_conn.set_state(crate::connection_pool::ConnectionState::Connected);
    let newer = Arc::new(newer_conn);
    assert!(handle.registry.connection_pool.add_connection_by_peer_id(
        remote_peer_id.clone(),
        newer_addr,
        newer.clone(),
    ));
    handle
        .registry
        .arm_sequence_reset_for_new_session(
            bind_addr,
            remote_node_id,
            newer_addr,
            &remote_peer_id,
            &newer,
        )
        .await;

    // The stale handler's own arm call FINALLY completes now, after
    // having been superseded. It must be a no-op.
    handle
        .registry
        .arm_sequence_reset_for_new_session(
            bind_addr,
            remote_node_id,
            stale_addr,
            &remote_peer_id,
            &stale,
        )
        .await;

    {
        let gossip_state = handle.registry.gossip_state.lock().await;
        let peer_info = gossip_state
            .peers
            .get(&bind_addr)
            .expect("peer must still be tracked");
        assert_ne!(
            peer_info.current_session_source,
            Some(stale_addr),
            "R-11: a stale inbound handler's delayed arm must not \
             overwrite the newer, currently-published session's \
             discriminator"
        );
        assert_eq!(
            peer_info.current_session_source,
            Some(newer_addr),
            "R-11: the newer session's discriminator must remain \
             untouched by the stale handler"
        );
    }

    // The newer (actually live) connection's subsequent, advancing-sequence
    // FullSync must still be accepted -- proof the stale arm did not
    // silently break its gossip.
    let mut local_actors = std::collections::HashMap::new();
    local_actors.insert(
        "inbound-stale-arm/Q".to_string(),
        crate::RemoteActorLocation::new_with_peer(bind_addr, remote_peer_id.clone()),
    );
    handle
        .registry
        .merge_full_sync_from(
            local_actors,
            std::collections::HashMap::new(),
            remote_peer_id.clone(),
            bind_addr,
            Some(newer_addr),
            Some(newer_addr),
            1,
            crate::current_timestamp(),
        )
        .await;
    assert!(
        handle
            .registry
            .lookup_actor("inbound-stale-arm/Q")
            .await
            .is_some(),
        "R-11: the actually-live (newer) connection's FullSync must \
         still be accepted after the stale arm attempt"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

/// RED (review finding B, P1, `handle_incoming_connection_tls`'s
/// `ReplaceExisting` inbound-accept arm): the arm computes its decision
/// against a snapshotted `existing_conn`, evicts it via the
/// instance-scoped `disconnect_connection_instance` (which declines
/// harmlessly if `existing_conn` was already superseded by a concurrent
/// publish), and — before this fix — then called `add_connection_by_peer_id`
/// UNCONDITIONALLY, clobbering whatever a concurrent accept/finalize had
/// already installed in that gap. This drives the REAL
/// `handle_incoming_connection_tls` accept path (not a primitive-level
/// stand-in): local uses the HIGHER GossipNodeId for this remote, so
/// `should_keep_connection(remote, is_outbound=true) == false` and
/// `should_keep_connection(remote, is_outbound=false) == true` — an
/// existing live OUTBOUND connection is the wrong direction and this
/// freshly-accepted INBOUND candidate is preferred, so the decision is
/// `ReplaceExisting`.
///
/// Pinned deterministically via `TransportLifecycleRecorderGuard` on the
/// new `InboundAcceptPublishAttempt` instrumentation event (fires
/// unconditionally immediately before the inbound candidate's own
/// compare-and-publish attempt, mirroring `OutboundFinalizePublishAttempt`
/// on the outbound side): when it fires, a FRESH, genuinely live, tie-break
/// PREFERRED inbound connection is published for real (counted) into the
/// peer's session slot — modelling a concurrent accept/finalize landing in
/// the gap between this candidate's own eviction of the stale outbound and
/// its publish attempt. The re-resolved, address-blind tie-break against
/// that fresh inbound comes back `RejectIncoming` (a live, already-preferred
/// rival is kept over an equally-preferred but not-yet-installed duplicate).
///
/// RED at HEAD (before this fix): the stale incoming candidate's
/// unconditional `add_connection_by_peer_id` clobbers the fresh session —
/// `get_connection_by_peer_id` returns the STALE candidate, not `fresh`,
/// and `connection_counter` is bumped twice (once for `fresh`, once for
/// the clobbering candidate) even though only one connection should ever
/// be counted as current. GREEN after the fix: `fresh` remains the peer's
/// current session, the stale candidate is dropped
/// (`ConnectionCloseOutcome::DroppedByTieBreaker`) and never counted, and
/// `connection_counter` reflects only `existing_conn` (evicted, so no
/// longer counted — see the counted_instances ownership table) plus
/// `fresh`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_accept_replace_existing_compare_and_publishes_against_snapshot()
-> crate::Result<()> {
    // `ordered_keypairs` returns `(lower, higher)` regardless of
    // argument order, so bind `local_keypair` to the HIGHER NodeId
    // (preferring inbound for this remote) by taking the pair reversed.
    let (remote_keypair, local_keypair) = ordered_keypairs(
        "inbound-replace-cas-gap-remote-lower",
        "inbound-replace-cas-gap-local-higher",
    );
    let remote_peer_id = remote_keypair.peer_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    assert!(
        !handle
            .registry
            .should_keep_connection(&remote_peer_id, true),
        "test precondition: local's higher GossipNodeId must not prefer outbound for this \
         remote"
    );
    assert!(
        handle
            .registry
            .should_keep_connection(&remote_peer_id, false),
        "test precondition: local's higher GossipNodeId must prefer inbound for this remote"
    );

    // The existing, live, WRONG-DIRECTION outbound connection the
    // decision below is computed about.
    let existing_addr: SocketAddr = "127.0.0.1:41101".parse().unwrap();
    let (existing_io, _existing_peer) = tokio::io::duplex(1024);
    let (existing_stream_handle, _writer_task, _reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            existing_io,
            existing_addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            handle.registry.config.schema_hash,
            None,
        );
    let mut existing = crate::connection_pool::LockFreeConnection::new(
        existing_addr,
        crate::connection_pool::ConnectionDirection::Outbound,
    );
    existing.stream_handle = Some(Arc::new(existing_stream_handle));
    existing.set_state(crate::connection_pool::ConnectionState::Connected);
    let existing = Arc::new(existing);
    assert!(handle.registry.connection_pool.add_connection_by_peer_id(
        remote_peer_id.clone(),
        existing_addr,
        existing.clone(),
    ));

    // The FRESH, genuinely live, tie-break-PREFERRED inbound connection
    // published concurrently, into the exact gap between this
    // candidate's eviction of `existing` and its own publish attempt.
    let fresh_addr: SocketAddr = "127.0.0.1:41102".parse().unwrap();
    let (fresh_io, _fresh_peer) = tokio::io::duplex(1024);
    let (fresh_stream_handle, _fresh_writer_task, _fresh_reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            fresh_io,
            fresh_addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            handle.registry.config.schema_hash,
            None,
        );
    let mut fresh = crate::connection_pool::LockFreeConnection::new(
        fresh_addr,
        crate::connection_pool::ConnectionDirection::Inbound,
    );
    fresh.stream_handle = Some(Arc::new(fresh_stream_handle));
    fresh.set_state(crate::connection_pool::ConnectionState::Connected);
    let fresh = Arc::new(fresh);

    let baseline = handle.registry.connection_pool.raw_connection_counter();
    assert_eq!(
        baseline, 1,
        "test precondition: exactly one counted session"
    );

    let _guard = {
        let pool = handle.registry.connection_pool.clone();
        let peer_id = remote_peer_id.clone();
        let fresh = fresh.clone();
        crate::lifecycle::TransportLifecycleRecorderGuard::install(Arc::new(move |event| {
            if let crate::TransportLifecycleEvent::InboundAcceptPublishAttempt {
                peer: event_peer,
                ..
            } = &event
                && *event_peer == peer_id
            {
                // Deregister first: `add_connection_by_peer_id` below
                // fires its own (non-matching) `SessionPublished` event
                // through this same global hook, avoiding reentrant
                // invocation.
                crate::set_transport_lifecycle_recorder(None);
                assert!(pool.add_connection_by_peer_id(peer_id.clone(), fresh_addr, fresh.clone()));
            }
        }))
    };

    // The stale, freshly-accepted inbound candidate: dials in from a
    // third address, computed against the now-superseded `existing`
    // snapshot.
    let attacker_addr: SocketAddr = "127.0.0.1:41103".parse().unwrap();
    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let msg = crate::registry::RegistryMessage::FullSyncRequest {
        sender_peer_id: remote_peer_id.clone(),
        sender_bind_addr: None,
        sequence: 1,
        wall_clock_time: crate::current_timestamp(),
    };
    write_initial_gossip(&mut writer, &msg).await;

    let outcome = handle_incoming_connection_tls(
        reader,
        attacker_addr,
        handle.registry.clone(),
        Some(Arc::downgrade(&handle.registry)),
        Some(remote_keypair.peer_id().to_node_id()),
        None,
    )
    .await;

    assert!(
        matches!(outcome, ConnectionCloseOutcome::DroppedByTieBreaker),
        "a stale inbound candidate whose compare-and-publish re-resolution loses to a \
         concurrently published, tie-break-preferred rival must be dropped, never accepted"
    );

    let current = handle
        .registry
        .connection_pool
        .get_connection_by_peer_id(&remote_peer_id);
    assert!(
        current.as_ref().is_some_and(|c| Arc::ptr_eq(c, &fresh)),
        "the FRESH inbound published concurrently in the compare-and-publish gap must \
         remain the peer's current session — the stale candidate's own publish, computed \
         from a superseded `existing_conn` snapshot, must never overwrite it (got {current:?})"
    );
    assert!(
        fresh.has_live_stream(),
        "the fresh inbound's background tasks must survive untouched"
    );
    assert!(
        handle
            .registry
            .connection_pool
            .get_existing_connection(attacker_addr)
            .is_none(),
        "the stale candidate must not remain indexed by its own ephemeral address"
    );

    assert_eq!(
        handle.registry.connection_pool.raw_connection_counter(),
        baseline,
        "connection_counter must reflect only `fresh` — `existing` was evicted (its own \
         count released) and the stale candidate that lost its compare-and-publish \
         re-resolution must never be counted, so the total stays exactly where it started"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

/// RED (reviewer finding, P1, `handle_incoming_connection_tls`'s
/// `None => ...` inbound-accept fast path): before this fix, observing
/// `pool.get_connection_by_peer_id(&peer_id) == None` was treated as a
/// stable snapshot and unconditionally published/indexed/counted via a
/// bare `add_connection_by_peer_id` — with no compare-and-publish at all.
/// TWO concurrent first inbound accepts for the SAME peer can both
/// observe `None`; the later `add_connection_by_peer_id` silently
/// overwrites the earlier one's already-installed session while BOTH
/// sides' own indexing/counting proceed independently, leaving a
/// duplicate counted/indexed zombie — the identical snapshot-to-publish
/// race the existing-connection arms already close via
/// `publish_inbound_or_reresolve` + `finish_indexing_accepted_connection`.
///
/// Pinned deterministically via `InboundAcceptPublishAttempt` (fires
/// unconditionally right before this candidate's own compare-and-publish
/// attempt, regardless of which arm reached it): when it fires, a SECOND,
/// genuinely live, concurrent first-accept for the same peer is published
/// for real (counted) into the peer's session slot, standing in for the
/// other concurrent accept winning the race in the gap between this
/// candidate's own `None` snapshot and its publish attempt. Local and
/// remote use the SAME direction (both candidates are inbound) so the
/// address-blind tie-break's `keep_existing`/`keep_incoming` computation
/// is identical on both sides and `resolve_connection_conflict` returns
/// `RejectIncoming` deterministically: the already-installed rival stays
/// current and this candidate must be dropped.
///
/// RED at HEAD (before this fix): the `None` arm calls
/// `add_connection_by_peer_id` unconditionally, clobbering `second` —
/// `get_connection_by_peer_id` returns the STALE first candidate instead
/// of `second`, `connection_counter` double-counts both, and `second`'s
/// own `connections_by_addr`/`addr_to_peer_id` aliases are silently
/// orphaned underneath the overwritten peer-session pointer. GREEN after
/// the fix: `second` remains the peer's current session, the first
/// candidate is dropped (`ConnectionCloseOutcome::DroppedByTieBreaker`)
/// and never indexed/counted, and `connection_counter` reflects exactly
/// one live session.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_concurrent_first_inbound_accepts_leave_exactly_one_counted_session()
-> crate::Result<()> {
    let (remote_keypair, local_keypair) =
        ordered_keypairs("two-first-accepts-remote", "two-first-accepts-local");
    let remote_peer_id = remote_keypair.peer_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    assert!(
        handle
            .registry
            .connection_pool
            .get_connection_by_peer_id(&remote_peer_id)
            .is_none(),
        "test precondition: no existing connection for this peer at all"
    );
    let baseline = handle.registry.connection_pool.raw_connection_counter();
    assert_eq!(baseline, 0, "test precondition: nothing counted yet");

    // The SECOND, genuinely live, concurrent first-accept for the same
    // peer — published for real (counted) into the exact gap between
    // this candidate's own `None` snapshot and its publish attempt.
    let second_addr: SocketAddr = "127.0.0.1:41201".parse().unwrap();
    let (second_io, _second_peer) = tokio::io::duplex(1024);
    let (second_stream_handle, _second_writer_task, _second_reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            second_io,
            second_addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            handle.registry.config.schema_hash,
            None,
        );
    let mut second = crate::connection_pool::LockFreeConnection::new(
        second_addr,
        crate::connection_pool::ConnectionDirection::Inbound,
    );
    second.stream_handle = Some(Arc::new(second_stream_handle));
    second.set_state(crate::connection_pool::ConnectionState::Connected);
    let second = Arc::new(second);

    let _guard = {
        let pool = handle.registry.connection_pool.clone();
        let peer_id = remote_peer_id.clone();
        let second = second.clone();
        crate::lifecycle::TransportLifecycleRecorderGuard::install(Arc::new(move |event| {
            if let crate::TransportLifecycleEvent::InboundAcceptPublishAttempt {
                peer: event_peer,
                ..
            } = &event
                && *event_peer == peer_id
            {
                // Deregister first: `add_connection_by_peer_id` below
                // fires its own (non-matching) `SessionPublished` event
                // through this same global hook, avoiding reentrant
                // invocation.
                crate::set_transport_lifecycle_recorder(None);
                assert!(pool.add_connection_by_peer_id(
                    peer_id.clone(),
                    second_addr,
                    second.clone()
                ));
            }
        }))
    };

    // The FIRST candidate: dials in from a third address, hitting the
    // `None` fast path since no connection existed for this peer at the
    // time of its own snapshot.
    let first_addr: SocketAddr = "127.0.0.1:41202".parse().unwrap();
    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let msg = crate::registry::RegistryMessage::FullSyncRequest {
        sender_peer_id: remote_peer_id.clone(),
        sender_bind_addr: None,
        sequence: 1,
        wall_clock_time: crate::current_timestamp(),
    };
    write_initial_gossip(&mut writer, &msg).await;

    let outcome = handle_incoming_connection_tls(
        reader,
        first_addr,
        handle.registry.clone(),
        Some(Arc::downgrade(&handle.registry)),
        Some(remote_keypair.peer_id().to_node_id()),
        None,
    )
    .await;

    assert!(
        matches!(outcome, ConnectionCloseOutcome::DroppedByTieBreaker),
        "the first candidate's re-resolved compare-and-publish must lose to the \
         concurrently published, already-installed second candidate and be dropped"
    );

    let current = handle
        .registry
        .connection_pool
        .get_connection_by_peer_id(&remote_peer_id);
    assert!(
        current.as_ref().is_some_and(|c| Arc::ptr_eq(c, &second)),
        "the SECOND candidate, published concurrently in the None-arm's own \
         compare-and-publish gap, must remain the peer's current session — the first \
         candidate's own publish must never overwrite it (got {current:?})"
    );
    assert!(
        second.has_live_stream(),
        "the second candidate's background tasks must survive untouched"
    );

    assert!(
        handle
            .registry
            .connection_pool
            .get_existing_connection(first_addr)
            .is_none(),
        "the first (losing) candidate must not remain indexed by its own address in \
         connections_by_addr (the separate `addr_to_peer_id` identity mapping written by \
         `add_peer_with_node_id`'s Hello-time address-book bookkeeping is unconditional \
         for every inbound Hello on every arm, accepted or rejected, so it is out of scope \
         for this finding)"
    );

    assert_eq!(
        handle.registry.connection_pool.raw_connection_counter(),
        baseline + 1,
        "connection_counter must reflect only the SECOND candidate — the first candidate \
         that lost its re-resolved compare-and-publish must never be counted, so exactly \
         one live session is ever counted for this peer's first contact"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

/// RED (review finding P2, `finish_indexing_accepted_connection`): the
/// compare-and-publish inside `publish_inbound_or_reresolve` only proves
/// this candidate won the peer-session slot AT THAT INSTANT. Before this
/// fix, `finish_indexing_accepted_connection` then wrote
/// `addr_to_peer_id`/`connections_by_addr` and bumped
/// `connection_counter` as separate steps AFTER that CAS, with no
/// recheck. A concurrent evict of THIS SAME instance in the window
/// between the CAS win and this indexing (e.g. another accept/finalize
/// racing `disconnect_connection_instance` against it) runs its
/// alias-sweep before this candidate has any `connections_by_addr` alias
/// to sweep, so the sweep misses it entirely; `finish_indexing_accepted_connection`
/// then blindly writes a STALE `connections_by_addr` entry and counts an
/// already-aborted, no-longer-current connection — a stale address index
/// plus a zombie counter contribution, the exact class this PR removes.
///
/// Pinned deterministically via the new `InboundAcceptIndexAttempt`
/// instrumentation event, which fires at the very top of
/// `finish_indexing_accepted_connection` — i.e. after the
/// compare-and-publish has already won the peer-session slot for this
/// candidate, but before any of this function's own indexing/counting
/// side effects run. When it fires, the hook reads whatever is actually
/// the peer's current session right now (the candidate itself, since its
/// CAS already won) and evicts it via the identity-scoped
/// `disconnect_connection_instance` — modelling a genuine concurrent
/// evict landing in exactly that window.
///
/// RED at HEAD (before this fix): `connections_by_addr`/`addr_to_peer_id`
/// at the candidate's address point at the evicted candidate (a stale
/// alias for a connection whose tasks were already aborted), and
/// `connection_counter` is left incremented for it (a zombie count) even
/// though the peer session is provably empty. GREEN after the fix:
/// neither alias survives and the counter reflects only the eviction of
/// the original `existing` outbound (net zero from this candidate).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_accept_index_after_midwindow_evict_leaves_no_stale_alias_or_zombie_count()
-> crate::Result<()> {
    // `ordered_keypairs` returns `(lower, higher)` regardless of
    // argument order, so bind `local_keypair` to the HIGHER NodeId
    // (preferring inbound for this remote) by taking the pair reversed.
    let (remote_keypair, local_keypair) = ordered_keypairs(
        "inbound-index-midwindow-evict-remote-lower",
        "inbound-index-midwindow-evict-local-higher",
    );
    let remote_peer_id = remote_keypair.peer_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    assert!(
        !handle
            .registry
            .should_keep_connection(&remote_peer_id, true),
        "test precondition: local's higher GossipNodeId must not prefer outbound for this \
         remote"
    );
    assert!(
        handle
            .registry
            .should_keep_connection(&remote_peer_id, false),
        "test precondition: local's higher GossipNodeId must prefer inbound for this remote"
    );

    // The existing, live, WRONG-DIRECTION outbound connection the
    // `ReplaceExisting` decision below is computed about.
    let existing_addr: SocketAddr = "127.0.0.1:41201".parse().unwrap();
    let (existing_io, _existing_peer) = tokio::io::duplex(1024);
    let (existing_stream_handle, _writer_task, _reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            existing_io,
            existing_addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            handle.registry.config.schema_hash,
            None,
        );
    let mut existing = crate::connection_pool::LockFreeConnection::new(
        existing_addr,
        crate::connection_pool::ConnectionDirection::Outbound,
    );
    existing.stream_handle = Some(Arc::new(existing_stream_handle));
    existing.set_state(crate::connection_pool::ConnectionState::Connected);
    let existing = Arc::new(existing);
    assert!(handle.registry.connection_pool.add_connection_by_peer_id(
        remote_peer_id.clone(),
        existing_addr,
        existing.clone(),
    ));

    let baseline = handle.registry.connection_pool.raw_connection_counter();
    assert_eq!(
        baseline, 1,
        "test precondition: exactly one counted session"
    );

    // The freshly-accepted inbound candidate that will win the
    // compare-and-publish CAS, then be evicted by a simulated concurrent
    // evict in the exact window before `finish_indexing_accepted_connection`
    // writes its address index / counter.
    let attacker_addr: SocketAddr = "127.0.0.1:41203".parse().unwrap();

    let _guard = {
        let pool = handle.registry.connection_pool.clone();
        let peer_id = remote_peer_id.clone();
        crate::lifecycle::TransportLifecycleRecorderGuard::install(Arc::new(move |event| {
            if let crate::TransportLifecycleEvent::InboundAcceptIndexAttempt {
                peer: event_peer,
                ..
            } = &event
                && *event_peer == peer_id
            {
                // Deregister first: `disconnect_connection_instance`
                // below fires its own (non-matching) `SessionRemoved`
                // event through this same global hook, avoiding
                // reentrant invocation.
                crate::set_transport_lifecycle_recorder(None);
                // The candidate's own compare-and-publish has already
                // won the peer-session slot by the time this event
                // fires — read whatever is current right now (the
                // candidate itself) and evict it by identity, modelling
                // a genuine concurrent evict racing this exact window.
                if let Some(current) = pool.get_connection_by_peer_id(&peer_id) {
                    let evicted = pool.disconnect_connection_instance(&peer_id, &current);
                    assert!(
                        evicted,
                        "test setup: the simulated concurrent evict must actually match \
                         and clear the candidate's own just-published session"
                    );
                }
            }
        }))
    };

    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let msg = crate::registry::RegistryMessage::FullSyncRequest {
        sender_peer_id: remote_peer_id.clone(),
        sender_bind_addr: None,
        sequence: 1,
        wall_clock_time: crate::current_timestamp(),
    };
    write_initial_gossip(&mut writer, &msg).await;

    let _outcome = tokio::time::timeout(
        Duration::from_secs(5),
        handle_incoming_connection_tls(
            reader,
            attacker_addr,
            handle.registry.clone(),
            Some(Arc::downgrade(&handle.registry)),
            Some(remote_keypair.peer_id().to_node_id()),
            None,
        ),
    )
    .await
    .expect(
        "handle_incoming_connection_tls must not hang after the candidate's own tasks \
             were aborted by the simulated mid-window evict",
    );

    // The candidate was evicted before it was ever durably indexed, and
    // nothing re-published for this peer afterward: the session must be
    // provably empty.
    assert!(
        handle
            .registry
            .connection_pool
            .get_connection_by_peer_id(&remote_peer_id)
            .is_none(),
        "no connection must remain the peer's current session: the candidate was evicted \
         in the mid-window race and never re-published"
    );

    // Neither `connections_by_addr` nor `addr_to_peer_id` must retain a
    // stale alias for the evicted candidate at its own address. Checked
    // against the RAW `connections_by_addr` table directly, not via
    // `get_existing_connection` — that accessor lazily self-heals a
    // disconnected entry it happens to read, which would silently mask
    // exactly the stale-alias condition this test exists to catch.
    assert!(
        handle
            .registry
            .connection_pool
            .connections_by_addr
            .read_sync(&attacker_addr, |_, _| ())
            .is_none(),
        "connections_by_addr must not retain a stale alias for an instance evicted before \
         this indexing ever ran"
    );
    assert!(
        handle
            .registry
            .connection_pool
            .addr_to_peer_id
            .read_sync(&attacker_addr, |_, _| ())
            .is_none(),
        "addr_to_peer_id must not retain a stale alias for an instance evicted before this \
         indexing ever ran"
    );

    // `connection_counter` must reflect only the eviction of the
    // original `existing` outbound (its own count released) — the
    // candidate that was evicted before ever being durably indexed must
    // never leave a zombie contribution behind.
    assert_eq!(
        handle.registry.connection_pool.raw_connection_counter(),
        0,
        "connection_counter must not carry a zombie contribution for a candidate that was \
         evicted before `finish_indexing_accepted_connection` ever durably indexed it"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

/// RED (review finding P1, `finish_indexing_accepted_connection` /
/// `handle_incoming_connection_tls`'s `AcceptIncoming`/`ReplaceExisting`
/// arms): `finish_indexing_accepted_connection` indexes + counts
/// `peer_state_addr` and revalidates against a concurrent evict — but
/// AFTER it returns `true`, `handle_incoming_connection_tls` adds a
/// SEPARATE, unconditional `peer_addr` (ephemeral TCP source address)
/// alias into `connections_by_addr`/`addr_to_peer_id`, entirely OUTSIDE
/// that guarded/revalidated operation. A concurrent evict of this exact
/// instance landing in the window between the helper's own
/// `peer_state_addr` write and that later, unguarded `peer_addr` write
/// can only sweep whichever alias exists at that moment
/// (`peer_state_addr` — the eviction removes it, releases the count,
/// aborts tasks) and has no way to reach the not-yet-written `peer_addr`
/// alias at all. The caller then resurrects
/// `connections_by_addr[peer_addr]`/`addr_to_peer_id[peer_addr]` for the
/// already-evicted, already-aborted connection regardless — a stale
/// ephemeral alias for a dead session that later lookups/failure-handling
/// can observe.
///
/// Uses a `sender_bind_addr` that resolves to an address DIFFERENT from
/// the raw TCP source address passed to `handle_incoming_connection_tls`,
/// so `peer_state_addr` and the ephemeral `peer_addr` genuinely differ.
/// Pins the concurrent evict via the new
/// `InboundAcceptEphemeralAliasAttempt` instrumentation event, which
/// fires immediately before the separate ephemeral alias write, with the
/// `peer_state_addr` alias already durable. The hook evicts the
/// candidate's own just-published session at that exact point, modelling
/// a genuine concurrent evict landing in the narrow window between the
/// two alias writes.
///
/// RED at HEAD (before the fix folds both writes into one guarded,
/// revalidated operation): `connections_by_addr[peer_addr]` and
/// `addr_to_peer_id[peer_addr]` both end up pointing at the evicted,
/// already-aborted instance (the caller's separate unconditional insert
/// runs after the evict and has no guard to consult), while
/// `connections_by_addr[peer_state_addr]` / `addr_to_peer_id[peer_state_addr]`
/// are correctly absent (the evict's own sweep found and removed those)
/// and `connection_counter` correctly carries no zombie contribution —
/// i.e. only the ephemeral alias is left stale. GREEN after the fix:
/// neither address's `connections_by_addr` nor `addr_to_peer_id` entry
/// points at the evicted instance.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_accept_ephemeral_alias_evicted_midwindow_leaves_no_stale_alias()
-> crate::Result<()> {
    // `ordered_keypairs` returns `(lower, higher)` regardless of
    // argument order, so bind `local_keypair` to the HIGHER NodeId
    // (preferring inbound for this remote) by taking the pair reversed.
    let (remote_keypair, local_keypair) = ordered_keypairs(
        "ephemeral-alias-mw-remote-lower",
        "ephemeral-alias-mw-local-higher",
    );
    let remote_peer_id = remote_keypair.peer_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    assert!(
        !handle
            .registry
            .should_keep_connection(&remote_peer_id, true),
        "test precondition: local's higher GossipNodeId must not prefer outbound for this \
         remote"
    );
    assert!(
        handle
            .registry
            .should_keep_connection(&remote_peer_id, false),
        "test precondition: local's higher GossipNodeId must prefer inbound for this remote"
    );

    // The existing, live, WRONG-DIRECTION outbound connection the
    // `ReplaceExisting` decision below is computed about.
    let existing_addr: SocketAddr = "127.0.0.1:41221".parse().unwrap();
    let (existing_io, _existing_peer) = tokio::io::duplex(1024);
    let (existing_stream_handle, _writer_task, _reader_task) =
        crate::connection_pool::LockFreeStreamHandle::new(
            existing_io,
            existing_addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default(),
            handle.registry.config.schema_hash,
            None,
        );
    let mut existing = crate::connection_pool::LockFreeConnection::new(
        existing_addr,
        crate::connection_pool::ConnectionDirection::Outbound,
    );
    existing.stream_handle = Some(Arc::new(existing_stream_handle));
    existing.set_state(crate::connection_pool::ConnectionState::Connected);
    let existing = Arc::new(existing);
    assert!(handle.registry.connection_pool.add_connection_by_peer_id(
        remote_peer_id.clone(),
        existing_addr,
        existing.clone(),
    ));

    let baseline = handle.registry.connection_pool.raw_connection_counter();
    assert_eq!(
        baseline, 1,
        "test precondition: exactly one counted session"
    );

    // The raw TCP source address (`peer_addr`) the accept arrives from —
    // deliberately different from the advertised bind address below, so
    // `peer_state_addr` and the ephemeral `peer_addr` genuinely differ.
    let attacker_addr: SocketAddr = "127.0.0.1:41223".parse().unwrap();
    // The advertised `sender_bind_addr`, loopback (matching
    // `attacker_addr`'s loopback source, so it resolves) with a
    // non-zero port distinct from `attacker_addr` — this becomes
    // `peer_state_addr`.
    let advertised_bind_addr: SocketAddr = "127.0.0.1:41224".parse().unwrap();
    assert_ne!(
        attacker_addr, advertised_bind_addr,
        "test precondition: peer_addr and peer_state_addr must genuinely differ"
    );
    // This test is about the post-verification two-alias indexing window,
    // not about trusting a self-reported address. Reserve the advertised
    // address as operator-owned so it remains Verified under the address
    // ownership policy.
    handle
        .registry
        .configure_peer(remote_peer_id.clone(), advertised_bind_addr)
        .await;

    let _guard = {
        let pool = handle.registry.connection_pool.clone();
        let peer_id = remote_peer_id.clone();
        crate::lifecycle::TransportLifecycleRecorderGuard::install(Arc::new(move |event| {
            if let crate::TransportLifecycleEvent::InboundAcceptEphemeralAliasAttempt {
                peer: event_peer,
                ..
            } = &event
                && *event_peer == peer_id
            {
                // Deregister first: `disconnect_connection_instance`
                // below fires its own (non-matching) `SessionRemoved`
                // event through this same global hook, avoiding
                // reentrant invocation.
                crate::set_transport_lifecycle_recorder(None);
                // The candidate's own `peer_state_addr` alias is
                // already durable by the time this event fires, but the
                // ephemeral `peer_addr` alias has not been written yet.
                // Evict the candidate's own just-published session by
                // identity, modelling a genuine concurrent evict landing
                // in exactly this narrow window.
                if let Some(current) = pool.get_connection_by_peer_id(&peer_id) {
                    let evicted = pool.disconnect_connection_instance(&peer_id, &current);
                    assert!(
                        evicted,
                        "test setup: the simulated concurrent evict must actually match \
                         and clear the candidate's own just-published session"
                    );
                }
            }
        }))
    };

    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let msg = crate::registry::RegistryMessage::FullSyncRequest {
        sender_peer_id: remote_peer_id.clone(),
        sender_bind_addr: Some(advertised_bind_addr.to_string()),
        sequence: 1,
        wall_clock_time: crate::current_timestamp(),
    };
    write_initial_gossip(&mut writer, &msg).await;

    let _outcome = tokio::time::timeout(
        Duration::from_secs(5),
        handle_incoming_connection_tls(
            reader,
            attacker_addr,
            handle.registry.clone(),
            Some(Arc::downgrade(&handle.registry)),
            Some(remote_keypair.peer_id().to_node_id()),
            None,
        ),
    )
    .await
    .expect(
        "handle_incoming_connection_tls must not hang after the candidate's own tasks were \
         aborted by the simulated mid-window evict",
    );

    // The candidate was evicted before it was ever fully, durably
    // indexed, and nothing re-published for this peer afterward: the
    // session must be provably empty.
    assert!(
        handle
            .registry
            .connection_pool
            .get_connection_by_peer_id(&remote_peer_id)
            .is_none(),
        "no connection must remain the peer's current session: the candidate was evicted \
         in the mid-window race and never re-published"
    );

    // Neither address's `connections_by_addr` nor `addr_to_peer_id` may
    // retain a stale alias for the evicted candidate — checked against
    // the RAW tables directly, not via `get_existing_connection`, which
    // lazily self-heals a disconnected entry it happens to read and
    // would silently mask exactly the stale-alias condition this test
    // exists to catch.
    for addr in [advertised_bind_addr, attacker_addr] {
        assert!(
            handle
                .registry
                .connection_pool
                .connections_by_addr
                .read_sync(&addr, |_, _| ())
                .is_none(),
            "connections_by_addr[{addr}] must not retain a stale alias for an instance \
             evicted before this indexing was ever fully, durably completed"
        );
        assert!(
            handle
                .registry
                .connection_pool
                .addr_to_peer_id
                .read_sync(&addr, |_, _| ())
                .is_none(),
            "addr_to_peer_id[{addr}] must not retain a stale alias for an instance evicted \
             before this indexing was ever fully, durably completed"
        );
    }

    // `connection_counter` must reflect only the eviction of the
    // original `existing` outbound (its own count released) — the
    // candidate that was evicted mid-window must never leave a zombie
    // contribution behind under either address.
    assert_eq!(
        handle.registry.connection_pool.raw_connection_counter(),
        0,
        "connection_counter must not carry a zombie contribution for a candidate evicted \
         mid-window, before its ephemeral alias was ever durably indexed"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

/// `LockFreeConnection::new`'s default (`session_source == addr`)
/// only matches the inbound invariant -- `session_source` must be the
/// remote's own ephemeral TCP source -- when the connection happens to
/// be keyed by that same source. Once address arbitration already knows
/// this peer's advertised bind address, the connection is keyed by THAT
/// address instead (`peer_state_addr` != `peer_addr`), and the
/// unmodified default silently diverges from `ReadContext::session_source`
/// (built from the raw `peer_addr` a few lines above the connection
/// itself). That divergence breaks `peer_info_is_from_current_session`'s
/// case-3 self-heal: `current.session_source` no longer matches a live
/// inbound successor's own traffic, so a stale, superseded session's
/// exemption can never expire and the successor's FullSyncs are rejected
/// forever.
///
/// Same `peer_state_addr` != `peer_addr` setup as
/// `inbound_accept_ephemeral_alias_evicted_midwindow_leaves_no_stale_alias`
/// above, without the mid-window eviction -- this only needs the accepted
/// connection to be published, then inspects its `session_source`
/// directly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_accept_session_source_is_the_ephemeral_tcp_source_not_the_bind_key()
-> crate::Result<()> {
    let (remote_keypair, local_keypair) =
        ordered_keypairs("session-source-remote-lower", "session-source-local-higher");
    let remote_peer_id = remote_keypair.peer_id();
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    // The raw TCP source address the accept arrives from — deliberately
    // different from the advertised bind address below, so
    // `peer_state_addr` (the connection's index key) and the ephemeral
    // `peer_addr` genuinely differ.
    let attacker_addr: SocketAddr = "127.0.0.1:41423".parse().unwrap();
    let advertised_bind_addr: SocketAddr = "127.0.0.1:41424".parse().unwrap();
    assert_ne!(
        attacker_addr, advertised_bind_addr,
        "test precondition: peer_addr and peer_state_addr must genuinely differ"
    );

    // Reserve the advertised address as operator-owned so it resolves to
    // a Verified claim and `peer_state_addr` becomes `advertised_bind_addr`,
    // not the raw TCP source.
    handle
        .registry
        .configure_peer(remote_peer_id.clone(), advertised_bind_addr)
        .await;

    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let msg = crate::registry::RegistryMessage::FullSyncRequest {
        sender_peer_id: remote_peer_id.clone(),
        sender_bind_addr: Some(advertised_bind_addr.to_string()),
        sequence: 1,
        wall_clock_time: crate::current_timestamp(),
    };
    write_initial_gossip(&mut writer, &msg).await;

    // The accepted case keeps the accept task alive reading further
    // traffic on the still-open duplex stream, so it is spawned rather
    // than awaited directly — the assertions below only need the
    // connection to reach the pool, not the task to finish.
    let _accept_task = tokio::spawn(handle_incoming_connection_tls(
        reader,
        attacker_addr,
        handle.registry.clone(),
        Some(Arc::downgrade(&handle.registry)),
        Some(remote_keypair.peer_id().to_node_id()),
        None,
    ));

    let published = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(conn) = handle
                .registry
                .connection_pool
                .get_connection_by_peer_id(&remote_peer_id)
            {
                return conn;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the inbound connection must be published within the timeout");

    assert_eq!(
        published.addr, advertised_bind_addr,
        "test precondition: the connection must be keyed by the advertised bind address"
    );
    assert_eq!(
        published.session_source, attacker_addr,
        "session_source must be the connection's own ephemeral TCP source, matching \
         ReadContext::session_source, not the bind-address key it's indexed under"
    );

    drop(writer);
    handle.shutdown_and_wait().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn inbound_gossip_rejects_sender_not_bound_to_tls_certificate() -> crate::Result<()> {
    let (local_keypair, claimed_keypair) =
        ordered_keypairs("inbound-identity-local-a", "inbound-identity-claimed-b");
    let imposter_keypair = crate::KeyPair::new_for_testing("inbound-identity-imposter");
    let mut config = test_cfg();
    config.key_pair = Some(local_keypair.clone());
    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        local_keypair.to_secret_key(),
        Some(config),
        TestNoopBootstrap,
    )
    .await?;

    let claimed_peer_id = claimed_keypair.peer_id();
    let attacker_addr: SocketAddr = "127.0.0.1:41003".parse().unwrap();
    let (mut writer, reader) = tokio::io::duplex(64 * 1024);
    let msg = crate::registry::RegistryMessage::FullSyncRequest {
        sender_peer_id: claimed_peer_id.clone(),
        sender_bind_addr: None,
        sequence: 1,
        wall_clock_time: crate::current_timestamp(),
    };
    write_initial_gossip(&mut writer, &msg).await;

    let outcome = handle_incoming_connection_tls(
        reader,
        attacker_addr,
        handle.registry.clone(),
        Some(Arc::downgrade(&handle.registry)),
        Some(imposter_keypair.peer_id().to_node_id()),
        None,
    )
    .await;

    assert!(matches!(
        outcome,
        ConnectionCloseOutcome::Normal { node_id: None }
    ));
    assert!(
        !handle
            .registry
            .connection_pool
            .has_connection_by_peer_id(&claimed_peer_id),
        "a gossip sender that does not match the TLS client certificate must not be registered"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn snapshot_known_actors_includes_local_and_known_and_is_sorted() -> crate::Result<()> {
    let h = new_registry("127.0.0.1:0".parse().unwrap(), "snap").await?;
    let bind = h.registry.bind_addr;

    h.register("b_local".to_string(), bind).await?;

    // Simulate a remote-gossiped entry (known_actors) without wiring up a full mesh.
    let remote_loc = RemoteActorLocation::new_with_peer(
        "127.0.0.1:9999".parse().unwrap(),
        h.registry.peer_id.clone(),
    );
    let _ = h
        .registry
        .actor_state
        .known_actors
        .upsert_sync("a_known".to_string(), remote_loc);

    // Duplicate name in known + local: local must win.
    let remote_loc2 = RemoteActorLocation::new_with_peer(
        "127.0.0.1:7777".parse().unwrap(),
        h.registry.peer_id.clone(),
    );
    let _ = h
        .registry
        .actor_state
        .known_actors
        .upsert_sync("b_local".to_string(), remote_loc2);

    let snap = h.snapshot_known_actors();
    assert_eq!(snap.len(), 2);
    assert_eq!(snap[0].0.as_str(), "a_known");
    assert_eq!(snap[1].0.as_str(), "b_local");

    let b = snap.iter().find(|(n, _)| n == "b_local").unwrap();
    assert_eq!(b.1.address, bind.to_string());

    h.shutdown_and_wait().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_with_transport_stack_bootstraps_test_tls_runtime() -> crate::Result<()> {
    let keypair = KeyPair::new_for_testing("stack-bootstrap");
    let mut config = test_cfg();
    config.key_pair = Some(keypair.clone());

    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        keypair.to_secret_key(),
        Some(config),
        TestTlsBootstrap,
    )
    .await?;
    handle.shutdown_and_wait().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn add_peer_connect_marks_peer_required_for_supervisor() -> crate::Result<()> {
    let keypair = KeyPair::new_for_testing("manual-required-local");
    let mut config = test_cfg();
    config.key_pair = Some(keypair.clone());
    config.connection_timeout = Duration::from_millis(10);

    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        keypair.to_secret_key(),
        Some(config),
        TestTlsBootstrap,
    )
    .await?;

    let peer_id = KeyPair::new_for_testing("manual-required-remote").peer_id();
    let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let peer = handle.add_peer(&peer_id).await;
    let _ = peer.connect(&addr).await;

    assert_eq!(
        handle.registry.connection_pool.list_configured_peers(),
        vec![(peer_id, addr)],
        "manual add_peer().connect() peers must be supervised as required peers"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn add_peer_connect_discovered_does_not_mark_peer_required() -> crate::Result<()> {
    let keypair = KeyPair::new_for_testing("manual-discovered-local");
    let mut config = test_cfg();
    config.key_pair = Some(keypair.clone());
    config.connection_timeout = Duration::from_millis(10);

    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        keypair.to_secret_key(),
        Some(config),
        TestTlsBootstrap,
    )
    .await?;

    let peer_id = KeyPair::new_for_testing("manual-discovered-remote").peer_id();
    let addr: SocketAddr = "127.0.0.1:9".parse().unwrap();
    let peer = handle.add_peer(&peer_id).await;
    let _ = peer.connect_discovered(&addr).await;

    assert_eq!(
        handle
            .registry
            .connection_pool
            .get_configured_peer_addr(&peer_id),
        Some(addr),
        "discovered route should remain available for direct lookups"
    );
    assert!(
        handle
            .registry
            .connection_pool
            .list_configured_peers()
            .is_empty(),
        "discovered route must not be supervised as a required peer"
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn new_with_transport_stack_applies_connection_recovery_policy() -> crate::Result<()> {
    let keypair = KeyPair::new_for_testing("stack-recovery");
    let mut config = test_cfg();
    config.key_pair = Some(keypair.clone());

    let handle = GossipRegistryHandle::new_with_transport_stack(
        "127.0.0.1:0".parse().unwrap(),
        keypair.to_secret_key(),
        Some(config),
        TestRecoveringBootstrap,
    )
    .await?;

    assert_eq!(
        handle.registry.config.connection_recovery,
        crate::ConnectionRecoveryPolicy::aggressive_ask_timeout_recovery()
    );

    handle.shutdown_and_wait().await;
    Ok(())
}

#[test]
fn bind_with_backoff_impl_honors_cancellation() {
    use std::sync::mpsc;

    let cancel = Arc::new(AtomicBool::new(false));

    // Flip the cancel flag shortly after the blocking loop starts.
    let flip = cancel.clone();
    std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(50));
        flip.store(true, Ordering::Relaxed);
    });

    // Run the blocking bind on its own thread with a bind_fn that always
    // reports sandbox EPERM (raw OS error 1), so the backoff loop never
    // terminates on its own within the test window.
    let (tx, rx) = mpsc::channel();
    let bind_cancel = cancel.clone();
    std::thread::spawn(move || {
        let res =
            bind_with_backoff_impl(&bind_cancel, || Err(std::io::Error::from_raw_os_error(1)));
        let _ = tx.send(res);
    });

    // A cancelled bind must abandon the backoff loop promptly. Without the
    // cancel check the loop runs to the multi-second EPERM deadline and this
    // recv times out (the seam-only stage).
    let res = rx
        .recv_timeout(Duration::from_millis(500))
        .expect("bind_with_backoff_impl must return within 500ms of cancellation");
    assert!(
        matches!(res, Err(GossipError::Shutdown)),
        "cancelled bind must return GossipError::Shutdown, got {res:?}"
    );
}

#[tokio::test]
async fn bind_with_backoff_impl_releases_port_when_cancelled_after_bind() {
    // Reserve a currently-free port, then release it so the bind below can
    // claim (and must then release) it.
    let addr = {
        let probe = std::net::TcpListener::bind("127.0.0.1:0").expect("probe bind");
        let addr = probe.local_addr().expect("probe addr");
        drop(probe);
        addr
    };

    // bind_fn succeeds and flips cancel immediately after a successful bind;
    // the post-bind cancel check must drop the listener and return Shutdown.
    let cancel = Arc::new(AtomicBool::new(false));
    let after_bind = cancel.clone();
    let res = bind_with_backoff_impl(&cancel, move || {
        let std_listener = std::net::TcpListener::bind(addr)?;
        std_listener.set_nonblocking(true)?;
        let listener = TcpListener::from_std(std_listener)?;
        after_bind.store(true, Ordering::Relaxed);
        Ok(listener)
    });
    assert!(
        matches!(res, Err(GossipError::Shutdown)),
        "cancelled-after-bind must return Shutdown, got {res:?}"
    );

    // The port must be free again immediately: the cancelled bind dropped it.
    std::net::TcpListener::bind(addr).expect("port must be released after cancelled bind");
}

/// R4/R5: the maintenance timer only *schedules* peer sweeps and
/// application callbacks; it never awaits either inline. Every wait is
/// bounded by a timeout so a regression is an assertion, not a hang.
mod maintenance_scheduling {
    use super::*;
    use crate::registry::PeerLivenessHandler;
    use futures::future::BoxFuture;
    use std::sync::atomic::AtomicUsize;
    use tokio::net::TcpListener;
    use tokio::sync::{Semaphore, mpsc};

    const WAIT: Duration = Duration::from_secs(5);

    fn maintenance_cfg() -> GossipConfig {
        GossipConfig {
            // A normal, short gossip interval: gossip rounds run on their
            // own owned task, so they must not disturb the sweep, cleanup
            // or callback paths under test.
            gossip_interval: Duration::from_millis(50),
            cleanup_interval: Duration::from_millis(30),
            peer_supervisor_interval: Duration::from_millis(30),
            // Zero TTL: any known actor of an unconnected owner is stale,
            // so its removal proves the cleanup tick ran.
            actor_ttl: Duration::ZERO,
            ask_window: 1024,
            ..Default::default()
        }
    }

    async fn start(seed: &str) -> GossipRegistryHandle<TestTlsBootstrap> {
        start_with(seed, maintenance_cfg()).await
    }

    async fn start_with(seed: &str, cfg: GossipConfig) -> GossipRegistryHandle<TestTlsBootstrap> {
        let keypair = crate::KeyPair::new_for_testing(seed);
        GossipRegistryHandle::new_with_transport_stack(
            "127.0.0.1:0".parse().unwrap(),
            keypair.to_secret_key(),
            Some(cfg),
            TestTlsBootstrap,
        )
        .await
        .expect("start registry")
    }

    /// A loopback port nothing listens on: a dial is refused at once.
    fn refused_addr() -> SocketAddr {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap()
    }

    /// Accepts TCP and then says nothing: a dial over TLS parks in the
    /// handshake until the supervisor's per-attempt budget fires.
    struct StalledPeer {
        addr: SocketAddr,
        accepted_rx: mpsc::UnboundedReceiver<()>,
        sockets: Arc<std::sync::Mutex<Vec<tokio::net::TcpStream>>>,
        task: tokio::task::JoinHandle<()>,
    }

    impl StalledPeer {
        async fn bind() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (tx, accepted_rx) = mpsc::unbounded_channel();
            let sockets = Arc::new(std::sync::Mutex::new(Vec::new()));
            let held = sockets.clone();
            let task = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    held.lock().unwrap().push(socket);
                    let _ = tx.send(());
                }
            });
            Self {
                addr,
                accepted_rx,
                sockets,
                task,
            }
        }

        async fn wait_for_dial(&mut self) {
            tokio::time::timeout(WAIT, self.accepted_rx.recv())
                .await
                .expect("the supervisor never dialed the stalled peer")
                .expect("accept loop ended");
        }

        fn accepted(&self) -> usize {
            self.sockets.lock().unwrap().len()
        }
    }

    impl Drop for StalledPeer {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    struct DropCount(Arc<AtomicUsize>);
    impl Drop for DropCount {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// Liveness handler whose callbacks park on a gate until released.
    struct GatedLiveness {
        gate: Semaphore,
        entered: AtomicUsize,
        delivered: std::sync::Mutex<Vec<(crate::PeerId, bool)>>,
        future_drops: Arc<AtomicUsize>,
    }

    impl GatedLiveness {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                gate: Semaphore::new(0),
                entered: AtomicUsize::new(0),
                delivered: std::sync::Mutex::new(Vec::new()),
                future_drops: Arc::new(AtomicUsize::new(0)),
            })
        }

        fn release(&self) {
            self.gate.add_permits(1_000);
        }

        fn delivered_peers(&self) -> Vec<crate::PeerId> {
            self.delivered
                .lock()
                .unwrap()
                .iter()
                .map(|(peer, _)| peer.clone())
                .collect()
        }
    }

    impl PeerLivenessHandler for GatedLiveness {
        fn handle_peer_liveness(
            &self,
            peer_id: crate::PeerId,
            _addr: SocketAddr,
            reachable: bool,
            _reason: String,
        ) -> BoxFuture<'_, ()> {
            Box::pin(async move {
                let _drop = DropCount(self.future_drops.clone());
                self.entered.fetch_add(1, Ordering::SeqCst);
                let _permit = self.gate.acquire().await;
                self.delivered.lock().unwrap().push((peer_id, reachable));
            })
        }
    }

    async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
        tokio::time::timeout(WAIT, async {
            while !cond() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for: {what}"));
    }

    fn plant_stale_actor(handle: &GossipRegistryHandle<TestTlsBootstrap>, name: &str) {
        let owner = crate::KeyPair::new_for_testing("stale-actor-owner").peer_id();
        let _ = handle.registry.actor_state.known_actors.upsert_sync(
            name.to_string(),
            crate::RemoteActorLocation::new_with_peer("127.0.0.1:9".parse().unwrap(), owner),
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn held_liveness_callback_does_not_stall_cleanup_or_other_peers() {
        let handle = start("maint-held-callback").await;
        let handler = GatedLiveness::new();
        handle
            .registry
            .set_peer_liveness_handler(handler.clone())
            .await;

        let peer_a = crate::KeyPair::new_for_testing("maint-cb-peer-a").peer_id();
        let peer_b = crate::KeyPair::new_for_testing("maint-cb-peer-b").peer_id();
        handle
            .registry
            .configure_peer(peer_a.clone(), refused_addr())
            .await;
        handle
            .registry
            .configure_peer(peer_b.clone(), refused_addr())
            .await;

        // The first edge's callback is now parked at the gate.
        eventually("a liveness callback to be entered", || {
            handler.entered.load(Ordering::SeqCst) >= 1
        })
        .await;
        let sweeps_at_hold = handle
            .registry
            .maintenance_stats
            .sweeps_started
            .load(Ordering::SeqCst);

        // Cleanup must keep running while the callback is parked.
        plant_stale_actor(&handle, "stale-while-callback-held");
        eventually("stale actor cleanup while a callback is held", || {
            !handle
                .registry
                .actor_state
                .known_actors
                .contains_sync("stale-while-callback-held")
        })
        .await;

        // ...and so must the sweep, for every configured peer.
        eventually("both peers swept while a callback is held", || {
            handle.registry.peer_liveness_reachable(&peer_a) == Some(false)
                && handle.registry.peer_liveness_reachable(&peer_b) == Some(false)
        })
        .await;
        eventually("further sweeps while a callback is held", || {
            handle
                .registry
                .maintenance_stats
                .sweeps_started
                .load(Ordering::SeqCst)
                >= sweeps_at_hold + 3
        })
        .await;
        assert_eq!(
            handler.delivered_peers().len(),
            0,
            "the barrier is still held: nothing delivered yet"
        );

        // Releasing the barrier delivers every queued edge, in order.
        handler.release();
        eventually("both parked/queued liveness edges to be delivered", || {
            handler.delivered_peers().len() == 2
        })
        .await;
        let delivered = handler.delivered_peers();
        assert!(delivered.contains(&peer_a) && delivered.contains(&peer_b));

        handle.shutdown_and_wait().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn held_dial_does_not_stall_cleanup_or_unrelated_peer_and_sweeps_do_not_multiply() {
        let handle = start("maint-held-dial").await;
        // Let the timer's immediate first tick (an empty sweep) finish so
        // both peers are in the snapshot of the sweep we hold.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut stalled = StalledPeer::bind().await;
        let stalled_peer = crate::KeyPair::new_for_testing("maint-dial-stalled").peer_id();
        let other_peer = crate::KeyPair::new_for_testing("maint-dial-other").peer_id();
        // The unrelated peer is configured first, so any sweep that
        // contains the stalled peer also contains it.
        handle
            .registry
            .configure_peer(other_peer.clone(), refused_addr())
            .await;
        handle
            .registry
            .configure_peer(stalled_peer.clone(), stalled.addr)
            .await;

        stalled.wait_for_dial().await;
        let held_at = Instant::now();
        // Count from the sweep that is now held in the dial.
        let stats = &handle.registry.maintenance_stats;
        assert_eq!(
            stats.sweeps_in_flight.load(Ordering::SeqCst),
            1,
            "test precondition: one sweep is held in the dial"
        );
        let sweeps_at_hold = stats.sweeps_started.load(Ordering::SeqCst);

        // The held dial must not delay the cleanup tick or the unrelated
        // peer's sweep step (the dial itself is held for several hundred ms).
        plant_stale_actor(&handle, "stale-while-dial-held");
        tokio::time::timeout(Duration::from_millis(250), async {
            loop {
                let cleaned = !handle
                    .registry
                    .actor_state
                    .known_actors
                    .contains_sync("stale-while-dial-held");
                let other_swept =
                    handle.registry.peer_liveness_reachable(&other_peer) == Some(false);
                if cleaned && other_swept {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "cleanup and the unrelated peer must progress while a dial is held \
                 (cleaned={}, other_swept={:?})",
                !handle
                    .registry
                    .actor_state
                    .known_actors
                    .contains_sync("stale-while-dial-held"),
                handle.registry.peer_liveness_reachable(&other_peer),
            )
        });

        // Many supervisor ticks elapse while that sweep is held; none may
        // start a second sweep or a second dial.
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert!(
            held_at.elapsed() < Duration::from_millis(350),
            "test precondition: still inside the dial hold"
        );
        assert_eq!(
            stats.sweeps_started.load(Ordering::SeqCst),
            sweeps_at_hold,
            "ticks during a held sweep must not start another sweep (elapsed={:?}, inflight={}, skipped={})",
            held_at.elapsed(),
            stats.sweeps_in_flight.load(Ordering::SeqCst),
            stats.ticks_skipped_busy.load(Ordering::SeqCst),
        );
        assert_eq!(stats.sweeps_max_in_flight.load(Ordering::SeqCst), 1);
        assert!(
            stats.ticks_skipped_busy.load(Ordering::SeqCst) >= 3,
            "ticks that find the sweep running must be skipped, and counted"
        );
        assert_eq!(stalled.accepted(), 1, "exactly one dial reached the peer");

        handle.shutdown_and_wait().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_retires_the_held_sweep_and_schedules_nothing_more() {
        let handle = start("maint-shutdown-sweep").await;
        let mut stalled = StalledPeer::bind().await;
        let peer = crate::KeyPair::new_for_testing("maint-shutdown-stalled").peer_id();
        handle
            .registry
            .configure_peer(peer.clone(), stalled.addr)
            .await;
        stalled.wait_for_dial().await;
        let registry = handle.registry.clone();
        assert_eq!(
            registry
                .maintenance_stats
                .sweeps_in_flight
                .load(Ordering::SeqCst),
            1,
            "test precondition: the sweep is held in the dial"
        );

        handle.shutdown_and_wait().await;

        assert_eq!(
            registry
                .maintenance_stats
                .sweeps_in_flight
                .load(Ordering::SeqCst),
            0,
            "shutdown_and_wait must have retired (aborted and joined) the held sweep"
        );
        let started = registry
            .maintenance_stats
            .sweeps_started
            .load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            registry
                .maintenance_stats
                .sweeps_started
                .load(Ordering::SeqCst),
            started,
            "no sweep may be scheduled after shutdown"
        );
        assert_eq!(stalled.accepted(), 1, "no dial after shutdown");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_retires_the_callback_worker_and_releases_the_held_callback() {
        let handle = start("maint-shutdown-callback").await;
        let handler = GatedLiveness::new();
        let weak_handler = Arc::downgrade(&handler);
        handle
            .registry
            .set_peer_liveness_handler(handler.clone())
            .await;
        let peer = crate::KeyPair::new_for_testing("maint-shutdown-cb-peer").peer_id();
        handle
            .registry
            .configure_peer(peer.clone(), refused_addr())
            .await;
        eventually("a liveness callback to be entered", || {
            handler.entered.load(Ordering::SeqCst) >= 1
        })
        .await;
        let drops = handler.future_drops.clone();
        assert_eq!(drops.load(Ordering::SeqCst), 0);

        handle.shutdown_and_wait().await;

        assert_eq!(
            drops.load(Ordering::SeqCst),
            1,
            "the parked callback future must be dropped (aborted) by shutdown"
        );
        drop(handler);
        assert!(
            weak_handler.upgrade().is_none(),
            "shutdown must not retain the handler through a queued/in-flight callback"
        );
    }

    /// Gossip rounds dial peers and so can stall; they must run on their own
    /// owned single-flight task, never on the maintenance timer. A dial to
    /// a configured peer held at the barrier must not stall cleanup or an
    /// unrelated peer, must not multiply rounds, and must not lose an
    /// immediate-gossip request made while the round is in flight.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn held_gossip_dial_does_not_stall_timer_and_immediate_request_is_not_lost() {
        let handle = start_with(
            "maint-held-gossip",
            GossipConfig {
                // A normal, short gossip interval: periodic rounds are due
                // continuously while the dial is held.
                gossip_interval: Duration::from_millis(50),
                enable_peer_discovery: true,
                // The gossip dial is held for the connection timeout.
                connection_timeout: Duration::from_millis(1500),
                ..maintenance_cfg()
            },
        )
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut stalled = StalledPeer::bind().await;
        let other_peer = crate::KeyPair::new_for_testing("maint-gossip-other").peer_id();
        handle
            .registry
            .configure_peer(other_peer.clone(), refused_addr())
            .await;
        // A gossip-only peer: the supervisor sweep does not dial it, so the
        // held dial below is the gossip round's own.
        handle.registry.add_peer(stalled.addr).await;
        stalled.wait_for_dial().await;
        let held_at = Instant::now();

        // The held dial must not delay the cleanup tick or the unrelated
        // peer's sweep step.
        plant_stale_actor(&handle, "stale-while-gossip-held");
        tokio::time::timeout(Duration::from_millis(300), async {
            loop {
                let cleaned = !handle
                    .registry
                    .actor_state
                    .known_actors
                    .contains_sync("stale-while-gossip-held");
                let other_swept =
                    handle.registry.peer_liveness_reachable(&other_peer) == Some(false);
                if cleaned && other_swept {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "cleanup and the unrelated peer must progress while a gossip dial is held \
                 (cleaned={}, other_swept={:?})",
                !handle
                    .registry
                    .actor_state
                    .known_actors
                    .contains_sync("stale-while-gossip-held"),
                handle.registry.peer_liveness_reachable(&other_peer),
            )
        });

        // A gossip round is held in a dial; further ticks must not multiply it.
        let gossip = handle.registry.gossip_stats.clone();
        eventually("a gossip round to be held in its dial", || {
            gossip.sweeps_in_flight.load(Ordering::SeqCst) == 1
        })
        .await;
        let started_at_hold = gossip.sweeps_started.load(Ordering::SeqCst);
        // Observe real timer progress, but don't assume how many polls the
        // scheduler will fit into a fixed sleep. Then drive the same admission
        // path synchronously; concurrent timer ticks may also increment it.
        let initial = gossip.ticks_skipped_busy.load(Ordering::SeqCst);
        eventually("a busy tick during the held gossip dial", || {
            gossip.ticks_skipped_busy.load(Ordering::SeqCst) > initial
        })
        .await;
        for _ in 0..3 {
            let before = gossip.ticks_skipped_busy.load(Ordering::SeqCst);
            request_gossip(&handle.registry, crate::registry::GOSSIP_PERIODIC);
            assert!(
                gossip.ticks_skipped_busy.load(Ordering::SeqCst) > before,
                "each periodic request during the held dial must count as busy"
            );
        }
        assert!(
            held_at.elapsed() < Duration::from_millis(1200),
            "test precondition: still inside the dial hold"
        );
        assert_eq!(
            gossip.sweeps_started.load(Ordering::SeqCst),
            started_at_hold,
            "periodic ticks during a held gossip round must not start another round"
        );
        assert_eq!(gossip.sweeps_max_in_flight.load(Ordering::SeqCst), 1);

        // An immediate request made during the hold is remembered...
        handle.registry.trigger_immediate_peer_gossip();
        eventually("the immediate request to be recorded", || {
            handle.registry.gossip_requests.load(Ordering::SeqCst)
                & crate::registry::GOSSIP_IMMEDIATE
                != 0
        })
        .await;
        // ...and delivered (claimed by a follow-up round) after the dial
        // is released by its timeout.
        eventually("the immediate request to be claimed after the hold", || {
            handle.registry.gossip_requests.load(Ordering::SeqCst)
                & crate::registry::GOSSIP_IMMEDIATE
                == 0
        })
        .await;
        assert!(
            gossip.sweeps_started.load(Ordering::SeqCst) > started_at_hold,
            "a follow-up round must carry the immediate request"
        );
        assert_eq!(gossip.sweeps_max_in_flight.load(Ordering::SeqCst), 1);

        handle.shutdown_and_wait().await;
        assert_eq!(gossip.sweeps_in_flight.load(Ordering::SeqCst), 0);
    }

    /// `shutdown_and_wait` must own the maintenance timer until it ends: an
    /// aborted timer task that cannot observe cancellation promptly (here a
    /// non-yielding step inside the cleanup arm) must not be detached by a
    /// join timeout.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_and_wait_does_not_detach_a_timer_that_cannot_stop_promptly() {
        let handle = start("maint-shutdown-timer").await;
        let addr = handle.registry.bind_addr;
        let entered = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));
        {
            let (entered, finished) = (entered.clone(), finished.clone());
            let hook: Arc<dyn Fn() + Send + Sync> = Arc::new(move || {
                if !entered.swap(true, Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(1500));
                    finished.store(true, Ordering::SeqCst);
                }
            });
            super::super::TIMER_TEST_HOOKS
                .lock()
                .unwrap()
                .insert(addr, hook);
        }
        // Blocking poll: the held timer pins a worker and can stall runtime timers.
        let deadline = std::time::Instant::now() + WAIT;
        while !entered.load(Ordering::SeqCst) {
            assert!(
                std::time::Instant::now() < deadline,
                "the timer never reached the cleanup arm"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        let started = Instant::now();
        handle.shutdown_and_wait().await;
        let returned_after = started.elapsed();
        super::super::TIMER_TEST_HOOKS.lock().unwrap().remove(&addr);

        assert!(
            finished.load(Ordering::SeqCst),
            "shutdown_and_wait returned after {returned_after:?} while the aborted timer \
             task was still running: its join handle was dropped, detaching it"
        );
    }

    /// A sweep over more configured peers than the dial limit runs them in
    /// waves: while every dial is held, at most `limit` are in flight, and
    /// the rest start as earlier ones release.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn sweep_dial_fan_out_is_bounded_and_progresses_as_dials_release() {
        const LIMIT: usize = 2;
        const PEERS: usize = 5;
        let handle = start_with(
            "maint-dial-fanout",
            GossipConfig {
                peer_sweep_dial_concurrency: LIMIT,
                // Gossip rounds dial known peers too; keep them out so only
                // the sweep's dials reach the stalled peers.
                gossip_interval: Duration::from_secs(3600),
                ..maintenance_cfg()
            },
        )
        .await;
        // Let the timer's immediate first tick (an empty sweep) finish.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut stalled = Vec::new();
        for i in 0..PEERS {
            let peer = StalledPeer::bind().await;
            let id = crate::KeyPair::new_for_testing(format!("maint-fanout-{i}")).peer_id();
            stalled.push((id, peer));
        }
        for (id, peer) in &stalled {
            handle.registry.configure_peer(id.clone(), peer.addr).await;
        }

        let dialed = |stalled: &[(crate::PeerId, StalledPeer)]| {
            stalled.iter().filter(|(_, p)| p.accepted() > 0).count()
        };
        eventually("the first wave of dials to arrive", || {
            dialed(&stalled) >= 1
        })
        .await;
        // Dials are held for the supervisor's per-attempt budget (900ms).
        // Sample the first ~600ms of the hold: never more than LIMIT.
        let window = Instant::now();
        let mut max_in_flight = 0;
        while window.elapsed() < Duration::from_millis(600) {
            max_in_flight = max_in_flight.max(dialed(&stalled));
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            max_in_flight <= LIMIT,
            "at most {LIMIT} dials may be in flight; {max_in_flight} peers were dialed \
             while every dial was held"
        );
        assert!(max_in_flight >= 1);

        // As the held dials release (budget expiry), later waves start.
        eventually("every peer to be dialed in a later wave", || {
            dialed(&stalled) == PEERS
        })
        .await;

        handle.shutdown_and_wait().await;
    }

    /// Liveness handler whose callback ignores cancellation: it blocks the
    /// worker thread (no await point) for a fixed time, then records that it
    /// finished.
    struct UncancellableLiveness {
        entered: AtomicBool,
        finished: AtomicBool,
        hold: Duration,
    }

    impl PeerLivenessHandler for UncancellableLiveness {
        fn handle_peer_liveness(
            &self,
            _peer_id: crate::PeerId,
            _addr: SocketAddr,
            _reachable: bool,
            _reason: String,
        ) -> BoxFuture<'_, ()> {
            Box::pin(async move {
                self.entered.store(true, Ordering::SeqCst);
                std::thread::sleep(self.hold);
                self.finished.store(true, Ordering::SeqCst);
            })
        }
    }

    /// A retired task that ignores cancellation must stay owned: shutdown
    /// may not return (dropping the join handle and so detaching the task)
    /// while the callback is still running.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn shutdown_does_not_detach_a_callback_that_ignores_cancellation() {
        let handle = start("maint-shutdown-uncancellable").await;
        let handler = Arc::new(UncancellableLiveness {
            entered: AtomicBool::new(false),
            finished: AtomicBool::new(false),
            hold: Duration::from_millis(1500),
        });
        let weak_handler = Arc::downgrade(&handler);
        handle
            .registry
            .set_peer_liveness_handler(handler.clone())
            .await;
        let peer = crate::KeyPair::new_for_testing("maint-uncancellable-peer").peer_id();
        handle
            .registry
            .configure_peer(peer.clone(), refused_addr())
            .await;
        // Poll on this (non-worker) thread with a blocking sleep: the
        // callback blocks a runtime worker, which can stall runtime timers,
        // so a runtime sleep here would not wake until the callback ends.
        let entry_deadline = std::time::Instant::now() + WAIT;
        while !handler.entered.load(Ordering::SeqCst) {
            assert!(
                std::time::Instant::now() < entry_deadline,
                "the uncancellable callback was never entered"
            );
            std::thread::sleep(Duration::from_millis(5));
        }

        let started = Instant::now();
        handle.shutdown_and_wait().await;

        assert!(
            handler.finished.load(Ordering::SeqCst),
            "shutdown returned after {:?} while the retired callback was still \
             running: its join handle was dropped, detaching it",
            started.elapsed()
        );
        drop(handler);
        assert!(
            weak_handler.upgrade().is_none(),
            "the callback's captures must be released by the time shutdown returns"
        );
    }
}

#[cfg(test)]
mod keepalive_apply_tests {
    use super::*;

    #[tokio::test]
    async fn tcp_keepalive_bootstrap_supports_builder_tls_runtime() {
        let a_keypair = crate::KeyPair::new_for_testing("keepalive-a");

        let handle = GossipRegistryHandle::new_with_transport_stack(
            "127.0.0.1:0".parse().unwrap(),
            a_keypair.to_secret_key(),
            None,
            crate::BuilderTlsBootstrap,
        )
        .await
        .unwrap();
        handle.shutdown_and_wait().await;
    }
}

#[cfg(test)]
mod gossip_send_outcome_tests {
    use super::gossip_send_outcome_to_result;

    /// Pins the invariant `handle_gossip_response`'s `FullSyncResponse` arm
    /// relies on: the periodic gossip loop can never observe a real
    /// response through `GossipResult::outcome`, because the only thing it
    /// ever sends is a fire-and-forget write outcome. If this ever starts
    /// returning `Ok(Some(_))`, `send_gossip_message_zero_copy`'s return
    /// type had to change to carry a response too -- see this function's
    /// doc comment for what must be fixed alongside that (`session_source`
    /// threading).
    #[test]
    fn gossip_send_outcome_never_carries_a_response_on_success() {
        assert!(gossip_send_outcome_to_result(Ok(())).unwrap().is_none());
    }

    #[test]
    fn gossip_send_outcome_still_propagates_send_errors() {
        let err = crate::GossipError::Shutdown;
        assert!(matches!(
            gossip_send_outcome_to_result(Err(err)),
            Err(crate::GossipError::Shutdown)
        ));
    }
}

#[cfg(test)]
mod inbound_tls_identity_tests {
    use super::inbound_tls_sender_is_authenticated;
    use crate::KeyPair;

    #[test]
    fn inbound_tls_sender_identity_requires_matching_certificate_node_id() {
        let authenticated = KeyPair::new_for_testing("inbound-tls-authenticated")
            .peer_id()
            .to_node_id();
        let claimed = KeyPair::new_for_testing("inbound-tls-claimed")
            .peer_id()
            .to_node_id();

        assert!(inbound_tls_sender_is_authenticated(
            Some(authenticated),
            authenticated
        ));
        assert!(!inbound_tls_sender_is_authenticated(None, authenticated));
        assert!(!inbound_tls_sender_is_authenticated(
            Some(authenticated),
            claimed
        ));
    }
}
