//! Wave R2 regression tests:
//! - REM-TLS-P1-01: Symmetric `PeerAllowlist` enforcement on outbound TLS dials & runtime revocation
//! - SWIM-P1-03: `GossipClient::lookup_address_unpinned` TOFU dial after peer restarts with rotated `PeerId`
//! - REM-ASK-P1-07: Fixed-port TCP listeners refuse dual-bind (`EADDRINUSE`) instead of setting `SO_REUSEPORT`
//! - REM-ASK-P1-01: `UP-1` single-reply arbitration when handler mints & drops `AskResponder` before returning `Immediate`
//! - REM-READ-P1-02 (F-05): Late-installed split ask & context-tell handlers work on already-accepted connections

use bytes::Bytes;
use icanact_remote::registry::{ActorAskHandlerSync, ActorTellHandlerSyncContext, AskDisposition};
use icanact_remote::tls::TlsConfig;
use icanact_remote::tls::allowlist::{PeerAllowlist, peer_not_allowed};
use icanact_remote::{
    AlignedBytes, AskContext, BuilderTlsBootstrap, GossipConfig, GossipError, GossipRegistryHandle,
    PeerId, SecretKey, TellContext,
};
use rustls::pki_types::ServerName;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};

fn peer_id(key: &SecretKey) -> PeerId {
    PeerId::from_public_key(&key.public())
}

fn fast_cfg(allow: Option<PeerAllowlist>) -> GossipConfig {
    GossipConfig {
        connection_timeout: Duration::from_secs(2),
        response_timeout: Duration::from_secs(2),
        gossip_interval: Duration::from_millis(150),
        cleanup_interval: Duration::from_millis(250),
        inbound_peer_allowlist: allow,
        ..Default::default()
    }
}

async fn start_node(
    addr: SocketAddr,
    key: SecretKey,
    allow: Option<PeerAllowlist>,
) -> GossipRegistryHandle<BuilderTlsBootstrap> {
    GossipRegistryHandle::new_with_transport_stack(
        addr,
        key,
        Some(fast_cfg(allow)),
        BuilderTlsBootstrap,
    )
    .await
    .expect("node starts")
}

/// REM-TLS-P1-01: Outbound TLS client verifier must enforce `PeerAllowlist`
/// symmetrically on both pinned SNI and placeholder-SNI TOFU dials, and obey
/// runtime `PeerAllowlist::replace` revocation.
#[tokio::test]
async fn outbound_tls_rejects_non_allowlisted_and_revoked_servers() {
    let client_key = SecretKey::generate();
    let allowed_server_key = SecretKey::generate();
    let denied_server_key = SecretKey::generate();
    let allowlist = PeerAllowlist::new([peer_id(&allowed_server_key)]);

    let client_tls =
        TlsConfig::with_options(client_key, false, Some(allowlist.clone())).expect("client tls");
    let allowed_server_tls =
        TlsConfig::with_options(allowed_server_key.clone(), false, None).expect("allowed tls");
    let denied_server_tls =
        TlsConfig::with_options(denied_server_key.clone(), false, None).expect("denied tls");

    async fn dial_once(
        server_tls: &TlsConfig,
        client_tls: &TlsConfig,
        sni: &str,
    ) -> std::io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let acceptor = server_tls.acceptor();
        let server_task = tokio::spawn(async move {
            let (sock, _) = listener.accept().await.unwrap();
            let _ = acceptor.accept(sock).await;
        });

        let sock = TcpStream::connect(addr).await.unwrap();
        let server_name = ServerName::try_from(sni.to_string()).unwrap();
        let res = client_tls
            .connector()
            .connect(server_name, sock)
            .await
            .map(|_| ());
        let _ = server_task.await;
        res
    }

    // Allowed server succeeds on placeholder SNI.
    dial_once(
        &allowed_server_tls,
        &client_tls,
        "peer-7000.icanact.invalid",
    )
    .await
    .expect("allowlisted server must succeed on outbound dial");

    // Non-allowlisted server is rejected with typed PeerNotAllowed on BOTH
    // placeholder SNI and pinned SNI.
    let pinned_denied = icanact_remote::tls::name::encode(&denied_server_key.public());
    for sni in ["peer-7000.icanact.invalid", pinned_denied.as_str()] {
        let err = dial_once(&denied_server_tls, &client_tls, sni)
            .await
            .expect_err("non-allowlisted server must be rejected on outbound dial");
        let typed = peer_not_allowed(&err).expect("rejection must carry typed PeerNotAllowed");
        assert_eq!(typed.peer_id, peer_id(&denied_server_key));
    }

    // Runtime revocation immediately blocks subsequent outbound dials to the
    // previously allowlisted server.
    allowlist.replace([]);
    let err = dial_once(
        &allowed_server_tls,
        &client_tls,
        "peer-7000.icanact.invalid",
    )
    .await
    .expect_err("revoked server must be rejected after allowlist.replace");
    let typed = peer_not_allowed(&err).expect("revocation must carry typed PeerNotAllowed");
    assert_eq!(typed.peer_id, peer_id(&allowed_server_key));
}

/// SWIM-P1-03: After a dynamic peer restarts on the same `SocketAddr` with a
/// fresh ephemeral TLS `PeerId`, `GossipClient::lookup_address_unpinned` skips
/// stale cached `lookup_node_id` re-pinning and connects to the restarted peer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lookup_address_unpinned_reaches_restarted_dynamic_peer_with_rotated_peer_id() {
    let client = start_node("127.0.0.1:0".parse().unwrap(), SecretKey::generate(), None).await;
    let key1 = SecretKey::generate();
    let peer1_id = peer_id(&key1);
    let peer1 = start_node("127.0.0.1:0".parse().unwrap(), key1, None).await;
    let fixed_addr = peer1.registry.bind_addr;

    // Initial dynamic dial populates gossip_state.peers / known_peers with peer1_id.
    let first_ref = client
        .client()
        .lookup_address(fixed_addr)
        .await
        .expect("initial dynamic dial must succeed");
    assert_eq!(first_ref.location.peer_id, peer1_id);
    assert_eq!(
        client.registry.lookup_node_id(&fixed_addr).await,
        Some(peer1_id.to_node_id()),
        "initial session must populate cached lookup_node_id for fixed_addr"
    );

    // Peer shuts down and restarts on the exact same SocketAddr with a rotated PeerId.
    peer1.shutdown_and_wait().await;
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline && client.registry.has_connection_to_peer(&peer1_id).await {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let key2 = SecretKey::generate();
    let peer2_id = peer_id(&key2);
    assert_ne!(peer1_id, peer2_id);
    let peer2 = start_node(fixed_addr, key2, None).await;

    // Cached lookup_node_id still holds the old peer1_id (within dead_peer_timeout).
    assert_eq!(
        client.registry.lookup_node_id(&fixed_addr).await,
        Some(peer1_id.to_node_id()),
        "stale cached node_id should still be present before dead_peer_timeout"
    );

    // `lookup_address_unpinned` skips the stale cache pin (no operator pin exists)
    // and connects via TOFU to peer2_id.
    let restarted_ref = client
        .client()
        .lookup_address_unpinned(fixed_addr)
        .await
        .expect("lookup_address_unpinned must reach restarted peer with rotated PeerId");
    assert_eq!(restarted_ref.location.peer_id, peer2_id);

    peer2.shutdown_and_wait().await;
    client.shutdown_and_wait().await;
}

/// REM-ASK-P1-07: Two live listeners must not dual-bind the same fixed non-zero
/// TCP port (no `SO_REUSEPORT`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn fixed_port_listener_rejects_dual_bind() {
    let first = start_node("127.0.0.1:0".parse().unwrap(), SecretKey::generate(), None).await;
    let fixed_addr = first.registry.bind_addr;
    assert_ne!(fixed_addr.port(), 0);

    let second = GossipRegistryHandle::new_with_transport_stack(
        fixed_addr,
        SecretKey::generate(),
        Some(fast_cfg(None)),
        BuilderTlsBootstrap,
    )
    .await;
    match second {
        Ok(dup) => {
            dup.shutdown_and_wait().await;
            first.shutdown_and_wait().await;
            panic!("second listener must not dual-bind live fixed port {fixed_addr}");
        }
        Err(GossipError::Network(err)) => {
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::AddrInUse,
                "dual bind must fail with AddrInUse, got {err:?}"
            );
        }
        Err(other) => {
            first.shutdown_and_wait().await;
            panic!("expected Network(AddrInUse), got {other:?}");
        }
    }

    first.shutdown_and_wait().await;
}

/// REM-ASK-P1-01 (UP-1): If an `ActorAskHandlerSync` mints and drops an
/// `AskResponder` before returning `AskDisposition::ImmediateBytes`, the
/// immediate reply must disarm `AskReplyGuard` so only the `ImmediateBytes`
/// response reaches the caller (never a racing `AskNack(HandlerError)`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn up1_dropped_responder_before_immediate_return_delivers_single_reply() {
    const ACTOR_ID: u64 = 7701;
    const TYPE_HASH: u32 = 0x55AA_1234;

    struct MintDropThenImmediate;
    impl ActorAskHandlerSync for MintDropThenImmediate {
        fn handle_actor_ask_sync(
            &self,
            _actor_id: u64,
            _type_hash: u32,
            payload: AlignedBytes,
            context: AskContext<'_>,
        ) -> icanact_remote::Result<AskDisposition> {
            // Mint & immediately drop responder before returning ImmediateBytes.
            let responder = context.responder();
            drop(responder);
            let mut reply = b"imm:".to_vec();
            reply.extend_from_slice(payload.as_ref());
            Ok(AskDisposition::ImmediateBytes(Bytes::from(reply)))
        }
    }

    let server = start_node("127.0.0.1:0".parse().unwrap(), SecretKey::generate(), None).await;
    server
        .registry
        .set_actor_ask_handler_sync(Arc::new(MintDropThenImmediate))
        .await;

    let client = start_node("127.0.0.1:0".parse().unwrap(), SecretKey::generate(), None).await;
    let peer = client.add_peer(&server.registry.peer_id).await;
    peer.connect(&server.registry.bind_addr)
        .await
        .expect("connect");

    let conn = client
        .lookup_peer(&server.registry.peer_id)
        .await
        .expect("lookup")
        .connection_ref()
        .expect("conn");

    for i in 0..32u32 {
        let req = format!("req-{i}");
        let reply = conn
            .ask_actor_frame(
                ACTOR_ID,
                TYPE_HASH,
                Bytes::from(req.clone()),
                Duration::from_secs(2),
            )
            .await
            .unwrap_or_else(|e| panic!("UP-1 ask #{i} must return ImmediateBytes, got {e:?}"));
        assert_eq!(reply.as_ref(), format!("imm:{req}").as_bytes());
    }

    client.shutdown_and_wait().await;
    server.shutdown_and_wait().await;
}

/// REM-READ-P1-02 (F-05): Connections established before `RemoteNode` / SWIM
/// installs `actor_ask_handler_sync` and `actor_tell_handler_sync_context`
/// must dispatch deferred asks and context-authenticated tells once the
/// handlers are installed — never blackholing them behind frozen `None`
/// `ReadContext` snapshots.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_installed_ask_and_context_tell_handlers_work_on_existing_connection() {
    const ACTOR_ID: u64 = 7702;
    const TYPE_HASH: u32 = 0xCAFE_BEEF;

    struct LateDeferredAskHandler;
    impl ActorAskHandlerSync for LateDeferredAskHandler {
        fn handle_actor_ask_sync(
            &self,
            _actor_id: u64,
            _type_hash: u32,
            payload: AlignedBytes,
            context: AskContext<'_>,
        ) -> icanact_remote::Result<AskDisposition> {
            let responder = context.responder();
            let body = payload.as_ref().to_vec();
            tokio::spawn(async move {
                let mut reply = b"deferred:".to_vec();
                reply.extend_from_slice(&body);
                let _ = responder.reply(Bytes::from(reply)).await;
            });
            Ok(AskDisposition::Deferred)
        }
    }

    struct LateContextTellHandler {
        received: Arc<AtomicUsize>,
    }
    impl ActorTellHandlerSyncContext for LateContextTellHandler {
        fn handle_actor_tell_sync_context(
            &self,
            _actor_id: u64,
            _type_hash: u32,
            _payload: AlignedBytes,
            context: TellContext<'_>,
        ) -> icanact_remote::Result<()> {
            if context.authenticated_peer_id().is_some() {
                self.received.fetch_add(1, Ordering::Release);
            }
            Ok(())
        }
    }

    // Start server with NO handlers installed yet, and establish the client
    // connection BEFORE installing handlers (simulating RemoteNode startup race).
    let server = start_node("127.0.0.1:0".parse().unwrap(), SecretKey::generate(), None).await;
    let client = start_node("127.0.0.1:0".parse().unwrap(), SecretKey::generate(), None).await;
    let peer = client.add_peer(&server.registry.peer_id).await;
    peer.connect(&server.registry.bind_addr)
        .await
        .expect("early connect before handler installation");

    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline
        && !server
            .registry
            .has_connection_to_peer(&client.registry.peer_id)
            .await
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        server
            .registry
            .has_connection_to_peer(&client.registry.peer_id)
            .await,
        "server must have accepted the connection before handlers were installed"
    );

    // Now install split deferred ask & context-tell handlers AFTER connection setup.
    let tells = Arc::new(AtomicUsize::new(0));
    server
        .registry
        .set_actor_ask_handler_sync(Arc::new(LateDeferredAskHandler))
        .await;
    server
        .registry
        .set_actor_tell_handler_sync_context(Arc::new(LateContextTellHandler {
            received: Arc::clone(&tells),
        }))
        .await;

    let conn = client
        .lookup_peer(&server.registry.peer_id)
        .await
        .expect("lookup")
        .connection_ref()
        .expect("conn");

    let reply = conn
        .ask_actor_frame(
            ACTOR_ID,
            TYPE_HASH,
            Bytes::from_static(b"hello-late"),
            Duration::from_secs(2),
        )
        .await
        .expect("deferred ask on pre-existing connection must succeed, not blackhole");
    assert_eq!(reply.as_ref(), b"deferred:hello-late");

    conn.tell_actor_frame(ACTOR_ID, TYPE_HASH, Bytes::from_static(b"swim-ping"))
        .await
        .expect("tell enqueue");
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline && tells.load(Ordering::Acquire) == 0 {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        tells.load(Ordering::Acquire),
        1,
        "context-authenticated tell must be delivered on pre-existing connection"
    );

    client.shutdown_and_wait().await;
    server.shutdown_and_wait().await;
}
