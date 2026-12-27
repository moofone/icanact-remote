//! When two nodes dial each other at once, retiring the losing socket erases
//! the route of the peer's listening address. The peer's next FullSync claims
//! that address again and must put the surviving session back under it:
//! bootstrap, DNS metadata and address lookups all depend on that entry.

use super::*;

struct Node {
    registry: Arc<crate::registry::GossipRegistry<()>>,
    peer: crate::PeerId,
    listen: SocketAddr,
    inbound: Arc<LockFreeConnection>,
    _inbound_io: tokio::io::DuplexStream,
}

impl Node {
    /// The higher node id, which keeps its inbound over its own outbound. The
    /// inbound is not published yet.
    async fn new(seed: &str, listen: &str, ephemeral: &str) -> Self {
        let (local, remote) = hi_lo_keypairs(&format!("{seed}-a"), &format!("{seed}-b"));
        let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
            "127.0.0.1:0".parse().unwrap(),
            crate::GossipConfig {
                key_pair: Some(local),
                ..Default::default()
            },
        ));
        registry.connection_pool.set_registry(registry.clone());

        let ephemeral: SocketAddr = ephemeral.parse().unwrap();
        let (io, inbound_io) = tokio::io::duplex(4096);
        let (stream, _writer, _reader) = LockFreeStreamHandle::new(
            io,
            ephemeral,
            ChannelId::Global,
            BufferConfig::default(),
            None,
            None,
        );
        let mut inbound = LockFreeConnection::new(ephemeral, ConnectionDirection::Inbound);
        inbound.stream_handle = Some(Arc::new(stream));
        inbound.embedded_peer_id = Some(remote.peer_id());
        inbound.set_state(ConnectionState::Connected);

        let node = Self {
            registry,
            peer: remote.peer_id(),
            listen: listen.parse().unwrap(),
            inbound: Arc::new(inbound),
            _inbound_io: inbound_io,
        };
        node.claim_listen_address().await;
        node
    }

    /// What every FullSync does with the sender's advertised address.
    async fn claim_listen_address(&self) {
        let outcome = self
            .registry
            .add_peer_with_node_id(
                self.listen,
                Some(self.peer.to_node_id()),
                crate::addr_ownership::ClaimKind::Verified,
            )
            .await;
        assert_eq!(outcome, crate::addr_ownership::AddrClaimOutcome::Accepted);
    }

    fn publish_inbound(&self) {
        assert!(self.registry.connection_pool.add_connection_by_peer_id(
            self.peer.clone(),
            self.inbound.addr,
            self.inbound.clone()
        ));
    }

    async fn dial(&self, io: tokio::io::DuplexStream) -> crate::Result<ConnectionHandle<()>> {
        self.registry
            .connection_pool
            .finalize_new_outbound_connection(
                self.listen,
                io,
                Arc::downgrade(&self.registry),
                None,
                self.listen,
                None,
            )
            .await
    }

    async fn assert_next_full_sync_restores_the_address(&self) {
        let pool = &self.registry.connection_pool;
        assert_eq!(
            pool.get_peer_id_by_addr(&self.listen),
            None,
            "precondition: retiring the outbound erased the route"
        );
        self.claim_listen_address().await;
        assert_eq!(
            pool.get_peer_id_by_addr(&self.listen).as_ref(),
            Some(&self.peer)
        );
        let indexed = pool.get_lock_free_connection(self.listen);
        assert!(
            indexed
                .as_ref()
                .is_some_and(|connection| Arc::ptr_eq(connection, &self.inbound)),
            "the listening address must resolve to the surviving inbound, got {indexed:?}"
        );
    }
}

#[tokio::test]
async fn full_sync_restores_the_address_after_a_rejected_outbound() {
    let node = Node::new("dial-address-reject", "127.0.0.1:41811", "127.0.0.1:41812").await;
    node.publish_inbound();
    let (io, _keep) = tokio::io::duplex(4096);
    let result = node.dial(io).await;
    assert!(
        matches!(result, Err(crate::GossipError::ConnectionExists)),
        "got {result:?}"
    );
    node.assert_next_full_sync_restores_the_address().await;
}

#[tokio::test]
async fn full_sync_restores_the_address_after_an_outbound_is_replaced() {
    let node = Node::new("dial-address-replace", "127.0.0.1:41821", "127.0.0.1:41822").await;
    let (io, _keep) = tokio::io::duplex(4096);
    node.dial(io).await.expect("the only session must finalize");
    let pool = &node.registry.connection_pool;
    let outbound = pool
        .peer_current_connection_snapshot(&node.peer)
        .expect("outbound is current");
    assert!(pool.disconnect_connection_instance(&node.peer, &outbound));
    node.publish_inbound();
    node.assert_next_full_sync_restores_the_address().await;
}
