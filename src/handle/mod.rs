mod gossip_runner;
mod inbound_tls;
mod server;
mod v5_parser;

use std::marker::PhantomData;
use std::sync::atomic::{AtomicBool, Ordering};
use std::{net::SocketAddr, sync::Arc, time::Duration};

use tokio::{net::TcpStream, time::Instant};
use tracing::{debug, error, info, warn};

use crate::{
    GossipConfig, GossipError, RegistrationPriority, RemoteActorLocation, Result,
    registry::{GossipRegistry, RegistryMessage, RegistryStats},
    transport::{RegistryTransportBootstrap, TransportWireKind},
};

use gossip_runner::start_gossip_timer;
use inbound_tls::handle_connection;
pub(crate) use server::bind_with_reuseaddr;
use server::{ServerControl, ServerPhase, start_gossip_server_with_listener};
pub(crate) use v5_parser::{
    MessageReadResult, handle_raw_ask_request, handle_response_message_with_peer,
    handle_response_nack_message_with_peer, parse_message_from_pooled_buffer_with_routes,
    send_inline_response_aligned, send_pooled_response, send_streaming_response,
};
#[cfg(test)]
pub(crate) use v5_parser::{
    handle_raw_ask_no_dispatcher, parse_message_from_pooled_buffer, read_message_from_tls_reader,
};
// Preserved for crate-level `handle::*` re-export parity with the pre-split module.
#[allow(unused_imports)]
pub(crate) use v5_parser::{
    handle_response_message, handle_response_nack_message, send_ask_nack, send_inline_response,
};

#[cfg(test)]
use gossip_runner::{TIMER_TEST_HOOKS, gossip_send_outcome_to_result, request_gossip};
#[cfg(test)]
use inbound_tls::{
    ConnectionCloseOutcome, associate_inbound_capabilities_after_claim,
    handle_incoming_connection_tls, inbound_addr_claim_kind, inbound_tls_sender_is_authenticated,
    resolve_inbound_peer_state_addr,
};
#[cfg(test)]
use server::bind_with_backoff_impl;

const REGISTRY_MESSAGE_ALIGNMENT: usize = {
    let message_align = std::mem::align_of::<rkyv::Archived<RegistryMessage>>();
    let location_align = std::mem::align_of::<rkyv::Archived<RemoteActorLocation>>();
    if message_align > location_align {
        message_align
    } else {
        location_align
    }
};
type RegistryAlignedVec = rkyv::util::AlignedVec<{ REGISTRY_MESSAGE_ALIGNMENT }>;

#[inline]
fn next_gossip_deadline(now: Instant, gossip_interval: Duration, jitter: Duration) -> Instant {
    now + gossip_interval + jitter
}

#[inline]
fn decode_registry_message(
    payload: &[u8],
) -> std::result::Result<RegistryMessage, rkyv::rancor::Error> {
    fn decode_from_aligned_bytes(
        bytes: &[u8],
    ) -> std::result::Result<RegistryMessage, rkyv::rancor::Error> {
        let archived = rkyv::access::<
            <RegistryMessage as rkyv::Archive>::Archived,
            rkyv::rancor::Error,
        >(bytes)?;
        let mut pool = rkyv::de::Pool::new();
        let deserializer = rkyv::rancor::Strategy::wrap(&mut pool);
        rkyv::Deserialize::deserialize(archived, deserializer)
    }

    if is_registry_payload_aligned(payload) {
        decode_from_aligned_bytes(payload)
    } else {
        // Ensure proper alignment for rkyv archived access.
        let mut aligned = RegistryAlignedVec::with_capacity(payload.len());
        aligned.extend_from_slice(payload);
        decode_from_aligned_bytes(aligned.as_ref())
    }
}

#[inline]
fn is_registry_payload_aligned(payload: &[u8]) -> bool {
    let ptr = payload.as_ptr() as usize;
    ptr.is_multiple_of(REGISTRY_MESSAGE_ALIGNMENT)
}

/// Main API for the gossip registry with vector clocks and separated locks
pub struct GossipRegistryHandle<T = crate::BuilderTlsBootstrap> {
    pub registry: Arc<GossipRegistry>,
    inner: GossipRegistryHandleInner,
    _marker: PhantomData<fn() -> T>,
}

/// Cloneable client view for performing peer lookups and sending messages via the underlying
/// registry/connection pool.
///
/// This intentionally does **not** own server/task lifetimes; it is safe to clone and use from
/// service handlers (e.g. feature-gated relay protocols).
#[derive(Clone)]
pub struct GossipClient<T = ()> {
    registry: Arc<GossipRegistry>,
    _marker: PhantomData<fn() -> T>,
}

struct GossipRegistryHandleInner {
    registry: Arc<GossipRegistry>,
    server_handle: Option<tokio::task::JoinHandle<()>>,
    server_control: ServerControl,
    timer_handle: Option<tokio::task::JoinHandle<()>>,
    monitor_handle: Option<tokio::task::JoinHandle<()>>,
}

impl Drop for GossipRegistryHandleInner {
    fn drop(&mut self) {
        // Owner drop must break handler -> client/router/pubsub -> registry cycles
        // even when the caller never awaits `shutdown()`. Aborting the accept/
        // timer/monitor tasks alone leaves those strong refs installed.
        self.registry.begin_drop_retirement();
        // Aborting the accept loop drops the `JoinSet` that owns every accepted
        // connection task, which aborts them. Nothing here blocks; deterministic
        // joining is reserved for `shutdown_and_wait`.
        self.server_control.advance(ServerPhase::Closing);
        if let Some(handle) = self.server_handle.take() {
            handle.abort();
        }
        if let Some(handle) = self.timer_handle.take() {
            handle.abort();
        }
        if let Some(handle) = self.monitor_handle.take() {
            handle.abort();
        }
    }
}

impl<T> GossipRegistryHandle<T> {
    /// Accepted-connection tasks still owned by the accept loop.
    #[cfg(test)]
    fn tracked_setup_tasks(&self) -> usize {
        self.inner
            .server_control
            .tracked_setup_tasks
            .load(Ordering::Relaxed)
    }

    /// Create and start a new gossip registry using a compile-time transport stack.
    pub async fn new_with_transport_stack(
        bind_addr: SocketAddr,
        secret_key: crate::SecretKey,
        config: Option<GossipConfig>,
        transport_stack: T,
    ) -> Result<Self>
    where
        T: RegistryTransportBootstrap,
    {
        Self::start_with_connection_setup(
            bind_addr,
            secret_key,
            config,
            transport_stack,
            handle_connection,
        )
        .await
    }

    /// Shared startup path. `connection_setup` is the per-accepted-connection
    /// task body; production passes [`handle_connection`], tests inject a
    /// parked/instrumented future to observe task ownership.
    async fn start_with_connection_setup<S, Fut>(
        bind_addr: SocketAddr,
        secret_key: crate::SecretKey,
        config: Option<GossipConfig>,
        transport_stack: T,
        connection_setup: S,
    ) -> Result<Self>
    where
        T: RegistryTransportBootstrap,
        S: Fn(TcpStream, SocketAddr, Arc<GossipRegistry>, tokio::sync::OwnedSemaphorePermit) -> Fut
            + Send
            + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let mut config = config.unwrap_or_default();
        if let Some(policy) = transport_stack.connection_recovery_policy() {
            config.connection_recovery = policy;
        }
        transport_stack.prepare_config(&secret_key, &mut config)?;

        // Flips a cancel flag when dropped. Living across the `spawn_blocking`
        // await below, it lets a dropped outer future abort the blocking bind
        // task instead of leaking it (and the bound port).
        struct BindCancelGuard(Arc<AtomicBool>);
        impl Drop for BindCancelGuard {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }

        let (listener, actual_bind_addr) = match transport_stack.wire_kind() {
            TransportWireKind::TcpStream => {
                // Create the TCP listener first to get the actual bound address.
                //
                // We set `SO_REUSEADDR` so tests and local dev can restart a server on the same
                // port without spurious `AddrInUse` (common on macOS due to TIME_WAIT).
                //
                // ACTOR_REM_2 R16j: `bind_with_reuseaddr` does a blocking
                // std::thread::sleep backoff loop under sandbox EPERM (up to
                // ~10 s). Run it on the blocking pool so an EPERM burst at
                // startup cannot stall this async worker (which would freeze the
                // whole executor on a single-thread runtime).
                //
                // If this future is dropped (outer timeout/select) mid-bind, the
                // JoinHandle drops but the blocking task keeps running and could
                // hold the port for the full EPERM window. `BindCancelGuard`
                // flips `bind_cancel` on drop so the task abandons the loop and
                // releases any listener it just bound, freeing the port for a
                // same-addr retry.
                let bind_cancel = Arc::new(AtomicBool::new(false));
                let cancel_guard = BindCancelGuard(bind_cancel.clone());
                let task_cancel = bind_cancel;
                let listener = tokio::task::spawn_blocking(move || {
                    bind_with_reuseaddr(bind_addr, task_cancel)
                })
                .await
                .map_err(|err| {
                    GossipError::Network(std::io::Error::other(format!(
                        "bind task failed to join: {err}"
                    )))
                })??;
                // Bind completed; disarm the guard so the normal path does not
                // flip the (now unobserved) cancel flag.
                drop(cancel_guard);
                let actual_bind_addr = listener.local_addr()?;
                (listener, actual_bind_addr)
            }
        };

        // Create registry and let the selected transport stack configure it.
        let mut registry = GossipRegistry::<()>::try_new(actual_bind_addr, config.clone())?;
        transport_stack.configure_registry(&mut registry, secret_key)?;
        let registry = Arc::new(registry);

        // Set the registry reference in the connection pool
        {
            let pool = &registry.connection_pool;
            pool.set_registry(registry.clone());
        }

        // Start the server with the selected wire transport
        let server_registry = registry.clone();
        let (server_control, accept_control) = ServerControl::new();
        let server_handle = tokio::spawn(async move {
            if let Err(err) = start_gossip_server_with_listener(
                server_registry,
                listener,
                connection_setup,
                accept_control,
            )
            .await
            {
                error!(error = %err, "server error");
            }
        });

        // Start the gossip timer
        let timer_registry = registry.clone();
        let timer_handle = tokio::spawn(async move {
            start_gossip_timer(timer_registry).await;
        });

        // Connection monitoring is now done in the gossip timer
        let monitor_handle = None;

        // Log startup with DNS gossip mode status
        let dns_mode = config.advertise_dns.as_deref().unwrap_or("disabled");
        info!(
            bind_addr = %actual_bind_addr,
            advertise_dns = dns_mode,
            transport = transport_stack.stack_name(),
            "gossip registry started"
        );

        Ok(Self {
            inner: GossipRegistryHandleInner {
                registry: Arc::clone(&registry),
                server_handle: Some(server_handle),
                server_control,
                timer_handle: Some(timer_handle),
                monitor_handle,
            },
            registry,
            _marker: PhantomData,
        })
    }

    /// Register a local actor
    pub async fn register(&self, name: String, address: SocketAddr) -> Result<()> {
        let location = RemoteActorLocation::new_with_peer(address, self.registry.peer_id.clone());
        self.registry.register_actor(name, location).await
    }

    /// Register a local actor with metadata
    pub async fn register_with_metadata(
        &self,
        name: String,
        address: SocketAddr,
        metadata: Vec<u8>,
    ) -> Result<()> {
        let location = RemoteActorLocation::new_with_metadata(
            address,
            self.registry.peer_id.clone(),
            metadata,
        );
        self.registry.register_actor(name, location).await
    }

    /// Register local actor metadata after replacing a learned remote owner.
    ///
    /// Intended for configured singleton services during startup, where the
    /// process already owns the advertised socket and stale gossip may still
    /// contain the previous owner.
    pub async fn register_with_metadata_replacing_known(
        &self,
        name: String,
        address: SocketAddr,
        metadata: Vec<u8>,
    ) -> Result<()> {
        let location = RemoteActorLocation::new_with_metadata(
            address,
            self.registry.peer_id.clone(),
            metadata,
        );
        self.registry
            .register_actor_replacing_known(name, location)
            .await
    }

    /// Register a local actor with high priority (faster propagation)
    pub async fn register_urgent(
        &self,
        name: String,
        address: SocketAddr,
        priority: RegistrationPriority,
    ) -> Result<()> {
        self.register_with_priority(name, address, priority).await
    }

    /// Register a local actor with specified priority
    pub async fn register_with_priority(
        &self,
        name: String,
        address: SocketAddr,
        priority: RegistrationPriority,
    ) -> Result<()> {
        let mut location =
            RemoteActorLocation::new_with_peer(address, self.registry.peer_id.clone());
        location.priority = priority;
        self.registry
            .register_actor_with_priority(name, location, priority)
            .await
    }

    /// Unregister a local actor
    pub async fn unregister(&self, name: &str) -> Result<Option<RemoteActorLocation>> {
        self.registry.unregister_actor(name).await
    }

    /// Lookup an actor and return a RemoteActorRef with cached connection.
    ///
    /// This does ALL the work in one call:
    /// - Finds the actor in the registry
    /// - Gets the connection handle (cached in pool)
    /// - Returns RemoteActorRef for zero-lookup message sending
    ///
    /// # Example
    /// ```no_run
    /// # use bytes::Bytes;
    /// # use icanact_remote::{GossipRegistryHandle, Result};
    /// # async fn send_message(registry: &GossipRegistryHandle) -> Result<()> {
    /// // Step 1: Lookup does ALL the work - finds actor AND caches connection
    /// let Some(remote_actor) = registry.lookup("chat_service").await else {
    ///     return Ok(());
    /// };
    ///
    /// // Step 2: tell/ask use cached connection - ZERO lookups, just pointer deref
    /// remote_actor.tell_actor_frame(42, 7, Bytes::from_static(b"message")).await?;
    /// let _response = remote_actor.ask_actor_frame(42, 7, Bytes::from_static(b"request"), std::time::Duration::from_secs(2)).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn lookup(&self, name: &str) -> Option<crate::RemoteActorRef> {
        // Step 1: Find the actor location
        let location = self.registry.lookup_actor(name).await?;

        // Step 2: Get the connection to the peer hosting this actor
        // Use peer_id to get existing connection, not the actor's address
        let conn = if location.peer_id == self.registry.peer_id {
            // Actor is local - try to get connection to the actor's address
            // If it's not listening yet, return None (connection will be optional)
            let addr: SocketAddr = location.address.parse().ok()?;
            self.registry.get_connection(addr).await.ok()
        } else {
            // Actor is remote - get connection to the peer
            self.get_connection_to_peer(&location.peer_id).await.ok()
        };
        let conn = conn.and_then(|conn| if conn.is_closed() { None } else { Some(conn) });

        // Step 3: Return RemoteActorRef with optional connection AND registry reference (for auto-reconnection)
        if location.peer_id == self.registry.peer_id {
            Some(crate::RemoteActorRef::with_registry(
                location,
                conn,
                self.registry.clone(),
            ))
        } else {
            let peer_live_slot = self
                .registry
                .connection_pool
                .peer_live_connection_slot(&location.peer_id);
            Some(crate::RemoteActorRef::with_peer_slot(
                location,
                peer_live_slot,
                conn,
                self.registry.clone(),
            ))
        }
    }

    /// Snapshot the currently-known actor directory as owned `(name, location)` pairs.
    ///
    /// Semantics (deterministic):
    /// - Includes both local and remote-known actors.
    /// - If the same name exists in both maps, the local entry wins.
    /// - Returned vector is sorted by name for stable debugging/tests.
    ///
    /// This is a control-plane API intended for building higher-level directory views.
    pub fn snapshot_known_actors(&self) -> Vec<(String, RemoteActorLocation)> {
        self.registry.snapshot_known_actors()
    }

    /// Get a cloneable client handle for lookups without taking ownership of server/task lifetimes.
    pub fn client(&self) -> GossipClient<T> {
        GossipClient {
            registry: Arc::clone(&self.registry),
            _marker: PhantomData,
        }
    }

    /// Disconnect the cached transport session for a peer, preserving configured peer address.
    pub fn disconnect_peer_connection(&self, peer_id: &crate::PeerId) -> bool {
        self.registry
            .connection_pool
            .disconnect_connection_by_peer_id(peer_id)
            .is_some()
    }

    pub fn peer_clock_snapshot(
        &self,
        peer_addr: &std::net::SocketAddr,
    ) -> Option<crate::registry::PeerClockSnapshot> {
        self.registry.peer_clock_snapshot(peer_addr)
    }

    pub fn peer_clock_snapshots(&self) -> Vec<crate::registry::PeerClockSnapshot> {
        self.registry.peer_clock_snapshots()
    }

    /// Get registry statistics including vector clock metrics
    pub async fn stats(&self) -> RegistryStats {
        self.registry.get_stats().await
    }

    /// Add a peer to the gossip network
    pub async fn add_peer(&self, peer_id: &crate::PeerId) -> crate::Peer {
        if peer_id == &self.registry.peer_id {
            tracing::warn!(
                peer_id = %peer_id,
                "refusing to configure local registry identity as a remote peer"
            );
            return crate::Peer {
                peer_id: peer_id.clone(),
                registry: self.registry.clone(),
            };
        }

        crate::Peer {
            peer_id: peer_id.clone(),
            registry: self.registry.clone(),
        }
    }

    /// Get a connection handle for direct communication (reuses existing pool connections)
    pub(crate) async fn get_connection(
        &self,
        addr: SocketAddr,
    ) -> Result<crate::connection_pool::ConnectionHandle> {
        self.registry.get_connection(addr).await
    }

    /// Get a connection handle by peer ID (ensures TLS GossipNodeId is known)
    pub(crate) async fn get_connection_to_peer(
        &self,
        peer_id: &crate::PeerId,
    ) -> Result<crate::connection_pool::ConnectionHandle> {
        self.registry
            .connection_pool
            .get_connection_to_peer(peer_id)
            .await
    }

    /// Lookup a peer and return a RemoteActorRef for communicating with it.
    ///
    /// This is the primary entry point for sending messages to remote peers.
    /// It automatically manages connection pooling and reconnects if needed.
    pub async fn lookup_peer(&self, peer_id: &crate::PeerId) -> Result<crate::RemoteActorRef> {
        let conn = self.get_connection_to_peer(peer_id).await?;
        let addr = conn.addr;

        // Create a location for this peer
        let location = crate::RemoteActorLocation::new_with_peer(addr, peer_id.clone());

        // Return a RemoteActorRef linked to this registry and the peer's live slot
        let peer_live_slot = self
            .registry
            .connection_pool
            .peer_live_connection_slot(peer_id);
        Ok(crate::RemoteActorRef::with_peer_slot(
            location,
            peer_live_slot,
            Some(conn),
            self.registry.clone(),
        ))
    }

    /// Lookup a peer by address and return a RemoteActorRef.
    ///
    /// Note: Prefer `lookup_peer` if possible as it ensures TLS identity verification.
    /// This method is primarily useful for testing or when only the address is known.
    pub async fn lookup_address(&self, addr: SocketAddr) -> Result<crate::RemoteActorRef> {
        let conn = self.get_connection(addr).await?;

        // The returned connection is authoritative. Its address route can
        // already have been retired, or the live session can be indexed at
        // a different address than the one requested.
        let peer_id = self
            .registry
            .connection_pool
            .peer_id_for_connected_addr(&addr, conn.addr)
            .ok_or_else(|| {
                crate::GossipError::ActorNotFound(format!("No peer ID found for {}", addr))
            })?;

        let location = crate::RemoteActorLocation::new_with_peer(addr, peer_id);

        Ok(crate::RemoteActorRef::with_registry(
            location,
            Some(conn),
            self.registry.clone(),
        ))
    }

    /// Set the DNS name for a peer. When a peer has a DNS name configured,
    /// the gossip system will re-resolve the DNS to get the current IP address
    /// when attempting to reconnect after a connection failure.
    ///
    /// This is essential for Kubernetes deployments where pods may restart
    /// and get new IP addresses, but the Service DNS name remains stable.
    ///
    /// # Arguments
    /// * `peer_addr` - The current socket address of the peer
    /// * `dns_name` - The DNS name to use for re-resolution (e.g., "data-feeder-icanact:9400")
    ///
    /// # Example
    /// ```no_run
    /// # use icanact_remote::GossipRegistryHandle;
    /// # use std::net::SocketAddr;
    /// # async fn configure_dns(handle: &GossipRegistryHandle, resolved_addr: SocketAddr) {
    /// // After connecting to a peer, set its DNS name for automatic re-resolution
    /// handle.set_peer_dns_name(resolved_addr, "data-feeder-icanact:9400".to_string()).await;
    /// # }
    /// ```
    pub async fn set_peer_dns_name(&self, peer_addr: std::net::SocketAddr, dns_name: String) {
        self.registry.set_peer_dns_name(peer_addr, dns_name).await;
    }

    /// Manually trigger DNS re-resolution for a peer.
    /// Returns the new address if the IP changed, None if unchanged or failed.
    pub async fn refresh_peer_dns(
        &self,
        peer_addr: std::net::SocketAddr,
    ) -> Option<std::net::SocketAddr> {
        self.registry.refresh_peer_dns(peer_addr).await
    }

    /// Bootstrap peer connections non-blocking (Phase 4)
    ///
    /// Dials seed peers asynchronously - doesn't block startup on gossip propagation.
    /// Failed connections are logged but don't prevent the node from starting.
    /// This is the recommended way to bootstrap a node with seed peers.
    pub async fn bootstrap_non_blocking(&self, seeds: Vec<SocketAddr>) {
        let seed_count = seeds.len();
        let registry_weak = Arc::downgrade(&self.registry);

        for seed in seeds {
            let registry_weak = registry_weak.clone();
            tokio::spawn(async move {
                let Some(registry) = registry_weak.upgrade() else {
                    return;
                };
                if registry.shutdown.load(Ordering::Relaxed) {
                    return;
                }

                let connect_timeout = registry.config.connection_timeout;
                match tokio::time::timeout(connect_timeout, registry.get_connection(seed)).await {
                    Ok(Ok(_conn)) => {
                        debug!(seed = %seed, "bootstrap connection established");
                        // Mark peer as connected
                        registry.mark_peer_connected(seed).await;
                    }
                    Ok(Err(e)) => {
                        warn!(seed = %seed, error = %e, "bootstrap peer unavailable");
                        // Note: Don't penalize at startup - peer might be starting up too
                    }
                    Err(_) => {
                        warn!(seed = %seed, "bootstrap peer dial timed out");
                    }
                }
            });
        }

        debug!(
            seed_count = seed_count,
            "initiated non-blocking bootstrap for seed peers"
        );
    }

    /// Shutdown the registry.
    ///
    /// Live TLS sessions are closed with `close_notify` (bounded to about
    /// 1.5s in total, without waiting for peers' replies); sessions that cannot
    /// close in time, or have a frame partially written, are dropped abruptly.
    /// Dropping the handle without calling this always drops them abruptly.
    pub async fn shutdown(&self) {
        // Signal shutdown first, then abort background tasks so we don't get stuck
        // waiting on locks held by long-running timer/server work.
        self.registry
            .shutdown
            .store(true, std::sync::atomic::Ordering::Release);

        // Stop accepting; accepted connections stay owned by the accept loop so
        // the orderly close below can finish them.
        self.inner.server_control.advance(ServerPhase::Draining);

        // Cancel background tasks.
        if let Some(handle) = self.inner.timer_handle.as_ref() {
            handle.abort();
        }
        if let Some(handle) = self.inner.monitor_handle.as_ref() {
            handle.abort();
        }

        // Now do full cleanup (closes connections, clears state).
        self.registry.shutdown().await;

        // Hand the remaining accepted-connection tasks to the accept loop to
        // cancel and join. This does not wait for it (`&self` cannot join the
        // server task); `shutdown_and_wait` is the deterministic form.
        self.inner.server_control.advance(ServerPhase::Closing);
    }

    /// Shutdown and wait for owned task handles to observe cancellation.
    /// Prefer this in binaries that want deterministic single-Ctrl+C termination.
    pub async fn shutdown_and_wait(mut self) {
        // Signal shutdown immediately, then abort background tasks first to reduce lock contention
        // during registry cleanup (and to make Ctrl+C return promptly).
        self.registry.shutdown.store(true, Ordering::Release);

        // Stop accepting. Accepted-connection tasks remain owned by the accept
        // loop so the registry's orderly close below can finish them.
        self.inner.server_control.advance(ServerPhase::Draining);

        // Aborted, then joined to termination: a timeout that dropped the
        // handle would detach a task that has not yet observed cancellation
        // (warned about after 1s, never abandoned).
        if let Some(handle) = self.inner.timer_handle.take() {
            handle.abort();
            crate::registry::join_retired_task(handle).await;
        }
        if let Some(handle) = self.inner.monitor_handle.take() {
            handle.abort();
            crate::registry::join_retired_task(handle).await;
        }

        // Final cleanup after all background tasks are canceled.
        self.registry.shutdown().await;

        // Cancel and join every accepted-connection task still owned by the
        // accept loop. This is awaited without a timeout: an aborted task ends
        // at its next await point, and returning earlier would report success
        // while a setup task (and the stream and handshake permit it owns) is
        // still alive.
        self.inner.server_control.advance(ServerPhase::Closing);
        if let Some(handle) = self.inner.server_handle.take() {
            if let Err(err) = handle.await
                && err.is_panic()
            {
                error!(error = %err, "gossip accept loop panicked");
            }
        }
    }

    /// Drop the bootstrap type parameter marker.
    ///
    /// All `GossipRegistryHandle<T>` instances are functionally identical regardless of `T` —
    /// the type parameter is `PhantomData` only. Use this when you need to store handles
    /// constructed with different bootstrap types in the same field or container.
    pub fn forget_bootstrap(self) -> GossipRegistryHandle {
        GossipRegistryHandle {
            registry: self.registry,
            inner: self.inner,
            _marker: PhantomData,
        }
    }
}

impl<T> GossipClient<T> {
    /// Capture exact certificate-owned stream evidence from a previously
    /// obtained handle. A reindexed/replaced address is a typed miss, never a
    /// successor relookup. The handle's public address hint cannot forge scope.
    pub fn capture_session(
        &self,
        connection: &crate::RemoteConnection,
    ) -> std::result::Result<crate::AuthenticatedSessionReceipt, crate::SessionCaptureError> {
        let target = self
            .registry
            .connection_pool
            .observed_handle_connection(connection.control_session_handle())
            .ok_or(crate::SessionCaptureError::Stale)?;
        crate::AuthenticatedSessionReceipt::capture(&self.registry.connection_pool, &target)
    }

    /// Recover only an actual indexed, certificate-authenticated session;
    /// never infer identity from an address-to-peer cache.
    pub fn capture_session_at_address(
        &self,
        address: std::net::SocketAddr,
    ) -> std::result::Result<crate::AuthenticatedSessionReceipt, crate::SessionCaptureError> {
        let target = self
            .registry
            .connection_pool
            .connections_by_addr
            .read_sync(&address, |_, target| std::sync::Arc::clone(target))
            .ok_or(crate::SessionCaptureError::Unavailable)?;
        crate::AuthenticatedSessionReceipt::capture(&self.registry.connection_pool, &target)
    }

    /// Compare-and-disconnect the exact observed physical instance through
    /// transport's native CAS. Stale/foreign evidence cannot remove a successor.
    /// Applied requests retirement; it does not prove physical IO completion.
    pub fn disconnect_session(
        &self,
        receipt: &crate::AuthenticatedSessionReceipt,
    ) -> crate::SessionMutationOutcome {
        use crate::SessionMutationOutcome::*;
        if !receipt.belongs_to(&self.registry.connection_pool) {
            return ForeignOwner;
        }
        let Some(target) = receipt.connection.upgrade() else {
            return Stale;
        };
        if self
            .registry
            .connection_pool
            .disconnect_connection_instance(receipt.peer_id(), &target)
        {
            Applied
        } else {
            Stale
        }
    }

    /// Commit DNS metadata only while the exact observed session still owns
    /// both the requested address index and the peer's current slot. The async
    /// gossip lock precedes synchronous control guards; none spans an await.
    /// Missing/reassigned addresses or peers are stale, never identity guesses.
    pub async fn set_peer_dns_for_session(
        &self,
        receipt: &crate::AuthenticatedSessionReceipt,
        address: std::net::SocketAddr,
        dns_name: String,
    ) -> crate::SessionMutationOutcome {
        use crate::SessionMutationOutcome::*;
        if !receipt.belongs_to(&self.registry.connection_pool) {
            return ForeignOwner;
        }
        let Some(target) = receipt.connection.upgrade() else {
            return Stale;
        };
        let mut state = self.registry.gossip_state.lock().await;
        let Some(row) = state.peers.get_mut(&address) else {
            return Stale;
        };
        if row.node_id != Some(receipt.peer_id().to_node_id()) {
            return Stale;
        }
        // The address read guard prevents reindexing this alias across the
        // check/apply boundary. The peer control guard simultaneously prevents
        // current-slot replacement. Both are control-plane-only, with no user
        // callbacks or await while held; publication releases its peer guard
        // before acquiring address-index writers, preserving lock order.
        if self
            .registry
            .connection_pool
            .connections_by_addr
            .read_sync(&address, |_, indexed| {
                std::sync::Arc::ptr_eq(indexed, &target)
                    && self.registry.connection_pool.with_current_session_control(
                        receipt.peer_id(),
                        &target,
                        || row.dns_name = Some(dns_name),
                    )
            })
            .unwrap_or(false)
        {
            Applied
        } else {
            Stale
        }
    }

    pub fn lookup_connected_connection(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<crate::RemoteConnection> {
        let conn = self
            .registry
            .connection_pool
            .get_connected_connection_to_peer(peer_id)?;
        Some(crate::RemoteConnection::from_handle(conn))
    }

    /// Return a connected handle and the instance of that very stream, from
    /// one pool lookup. Use the id to scope cached capabilities, not for
    /// lifecycle mutations (which require an authenticated session receipt).
    pub fn lookup_connected_connection_with_instance(
        &self,
        peer_id: &crate::PeerId,
    ) -> Option<(crate::RemoteConnection, u64)> {
        let conn = self.lookup_connected_connection(peer_id)?;
        let instance = conn.instance_id()?;
        (!conn.is_closed()).then_some((conn, instance))
    }

    pub fn lookup_connected_peer(&self, peer_id: &crate::PeerId) -> Option<crate::RemoteActorRef> {
        let conn = self
            .registry
            .connection_pool
            .get_connected_connection_to_peer(peer_id)?;
        let addr = conn.addr;
        let location = crate::RemoteActorLocation::new_with_peer(addr, peer_id.clone());
        let peer_live_slot = self
            .registry
            .connection_pool
            .peer_live_connection_slot(peer_id);
        Some(crate::RemoteActorRef::with_peer_slot(
            location,
            peer_live_slot,
            Some(conn),
            Arc::clone(&self.registry),
        ))
    }

    /// Disconnect the cached transport session for a peer, preserving configured peer address.
    pub fn disconnect_peer_connection(&self, peer_id: &crate::PeerId) -> bool {
        self.registry
            .connection_pool
            .disconnect_connection_by_peer_id(peer_id)
            .is_some()
    }

    pub fn peer_clock_snapshot(
        &self,
        peer_addr: &std::net::SocketAddr,
    ) -> Option<crate::registry::PeerClockSnapshot> {
        self.registry.peer_clock_snapshot(peer_addr)
    }

    pub fn peer_clock_snapshots(&self) -> Vec<crate::registry::PeerClockSnapshot> {
        self.registry.peer_clock_snapshots()
    }

    /// Lookup a peer and return a RemoteActorRef for communicating with it.
    ///
    /// This mirrors `GossipRegistryHandle::lookup_peer` but is available on a cloneable handle.
    pub async fn lookup_peer(&self, peer_id: &crate::PeerId) -> Result<crate::RemoteActorRef> {
        let conn = self
            .registry
            .connection_pool
            .get_connection_to_peer(peer_id)
            .await?;
        let addr = conn.addr;

        let location = crate::RemoteActorLocation::new_with_peer(addr, peer_id.clone());
        let peer_live_slot = self
            .registry
            .connection_pool
            .peer_live_connection_slot(peer_id);
        Ok(crate::RemoteActorRef::with_peer_slot(
            location,
            peer_live_slot,
            Some(conn),
            Arc::clone(&self.registry),
        ))
    }

    /// Lookup peer by address and return a RemoteActorRef.
    ///
    /// This mirrors `GossipRegistryHandle::lookup_address` but is available on
    /// the cloneable client handle used by service tasks. Prefer
    /// [`Self::lookup_peer`] when the peer id is already connected; use this
    /// when a static peer address is the reconnect source of truth.
    pub async fn lookup_address(&self, addr: SocketAddr) -> Result<crate::RemoteActorRef> {
        let conn = self.registry.connection_pool.get_connection(addr).await?;
        let peer_id = self
            .registry
            .connection_pool
            .peer_id_for_connected_addr(&addr, conn.addr)
            .ok_or_else(|| {
                crate::GossipError::ActorNotFound(format!("No peer ID found for {}", addr))
            })?;
        let location = crate::RemoteActorLocation::new_with_peer(addr, peer_id);
        Ok(crate::RemoteActorRef::with_registry(
            location,
            Some(conn),
            Arc::clone(&self.registry),
        ))
    }

    /// Lookup a peer by address without re-pinning TLS SNI to a stale cached
    /// peer identity when no operator-configured address pin exists.
    ///
    /// Intended for SWIM `connect_address` TOFU fallbacks when a dynamic peer
    /// restarts on the same `SocketAddr` with a rotated ephemeral TLS `PeerId`.
    /// Any configured `PeerAllowlist` and operator `configured_peer_id_for_addr`
    /// pin remain enforced.
    pub async fn lookup_address_unpinned(&self, addr: SocketAddr) -> Result<crate::RemoteActorRef> {
        let conn = self
            .registry
            .connection_pool
            .get_connection_unpinned_address(addr)
            .await?;
        let peer_id = self
            .registry
            .connection_pool
            .peer_id_for_connected_addr(&addr, conn.addr)
            .ok_or_else(|| {
                crate::GossipError::ActorNotFound(format!("No peer ID found for {}", addr))
            })?;
        let location = crate::RemoteActorLocation::new_with_peer(addr, peer_id);
        Ok(crate::RemoteActorRef::with_registry(
            location,
            Some(conn),
            Arc::clone(&self.registry),
        ))
    }

    /// Instance id of the peer's live transport session. Capture this *before*
    /// an ask and pass it back to [`Self::note_peer_ask_streak_timeout`] /
    /// [`Self::note_peer_ask_hard_fault`] so eviction is guarded against
    /// tearing down a session reconnected while the ask was in flight.
    pub fn current_peer_connection_instance(&self, peer_id: &crate::PeerId) -> Option<u64> {
        self.registry
            .connection_pool
            .current_peer_connection_instance(peer_id)
    }

    /// Report a healthy ask outcome: resets the peer's consecutive-timeout streak.
    ///
    /// Consumer side of the single eviction mechanism: the consumer classifies
    /// the outcome (domain-specific) and icanact-remote owns the streak
    /// counter, threshold, and instance-guarded teardown.
    pub fn note_peer_ask_success(&self, peer_id: &crate::PeerId) {
        self.registry.connection_pool.note_peer_ask_success(peer_id);
    }

    /// Report a streak-timeout. Evicts (instance-guarded) once the configured
    /// `consecutive_timeout_threshold` is reached. Returns whether evicted.
    pub fn note_peer_ask_streak_timeout(
        &self,
        peer_id: &crate::PeerId,
        expected_instance: Option<u64>,
    ) -> bool {
        let threshold = self
            .registry
            .config
            .connection_recovery
            .consecutive_timeout_threshold;
        self.registry.connection_pool.note_peer_ask_streak_timeout(
            peer_id,
            threshold,
            expected_instance,
        )
    }

    /// Report a hard transport fault: evicts immediately (instance-guarded),
    /// bypassing the streak. Returns whether evicted.
    pub fn note_peer_ask_hard_fault(
        &self,
        peer_id: &crate::PeerId,
        expected_instance: Option<u64>,
    ) -> bool {
        self.registry
            .connection_pool
            .note_peer_ask_hard_fault(peer_id, expected_instance)
    }
}

#[cfg(test)]
mod tests;
