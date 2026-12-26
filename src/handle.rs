use std::marker::PhantomData;
use std::{net::SocketAddr, sync::Arc, time::Duration};

use crate::aligned::AlignedBytes;
use bytes::Bytes;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::{
    io::AsyncReadExt,
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
    time::{Instant, interval},
};
use tracing::{debug, error, info, instrument, warn};

use crate::{
    GossipConfig, GossipError, GossipNodeId, RegistrationPriority, RemoteActorLocation, Result,
    registry::{GossipRegistry, GossipResult, GossipTask, RegistryMessage, RegistryStats},
    transport::{RegistryTransportBootstrap, TransportWireKind},
};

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

fn resolve_inbound_peer_state_addr(
    sender_bind_addr: Option<&str>,
    peer_addr: SocketAddr,
    configured_addr: Option<SocketAddr>,
) -> SocketAddr {
    let Some(sender_bind_addr) = sender_bind_addr else {
        return configured_addr.unwrap_or(peer_addr);
    };

    let resolved_sender_addr = sender_bind_addr.parse::<SocketAddr>().ok().and_then(|_| {
        crate::registry::resolve_peer_addr_checked(Some(sender_bind_addr), peer_addr)
    });

    if let Some(resolved_sender_addr) = resolved_sender_addr {
        return resolved_sender_addr;
    }

    if let Some(configured_addr) = configured_addr {
        warn!(
            sender_bind_addr,
            peer_addr = %peer_addr,
            configured_addr = %configured_addr,
            "ignoring non-dialable inbound advertised bind; using configured peer address"
        );
        return configured_addr;
    }

    warn!(
        sender_bind_addr,
        peer_addr = %peer_addr,
        "ignoring non-dialable inbound advertised bind; using observed source address"
    );
    peer_addr
}

fn inbound_addr_claim_kind(
    peer_state_addr: SocketAddr,
    observed_addr: SocketAddr,
    required_addr: Option<SocketAddr>,
) -> crate::addr_ownership::ClaimKind {
    if peer_state_addr == observed_addr || required_addr == Some(peer_state_addr) {
        crate::addr_ownership::ClaimKind::Verified
    } else {
        crate::addr_ownership::ClaimKind::Provisional
    }
}

/// Attach Hello capabilities only after address arbitration accepted an
/// attribution for this authenticated connection. The observed-source entry
/// is safe to associate when any claim succeeds, but a fully rejected
/// handshake must not mutate the capability projections of an existing owner.
async fn associate_inbound_capabilities_after_claim(
    registry: &GossipRegistry,
    observed_addr: SocketAddr,
    node_id: GossipNodeId,
    effective_addr: Option<SocketAddr>,
) {
    let Some(effective_addr) = effective_addr else {
        return;
    };
    registry
        .associate_peer_capabilities_with_node(observed_addr, node_id)
        .await;
    if effective_addr != observed_addr {
        registry
            .associate_peer_capabilities_with_node(effective_addr, node_id)
            .await;
    }
}

/// Undo ownership created solely for an inbound candidate that subsequently
/// loses the connection tie-break. The owner actor's claim receipt proves
/// that this exact command created ownership from an unowned address; the
/// generation-pinned release cannot withdraw an incumbent or a later refresh.
async fn rollback_rejected_inbound_claim(
    registry: &GossipRegistry,
    addr: SocketAddr,
    peer_id: &crate::PeerId,
    claim_generation: crate::registry_owner::CommitSeq,
    prior_projection: crate::registry::InboundClaimProjectionSnapshot,
    rejected_instance_id: u64,
) {
    let Some(release_seq) = registry
        .registry_owner
        .release(addr, peer_id.clone(), claim_generation)
        .await
    else {
        return;
    };

    {
        let mut state = registry.gossip_state.lock().await;
        state.tombstone_ownership_projection(addr, release_seq);
    }

    let _ = registry
        .restore_inbound_claim_projection_for_instance(
            addr,
            peer_id,
            &prior_projection,
            Some(rejected_instance_id),
        )
        .await;
}

/// RAII reservation for an unallowlisted inbound connection slot so concurrent
/// bursts cannot bypass `max_pooled_connections` across `.await` points.
struct UnallowlistedInboundReservation {
    counter: Arc<std::sync::atomic::AtomicUsize>,
}

impl UnallowlistedInboundReservation {
    fn try_acquire(registry: &GossipRegistry, active_cap: usize) -> Option<Self> {
        let counter = registry.reserved_unallowlisted_inbound.clone();
        loop {
            let reserved = counter.load(std::sync::atomic::Ordering::Acquire);
            let current = registry.connection_pool.connection_count();
            if current.saturating_add(reserved) >= active_cap {
                return None;
            }
            if counter
                .compare_exchange_weak(
                    reserved,
                    reserved.saturating_add(1),
                    std::sync::atomic::Ordering::AcqRel,
                    std::sync::atomic::Ordering::Acquire,
                )
                .is_ok()
            {
                return Some(Self { counter });
            }
        }
    }
}

impl Drop for UnallowlistedInboundReservation {
    fn drop(&mut self) {
        self.counter
            .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// Clear address-keyed peer capabilities ONLY when `addr` does not currently
/// hold a different live connection instance (e.g. a concurrent winning
/// outbound session).
fn clear_peer_capabilities_if_not_other_live(
    registry: &GossipRegistry,
    addr: &SocketAddr,
    rejected_instance_id: u64,
) {
    let other_live = registry
        .connection_pool
        .connections_by_addr
        .read_sync(addr, |_, conn| {
            conn.stream_handle
                .as_ref()
                .is_some_and(|handle| handle.instance_id() != rejected_instance_id)
        })
        .unwrap_or(false);
    if !other_live {
        registry.clear_peer_capabilities(addr);
    }
}

/// Lifecycle of the inbound accept loop and the setup tasks it owns.
///
/// Phases only advance. `Draining` stops accepting but leaves accepted
/// connections running so the registry's orderly close can finish them;
/// `Closing` cancels and joins whatever is still owned.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum ServerPhase {
    Accepting,
    Draining,
    Closing,
}

/// Owner side of the accept-loop lifecycle, held only by `GossipRegistryHandle`.
///
/// The handle is the sole owner of the phase sender: the accept loop gets only
/// the receiver and the task gauge, so if the handle is gone the loop observes
/// the closed channel and treats it as `Closing`.
struct ServerControl {
    phase: watch::Sender<ServerPhase>,
    /// Accepted-connection tasks currently owned by the accept loop
    /// (running or finished-but-unreaped). Written by the loop, read by tests.
    #[cfg_attr(not(test), allow(dead_code))]
    tracked_setup_tasks: Arc<std::sync::atomic::AtomicUsize>,
}

/// Accept-loop side of [`ServerControl`].
struct AcceptLoopControl {
    phase: watch::Receiver<ServerPhase>,
    tracked_setup_tasks: Arc<std::sync::atomic::AtomicUsize>,
}

impl ServerControl {
    fn new() -> (Self, AcceptLoopControl) {
        let (phase, rx) = watch::channel(ServerPhase::Accepting);
        let tracked_setup_tasks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        (
            Self {
                phase,
                tracked_setup_tasks: Arc::clone(&tracked_setup_tasks),
            },
            AcceptLoopControl {
                phase: rx,
                tracked_setup_tasks,
            },
        )
    }

    /// Advance (never rewind) the phase. Nonblocking; safe from `Drop`-adjacent
    /// and synchronous contexts, and valid even if the accept loop has exited.
    fn advance(&self, to: ServerPhase) {
        self.phase.send_if_modified(|phase| {
            if *phase < to {
                *phase = to;
                true
            } else {
                false
            }
        });
    }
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
mod tests {
    use super::*;
    use crate::KeyPair;
    use crate::transport::RegistryTransportBootstrap;
    use std::net::SocketAddr;
    use std::time::Duration;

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
        async fn early_error_setup_tasks_are_reaped_and_server_keeps_accepting() -> crate::Result<()>
        {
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

        let resolved = resolve_inbound_peer_state_addr(
            Some("127.0.0.1:9301"),
            peer_addr,
            Some(configured_addr),
        );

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
        let header =
            crate::framing::try_write_gossip_frame_prefix(data.len()).expect("gossip header");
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
    async fn rejected_same_identity_refresh_does_not_rollback_concurrent_creator()
    -> crate::Result<()> {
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
    async fn inbound_duplicate_reject_does_not_strand_the_sequence_reset_exemption()
    -> crate::Result<()> {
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
                    assert!(pool.add_connection_by_peer_id(
                        peer_id.clone(),
                        fresh_addr,
                        fresh.clone()
                    ));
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

        async fn start_with(
            seed: &str,
            cfg: GossipConfig,
        ) -> GossipRegistryHandle<TestTlsBootstrap> {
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
}

fn is_sandbox_eperm(err: &std::io::Error) -> bool {
    // In some sandbox profiles on macOS, networking syscalls can fail with EPERM but
    // the `ErrorKind` is not consistently `PermissionDenied`. Treat raw OS EPERM as
    // a soft failure and fall back to std's listener.
    err.kind() == std::io::ErrorKind::PermissionDenied || err.raw_os_error() == Some(1)
}

/// Sleep in small blocking slices so a dropped startup future does not wait
/// for a full exponential-backoff interval before its bind task exits.
fn sleep_backoff_or_cancel(cancel: &AtomicBool, delay: Duration) -> bool {
    let deadline = std::time::Instant::now() + delay;
    loop {
        if cancel.load(Ordering::Relaxed) {
            return true;
        }
        let remaining = deadline.saturating_duration_since(std::time::Instant::now());
        if remaining.is_zero() {
            return false;
        }
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    }
}

/// Retry a blocking bind with exponential backoff until it succeeds, hits a
/// non-EPERM error, or the retry deadline elapses.
///
/// macOS sandboxed runs can return transient EPERM for otherwise-valid `bind()`
/// calls; retrying here is cheap (only on startup) and makes socket-heavy
/// integration tests deterministic. Some sandbox profiles exhibit long EPERM
/// bursts under load, so the window is generous. Backoff (not a tight loop) is
/// important: hammering bind() every ~10ms can prolong the sandbox burst.
///
/// Extracted as a seam so cancellation can be injected: `cancel` lets a caller
/// whose future was dropped abort this otherwise multi-second blocking loop
/// (honored by the T5 cancellation fix).
fn bind_with_backoff_impl(
    cancel: &Arc<AtomicBool>,
    mut bind_fn: impl FnMut() -> std::io::Result<TcpListener>,
) -> Result<TcpListener> {
    let max_wait_ms: u64 = std::env::var("ICANACT_EPERM_BIND_MAX_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10_000);
    let backoff_start_ms: u64 = std::env::var("ICANACT_EPERM_BIND_BACKOFF_START_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(10);
    let backoff_max_ms: u64 = std::env::var("ICANACT_EPERM_BIND_BACKOFF_MAX_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_000);

    let deadline = std::time::Instant::now() + Duration::from_millis(max_wait_ms);
    let mut backoff = Duration::from_millis(backoff_start_ms);

    loop {
        // A caller whose future was dropped flips `cancel`; abandon the backoff
        // loop rather than block for the multi-second EPERM window.
        if cancel.load(Ordering::Relaxed) {
            return Err(GossipError::Shutdown);
        }
        match bind_fn() {
            Ok(listener) => {
                // If cancellation raced a successful bind, drop the listener so
                // the port is released immediately for a same-addr retry.
                if cancel.load(Ordering::Relaxed) {
                    drop(listener);
                    return Err(GossipError::Shutdown);
                }
                return Ok(listener);
            }
            Err(e) => {
                if is_sandbox_eperm(&e) && std::time::Instant::now() < deadline {
                    if sleep_backoff_or_cancel(cancel, backoff) {
                        return Err(GossipError::Shutdown);
                    }
                    backoff = std::cmp::min(
                        backoff.saturating_mul(2),
                        Duration::from_millis(backoff_max_ms),
                    );
                    continue;
                }
                return Err(GossipError::Network(e));
            }
        }
    }
}

pub(crate) fn bind_with_reuseaddr(
    bind_addr: SocketAddr,
    cancel: Arc<AtomicBool>,
) -> Result<TcpListener> {
    use socket2::{Domain, Socket, Type};

    fn bind_fallback_std(bind_addr: SocketAddr, cancel: &Arc<AtomicBool>) -> Result<TcpListener> {
        // One bind attempt (bind + set_nonblocking + tokio conversion); the
        // backoff/retry loop lives in `bind_with_backoff_impl`.
        bind_with_backoff_impl(cancel, move || {
            let std_listener = std::net::TcpListener::bind(bind_addr)?;
            std_listener.set_nonblocking(true)?;
            TcpListener::from_std(std_listener)
        })
    }

    // For ephemeral ports, std's bind path is already fast and reliable, and avoids
    // sandbox-sensitive socket option syscalls (EPERM flakiness in some environments).
    if bind_addr.port() == 0 {
        return bind_fallback_std(bind_addr, &cancel);
    }

    let domain = match bind_addr {
        SocketAddr::V4(_) => Domain::IPV4,
        SocketAddr::V6(_) => Domain::IPV6,
    };

    let socket = match Socket::new(domain, Type::STREAM, None) {
        Ok(s) => s,
        Err(e) if is_sandbox_eperm(&e) => {
            // Some sandbox profiles disallow raw socket creation/config; fall back.
            return bind_fallback_std(bind_addr, &cancel);
        }
        Err(e) => return Err(GossipError::Network(e)),
    };
    // Best-effort: some sandboxed environments return EPERM for this sockopt.
    // SO_REUSEADDR handles TIME_WAIT rebinding on restart while preserving
    // EADDRINUSE against two live listeners binding the same fixed TCP port
    // (never set SO_REUSEPORT on TCP listeners, which would allow split-brain
    // dual-binding under the same UID).
    let _ = socket.set_reuse_address(true);

    if let Err(e) = socket.bind(&bind_addr.into()) {
        if is_sandbox_eperm(&e) {
            return bind_fallback_std(bind_addr, &cancel);
        }
        return Err(GossipError::Network(e));
    }
    if let Err(e) = socket.listen(1024) {
        if is_sandbox_eperm(&e) {
            return bind_fallback_std(bind_addr, &cancel);
        }
        return Err(GossipError::Network(e));
    }

    if let Err(e) = socket.set_nonblocking(true) {
        if is_sandbox_eperm(&e) {
            return bind_fallback_std(bind_addr, &cancel);
        }
        return Err(GossipError::Network(e));
    }
    let std_listener: std::net::TcpListener = socket.into();
    TcpListener::from_std(std_listener).map_err(GossipError::Network)
}

/// Start the gossip registry server with an existing listener
#[instrument(skip(registry, listener, connection_setup, control))]
async fn start_gossip_server_with_listener<S, Fut>(
    registry: Arc<GossipRegistry>,
    listener: TcpListener,
    connection_setup: S,
    control: AcceptLoopControl,
) -> Result<()>
where
    S: Fn(TcpStream, SocketAddr, Arc<GossipRegistry>, tokio::sync::OwnedSemaphorePermit) -> Fut
        + Send
        + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    let bind_addr = registry.bind_addr;
    info!(bind_addr = %bind_addr, "gossip server started");

    // R6: bound the number of simultaneous in-flight (post-accept,
    // pre-identified) inbound handshakes. A permit is acquired at accept and
    // released when the handshake task finishes (via the owned permit moving
    // into the task). This caps half-open inbound tasks under a connect flood
    // without taxing the steady-state per-message read loop.
    let inbound_handshake_limit = registry.config.max_inflight_inbound_handshakes.max(1);
    let inbound_handshake_gate = Arc::new(tokio::sync::Semaphore::new(inbound_handshake_limit));

    // B2b: this loop is the single owner of every accepted-connection task.
    // Finished tasks are reaped while the loop runs, so completed handles never
    // accumulate; the rest are cancelled and joined on `Closing`. Dropping the
    // loop (owner `Drop` aborts it) drops the set, which aborts the children
    // without blocking.
    let AcceptLoopControl {
        phase: mut phase_rx,
        tracked_setup_tasks,
    } = control;
    let set_tracked = |tasks: usize| tracked_setup_tasks.store(tasks, Ordering::Relaxed);
    let mut children: JoinSet<()> = JoinSet::new();
    let mut phase = *phase_rx.borrow_and_update();

    while phase == ServerPhase::Accepting {
        tokio::select! {
            biased;
            changed = phase_rx.changed() => {
                phase = match changed {
                    Ok(()) => *phase_rx.borrow_and_update(),
                    // The owner is gone: nothing can request a graceful close.
                    Err(_) => ServerPhase::Closing,
                };
            }
            Some(finished) = children.join_next(), if !children.is_empty() => {
                note_setup_task_finished(finished);
                set_tracked(children.len());
            }
            accepted = listener.accept() => match accepted {
                Ok((stream, peer_addr)) => {
                    // Admission control: reject (drop) the connection when the
                    // half-open handshake budget is exhausted rather than
                    // spawning an unbounded number of handshake tasks.
                    let permit = match inbound_handshake_gate.clone().try_acquire_owned() {
                        Ok(permit) => permit,
                        Err(_) => {
                            warn!(
                                peer_addr = %peer_addr,
                                limit = inbound_handshake_limit,
                                "inbound handshake admission limit reached - dropping connection"
                            );
                            drop(stream);
                            continue;
                        }
                    };

                    info!(peer_addr = %peer_addr, "📥 ACCEPTED incoming connection");
                    // Set TCP_NODELAY for low-latency communication
                    let _ = stream.set_nodelay(true);
                    crate::net::apply_tcp_keepalive(&stream, &registry.config);

                    // The permit is released inside the connection handler once
                    // the inbound peer is identified (after TLS accept, hello,
                    // and the first frame) — see R6 below — so an established,
                    // long-lived connection does not keep occupying a half-open
                    // handshake slot. Failed handshakes drop it on early return.
                    children.spawn(connection_setup(
                        stream,
                        peer_addr,
                        registry.clone(),
                        permit,
                    ));
                    set_tracked(children.len());
                }
                Err(err)
                    if err.kind() == std::io::ErrorKind::OutOfMemory
                        || matches!(
                            err.raw_os_error(),
                            Some(libc::EMFILE | libc::ENFILE | libc::ENOBUFS | libc::ENOMEM)
                        ) =>
                {
                    warn!(error = %err, "resource exhaustion accepting connection; backing off");
                    tokio::select! {
                        biased;
                        changed = phase_rx.changed() => {
                            phase = match changed {
                                Ok(()) => *phase_rx.borrow_and_update(),
                                Err(_) => ServerPhase::Closing,
                            };
                        }
                        () = tokio::time::sleep(Duration::from_millis(50)) => {}
                    }
                }
                Err(err) => match err.kind() {
                    std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::Interrupted => {
                        debug!(error = %err, "transient error accepting connection");
                    }
                    _ => match err.raw_os_error() {
                        Some(libc::EBADF | libc::EINVAL) => {
                            error!(error = %err, "fatal listener error; stopping accept loop");
                            break;
                        }
                        _ => {
                            error!(error = %err, "failed to accept connection");
                        }
                    },
                },
            },
        }
    }

    // Draining: stop accepting (closing the listening socket) but keep
    // reaping, so accepted connections can finish during the registry's
    // orderly close.
    drop(listener);
    while phase != ServerPhase::Closing {
        tokio::select! {
            biased;
            changed = phase_rx.changed() => {
                phase = match changed {
                    Ok(()) => *phase_rx.borrow_and_update(),
                    Err(_) => ServerPhase::Closing,
                };
            }
            Some(finished) = children.join_next(), if !children.is_empty() => {
                note_setup_task_finished(finished);
                set_tracked(children.len());
            }
        }
    }

    // Closing: cancel what is left and join it, so the task that awaits this
    // loop observes every child (and the permit and stream it owns) destroyed.
    children.abort_all();
    while let Some(finished) = children.join_next().await {
        note_setup_task_finished(finished);
        set_tracked(children.len());
    }
    Ok(())
}

fn note_setup_task_finished(finished: std::result::Result<(), tokio::task::JoinError>) {
    if let Err(err) = finished
        && err.is_panic()
    {
        error!(error = %err, "inbound connection task panicked");
    }
}

/// Start the gossip timer with vector clock support
#[instrument(skip(registry))]
async fn send_peer_list_gossip_round(registry: Arc<GossipRegistry>, immediate: bool) {
    if !registry.config.enable_peer_discovery {
        return;
    }
    let tasks = if immediate {
        registry.gossip_peer_list_immediate().await
    } else {
        registry.gossip_peer_list().await
    };
    if tasks.is_empty() {
        return;
    }
    // JoinSet: the sends are owned by this future, so retiring the gossip owner
    // (aborting it) aborts them too instead of detaching them.
    let mut sends = tokio::task::JoinSet::new();
    for task in tasks {
        let registry_clone = registry.clone();
        sends.spawn(async move {
            let mut task = task;
            if let Err(err) = send_gossip_message_zero_copy(&mut task, registry_clone).await {
                warn!(error = %err, immediate, "peer list gossip send failed");
            }
        });
    }
    while let Some(joined) = sends.join_next().await {
        if let Err(err) = joined {
            error!(error = %err, immediate, "peer list gossip task panicked");
        }
    }
}

/// One periodic gossip round: prepare, send to every selected peer (each send
/// may dial), then apply the results. Runs on the gossip owner, never on the
/// maintenance timer.
async fn run_periodic_gossip_round(registry: &Arc<GossipRegistry>) {
    // Step 1: Prepare gossip tasks while holding the lock briefly
    let tasks = match registry.prepare_gossip_round().await {
        Ok(tasks) => tasks,
        Err(err) => {
            if !registry.shutdown.load(Ordering::Acquire) {
                error!(error = %err, "failed to prepare gossip round");
            }
            return;
        }
    };
    if tasks.is_empty() {
        return;
    }

    // Step 2: Execute all gossip tasks WITHOUT holding the registry lock.
    // Zero-copy sending for each individual gossip message. The sends are
    // owned by this future (JoinSet), so retirement aborts them with it.
    let mut sends = tokio::task::JoinSet::new();
    for task in tasks {
        let registry_clone = registry.clone();
        let sent_sequence = task.current_sequence;
        sends.spawn(async move {
            // Send the message using zero-copy persistent connections; if DNS
            // refresh migrates `task.peer_addr` to `new_addr`, record that
            // migrated address in `GossipResult` rather than the orphaned old one.
            let mut task = task;
            let outcome = send_gossip_message_zero_copy(&mut task, registry_clone).await;
            GossipResult {
                peer_addr: task.peer_addr,
                sent_sequence,
                outcome: gossip_send_outcome_to_result(outcome),
            }
        });
    }
    let mut results = Vec::new();
    while let Some(joined) = sends.join_next().await {
        match joined {
            Ok(result) => results.push(result),
            Err(err) => error!(error = %err, "gossip task panicked"),
        }
    }

    // Step 3: Apply results while holding the lock briefly
    if !registry.is_shutdown().await {
        registry.apply_gossip_results(results).await;
    }
}

/// One run of the gossip owner: claim every request made since the last run
/// and perform it. Several requests of one kind coalesce into one round.
async fn run_gossip_requests(registry: Arc<GossipRegistry>) {
    let requests = registry.gossip_requests.swap(0, Ordering::AcqRel);
    if requests == 0 || registry.shutdown.load(Ordering::Acquire) {
        return;
    }
    if requests & crate::registry::GOSSIP_PERIODIC != 0 {
        run_periodic_gossip_round(&registry).await;
    }
    if requests & crate::registry::GOSSIP_PEER_LIST != 0 {
        send_peer_list_gossip_round(registry.clone(), false).await;
    }
    if requests & crate::registry::GOSSIP_IMMEDIATE != 0 {
        send_peer_list_gossip_round(registry.clone(), true).await;
    }
}

/// Record a gossip request and make sure the single owned gossip task will
/// serve it. Never awaits: the maintenance timer calls this and moves on. A
/// request made while a round is in flight is not lost: the flag stays set and
/// the owner runs one follow-up round for it.
fn request_gossip(registry: &Arc<GossipRegistry>, kind: u8) {
    registry.gossip_requests.fetch_or(kind, Ordering::AcqRel);
    let for_round = registry.clone();
    registry
        .gossip_round
        .request_run(move || run_gossip_requests(for_round.clone()));
}

/// Test seam: a hook run on the maintenance timer task itself (at the top of
/// the cleanup arm), keyed by the registry's bind address, so a test can make
/// the timer unable to observe cancellation promptly.
#[cfg(test)]
static TIMER_TEST_HOOKS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<SocketAddr, Arc<dyn Fn() + Send + Sync>>>,
> = std::sync::LazyLock::new(Default::default);

#[cfg(test)]
fn run_timer_test_hook(addr: SocketAddr) {
    let hook = TIMER_TEST_HOOKS
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&addr)
        .cloned();
    if let Some(hook) = hook {
        hook();
    }
}

async fn start_gossip_timer(registry: Arc<GossipRegistry>) {
    debug!("start_gossip_timer function called");

    let gossip_interval = registry.config.gossip_interval;
    let cleanup_interval = registry.config.cleanup_interval;
    let vector_clock_gc_interval = registry.config.vector_clock_gc_frequency;
    let peer_gossip_interval = registry.config.peer_gossip_interval;

    let max_jitter = std::cmp::min(gossip_interval, Duration::from_millis(1000));
    let jitter_ms = if max_jitter.is_zero() {
        0
    } else {
        let max_ms = max_jitter.as_millis().max(1) as u64;
        rand::random::<u64>() % max_ms
    };
    let jitter = Duration::from_millis(jitter_ms);
    let mut next_gossip_tick = next_gossip_deadline(Instant::now(), gossip_interval, jitter);
    let mut cleanup_timer = interval(cleanup_interval);
    cleanup_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut vector_clock_gc_timer = interval(vector_clock_gc_interval);
    vector_clock_gc_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    // p2p configured-peer supervisor: keep a direct point-to-point connection to
    // every `configure_peer`d (required) peer alive + emit a liveness signal.
    let mut peer_supervisor_timer = interval(registry.config.peer_supervisor_interval);
    peer_supervisor_timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    // Peer gossip timer - only if peer discovery is enabled
    let mut peer_gossip_timer = peer_gossip_interval.map(|i| {
        let mut t = interval(i);
        t.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        t
    });

    debug!(
        gossip_interval_ms = gossip_interval.as_millis(),
        cleanup_interval_secs = cleanup_interval.as_secs(),
        vector_clock_gc_interval_secs = vector_clock_gc_interval.as_secs(),
        peer_gossip_interval_secs = peer_gossip_interval.map(|i| i.as_secs()),
        "gossip timer started with non-blocking I/O"
    );

    // Gossip rounds (periodic, peer-list and immediate) dial peers, bounded
    // only by connection_timeout. They therefore never run on this timer: each
    // arm records a request and hands it to the registry's single owned gossip
    // task (`request_gossip`), so a stalled dial cannot head-of-line block
    // cleanup, the supervisor, or the other timers, rounds never multiply, and
    // a request made during a round is served by one follow-up round.

    loop {
        tokio::select! {
            _ = tokio::time::sleep_until(next_gossip_tick) => {
                let jitter_ms = if max_jitter.is_zero() {
                    0
                } else {
                    let max_ms = max_jitter.as_millis().max(1) as u64;
                    rand::random::<u64>() % max_ms
                };
                let jitter = Duration::from_millis(jitter_ms);
                next_gossip_tick = next_gossip_deadline(Instant::now(), gossip_interval, jitter);

                if registry.is_shutdown().await {
                    break;
                }
                request_gossip(&registry, crate::registry::GOSSIP_PERIODIC);
            }
            _ = cleanup_timer.tick() => {
                if registry.is_shutdown().await {
                    break;
                }
                #[cfg(test)]
                run_timer_test_hook(registry.bind_addr);
                registry.cleanup_stale_actors().await;
                // Clean up peers that have been dead for too long
                registry.cleanup_dead_peers().await;
                // Clean up stale peers from peer discovery (Phase 4)
                registry.prune_stale_peers().await;
            }
            _ = vector_clock_gc_timer.tick() => {
                if registry.is_shutdown().await {
                    break;
                }
                // Run vector clock garbage collection
                registry.run_vector_clock_gc().await;
            }
            _ = peer_supervisor_timer.tick() => {
                if registry.is_shutdown().await {
                    break;
                }
                // Keep a direct p2p connection to every required peer alive +
                // emit liveness. Point-to-point only — no gossip, no broadcast.
                // The timer only SCHEDULES the sweep into its single owned
                // slot; it never awaits a dial or an application callback, so
                // cleanup and the other timers keep their cadence.
                registry.schedule_peer_sweep();
            }
            // Peer gossip timer - for peer list gossip (Phase 4)
            _ = async {
                if let Some(ref mut timer) = peer_gossip_timer {
                    timer.tick().await
                } else {
                    // If peer gossip is disabled, wait forever (never fires)
                    std::future::pending::<tokio::time::Instant>().await
                }
            } => {
            if registry.is_shutdown().await {
                break;
            }
            request_gossip(&registry, crate::registry::GOSSIP_PEER_LIST);
        }
        _ = registry.wait_immediate_peer_gossip() => {
            if registry.is_shutdown().await {
                break;
            }
            request_gossip(&registry, crate::registry::GOSSIP_IMMEDIATE);
        }
        }
    }

    debug!("gossip timer stopped");
}

/// Handle incoming TCP connections - immediately set up bidirectional communication
#[instrument(skip(stream, registry, handshake_permit), fields(peer = %peer_addr))]
async fn handle_connection(
    stream: TcpStream,
    peer_addr: SocketAddr,
    registry: Arc<GossipRegistry>,
    // Inbound-handshake admission permit (R6). Dropped on any early return
    // here (TLS accept / hello failure) and handed to the TLS handler on
    // success so it can be released the moment the peer is identified.
    handshake_permit: tokio::sync::OwnedSemaphorePermit,
) {
    let Some(tls_config) = registry.tls_config.clone() else {
        warn!(peer = %peer_addr, "stream connection received without TLS config");
        return;
    };

    let acceptor = tls_config.acceptor();
    let tls_accept_started = Instant::now();
    info!(
        target: "icanact_remote_lifecycle",
        peer = %peer_addr,
        timeout_ms = registry.config.connection_timeout.as_millis(),
        "inbound_tls_accept_start"
    );
    match tokio::time::timeout(registry.config.connection_timeout, acceptor.accept(stream)).await {
        Err(_) => {
            warn!(
                target: "icanact_remote_lifecycle",
                peer = %peer_addr,
                timeout_ms = registry.config.connection_timeout.as_millis(),
                elapsed_ms = tls_accept_started.elapsed().as_millis(),
                "TLS accept timed out"
            );
        }
        Ok(Err(err)) if crate::tls::allowlist::peer_not_allowed(&err).is_some() => {
            // Typed allowlist rejection: the verifier already emitted one
            // rate-limited line for this identity; stay quiet here so
            // repeated attempts cannot storm the log.
            debug!(
                target: "icanact_remote_lifecycle",
                peer = %peer_addr,
                error = %err,
                "inbound TLS handshake rejected by peer allowlist"
            );
        }
        Ok(Err(err)) => {
            // `UnexpectedEof` here means the peer closed the raw TCP socket
            // before completing (often before *starting*) the TLS record
            // exchange — rustls surfaces this as "tls handshake eof" even
            // though no TLS negotiation (cert, cipher, protocol version) was
            // ever attempted. Logging this under the same "TLS accept
            // failed" label as a genuine cert/crypto rejection sends
            // diagnosis toward the wrong layer (misdiagnosed as a TLS/cert
            // problem during the 2026-06 devnet incident, when the actual
            // cause was connection-lifecycle churn: the dialer's own
            // duplicate-connection tie-break or supervisor retry closing the
            // TCP connection pre-ClientHello). Label it distinctly so a
            // sustained burst of these points at reconnect/tie-break churn,
            // not at TLS configuration.
            let is_pre_handshake_eof = err.kind() == std::io::ErrorKind::UnexpectedEof;
            if is_pre_handshake_eof {
                warn!(
                    target: "icanact_remote_lifecycle",
                    peer = %peer_addr,
                    elapsed_ms = tls_accept_started.elapsed().as_millis(),
                    error = %err,
                    "inbound_pre_handshake_eof (peer closed TCP before/without sending TLS handshake bytes - likely reconnect/tie-break churn on the dialer, not a TLS/cert failure)"
                );
            } else {
                warn!(
                    target: "icanact_remote_lifecycle",
                    peer = %peer_addr,
                    elapsed_ms = tls_accept_started.elapsed().as_millis(),
                    error = %err,
                    "TLS accept failed"
                );
            }
        }
        Ok(Ok(mut tls_stream)) => {
            info!(
                target: "icanact_remote_lifecycle",
                peer = %peer_addr,
                elapsed_ms = tls_accept_started.elapsed().as_millis(),
                "inbound_tls_accept_ok"
            );
            let negotiated_alpn = tls_stream
                .get_ref()
                .1
                .alpn_protocol()
                .map(|proto| proto.to_vec());
            let peer_node_id = tls_stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .and_then(|cert| crate::tls::extract_node_id_from_cert(cert).ok());

            let hello_started = Instant::now();
            let capabilities = match tokio::time::timeout(
                registry.config.connection_timeout,
                crate::handshake::perform_hello_handshake_with_role(
                    &mut tls_stream,
                    negotiated_alpn.as_deref(),
                    registry.config.enable_peer_discovery,
                    registry.config.schema_hash,
                    registry.boot_id,
                    registry.config.client_only,
                ),
            )
            .await
            {
                Ok(Ok(caps)) => {
                    info!(
                        target: "icanact_remote_lifecycle",
                        peer = %peer_addr,
                        peer_node_id = %peer_node_id
                            .as_ref()
                            .map(|node_id| node_id.fmt_short())
                            .unwrap_or_else(|| "unknown".to_string()),
                        elapsed_ms = hello_started.elapsed().as_millis(),
                        "inbound_hello_handshake_ok"
                    );
                    caps
                }
                Ok(Err(err)) => {
                    warn!(
                        target: "icanact_remote_lifecycle",
                        peer = %peer_addr,
                        elapsed_ms = hello_started.elapsed().as_millis(),
                        error = %err,
                        "Hello handshake failed, closing inbound TLS connection"
                    );
                    return;
                }
                Err(_) => {
                    warn!(
                        target: "icanact_remote_lifecycle",
                        peer = %peer_addr,
                        timeout_ms = registry.config.connection_timeout.as_millis(),
                        elapsed_ms = hello_started.elapsed().as_millis(),
                        "Hello handshake timed out, closing inbound TLS connection"
                    );
                    return;
                }
            };

            // REMOTE-3 / REMOTE-4: defer publishing peer capabilities and remote
            // client-only role until `handle_incoming_connection_tls_with_capabilities`
            // confirms authenticated identity, address arbitration, and tie-break acceptance.
            let registry_weak = Arc::downgrade(&registry);
            match handle_incoming_connection_tls_with_capabilities(
                tls_stream,
                peer_addr,
                registry,
                Some(registry_weak),
                peer_node_id,
                Some(handshake_permit),
                Some(capabilities),
            )
            .await
            {
                ConnectionCloseOutcome::Normal { node_id } => {
                    debug!(peer = %peer_addr, ?node_id, "stream connection closed");
                }
                ConnectionCloseOutcome::DroppedByTieBreaker => {
                    debug!(peer = %peer_addr, "stream connection dropped by tie-breaker");
                }
            }
        }
    }
}

#[allow(dead_code)]
enum ConnectionCloseOutcome {
    Normal { node_id: Option<String> },
    DroppedByTieBreaker,
}

fn inbound_tls_sender_is_authenticated(
    peer_node_id: Option<crate::GossipNodeId>,
    claimed_node_id: crate::GossipNodeId,
) -> bool {
    peer_node_id.is_some_and(|authenticated_node_id| authenticated_node_id == claimed_node_id)
}

/// Handle an incoming TLS connection - processes all messages over encrypted stream
#[allow(dead_code)]
async fn handle_incoming_connection_tls<S>(
    stream: S,
    peer_addr: SocketAddr,
    registry: Arc<GossipRegistry>,
    registry_weak: Option<std::sync::Weak<GossipRegistry>>,
    peer_node_id: Option<crate::GossipNodeId>,
    handshake_permit: Option<tokio::sync::OwnedSemaphorePermit>,
) -> ConnectionCloseOutcome
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    handle_incoming_connection_tls_with_capabilities(
        stream,
        peer_addr,
        registry,
        registry_weak,
        peer_node_id,
        handshake_permit,
        None,
    )
    .await
}

#[allow(dead_code)]
async fn handle_incoming_connection_tls_with_capabilities<S>(
    mut stream: S,
    peer_addr: SocketAddr,
    registry: Arc<GossipRegistry>,
    _registry_weak: Option<std::sync::Weak<GossipRegistry>>,
    peer_node_id: Option<crate::GossipNodeId>,
    // Inbound-handshake admission permit (R6). Released once the peer is
    // identified below so it bounds only the half-open handshake window, not
    // the lifetime of the established connection. `None` for non-admission
    // call paths (tests).
    mut handshake_permit: Option<tokio::sync::OwnedSemaphorePermit>,
    inbound_capabilities: Option<crate::handshake::PeerCapabilities>,
) -> ConnectionCloseOutcome
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
{
    let max_message_size = registry.config.max_message_size;
    let aligned_pool = registry.connection_pool.aligned_bytes_pool();
    // Allocate the physical connection identity before the first
    // certificate-backed claim. The same id is installed on the stream
    // handle below and carried by teardown, so a reused TCP source cannot
    // alias a replacement session's receipt.
    let connection_instance_id =
        crate::connection_pool::LockFreeStreamHandle::allocate_instance_id();

    // First, read the initial message to identify the sender.
    //
    // R6: bound ONLY this initial read. A peer that completes the TLS handshake
    // but never sends a first frame would otherwise hold the half-open
    // connection (and its handshake task slot) open indefinitely. We do NOT add
    // a timeout to the steady-state read loop below — that would tax the message
    // hot path; this guard applies only to connection setup.
    let connection_timeout = registry.config.connection_timeout;
    let msg_result = match tokio::time::timeout(
        connection_timeout,
        read_message_from_tls_reader(&mut stream, max_message_size, Some(&aligned_pool)),
    )
    .await
    {
        Ok(result) => result,
        Err(_elapsed) => {
            warn!(
                peer_addr = %peer_addr,
                timeout_ms = connection_timeout.as_millis(),
                "⚠️ Inbound first-read timed out before any frame arrived - dropping connection"
            );
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
    };
    let known_node_id = match peer_node_id {
        Some(node_id) => Some(node_id),
        None => registry.lookup_node_id(&peer_addr).await,
    };

    let (sender_node_id, _initial_correlation_id, sender_bind_addr_opt) = match &msg_result {
        Ok(MessageReadResult::RouteBound) => {
            warn!(peer_addr = %peer_addr, "RouteBind arrived before connection setup");
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
        Ok(MessageReadResult::Gossip(msg, correlation_id)) => {
            let (node_id, bind_addr) = match msg {
                RegistryMessage::DeltaGossip { delta, .. } => (delta.sender_peer_id.to_hex(), None),
                RegistryMessage::FullSync {
                    sender_peer_id,
                    sender_bind_addr,
                    ..
                } => (sender_peer_id.to_hex(), sender_bind_addr.clone()),
                RegistryMessage::FullSyncRequest {
                    sender_peer_id,
                    sender_bind_addr,
                    ..
                } => (sender_peer_id.to_hex(), sender_bind_addr.clone()),
                RegistryMessage::FullSyncResponse {
                    sender_peer_id,
                    sender_bind_addr,
                    ..
                } => (sender_peer_id.to_hex(), sender_bind_addr.clone()),
                RegistryMessage::DeltaGossipResponse { delta, .. } => {
                    (delta.sender_peer_id.to_hex(), None)
                }
                RegistryMessage::PeerListGossip { sender_addr, .. } => (sender_addr.clone(), None),
            };
            (node_id, *correlation_id, bind_addr)
        }
        Ok(MessageReadResult::AskRaw { correlation_id, .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), Some(*correlation_id), None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Ask request arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::Response { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Response arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::AskNack { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "AskNack arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::DirectAsk { correlation_id, .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), Some(*correlation_id), None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "DirectAsk arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::DirectResponse { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Response arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::PubSub { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "PubSub frame arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::Actor { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Actor frame arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::Streaming { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Streaming frame arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::StreamAbort { .. }) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(peer_addr = %peer_addr, "StreamAbort arrived before peer GossipNodeId is known");
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Ok(MessageReadResult::Raw(_)) => {
            if let Some(node_id) = known_node_id {
                (node_id.to_peer_id().to_hex(), None, None)
            } else {
                warn!(
                    peer_addr = %peer_addr,
                    "Raw message arrived before peer GossipNodeId is known"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
        Err(e) => {
            if crate::connection_pool::is_orderly_peer_close(&e) {
                debug!(peer_addr = %peer_addr, "peer closed the TLS stream cleanly before its first frame");
            } else {
                warn!(error = %e, peer_addr = %peer_addr, "⚠️ Failed to read initial message from TLS stream - early exit");
            }
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
    };

    info!(
        target: "icanact_remote_lifecycle",
        peer_addr = %peer_addr,
        node_id = %sender_node_id,
        sender_bind_addr = sender_bind_addr_opt
            .as_ref()
            .map(|addr| addr.as_str())
            .unwrap_or("none"),
        "inbound_identified"
    );

    // Hold `handshake_permit` through session admission
    // (`finish_indexing_accepted_connection` / rejection) so half-open/unadmitted
    // bursts remain strictly bounded by `max_inflight_inbound_handshakes`.

    // Update the gossip state with the GossipNodeId for this peer
    // This is critical for bidirectional TLS connections
    let peer_id = match crate::PeerId::from_hex(&sender_node_id) {
        Ok(peer_id) => peer_id,
        Err(err) => {
            warn!(
                peer_addr = %peer_addr,
                error = %err,
                "Invalid peer id in first message; dropping connection"
            );
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
    };
    if peer_id == registry.peer_id {
        warn!(
            peer_addr = %peer_addr,
            peer_id = %peer_id,
            "dropping inbound connection from local registry identity"
        );
        return ConnectionCloseOutcome::Normal { node_id: None };
    }
    let sender_node_id_from_message = match peer_id.try_to_node_id() {
        Some(node_id) => node_id,
        None => {
            warn!(
                peer_addr = %peer_addr,
                peer_id = %peer_id,
                "Peer id in first message is not a valid Ed25519 curve point; dropping connection"
            );
            return ConnectionCloseOutcome::Normal { node_id: None };
        }
    };
    if !inbound_tls_sender_is_authenticated(peer_node_id, sender_node_id_from_message) {
        match peer_node_id {
            Some(authenticated_node_id) => {
                warn!(
                    peer_addr = %peer_addr,
                    authenticated_node_id = %authenticated_node_id.fmt_short(),
                    claimed_node_id = %sender_node_id_from_message.fmt_short(),
                    "TLS client certificate GossipNodeId does not match first message sender; \
                     dropping connection"
                );
            }
            None => {
                warn!(
                    peer_addr = %peer_addr,
                    claimed_node_id = %sender_node_id_from_message.fmt_short(),
                    "TLS client certificate GossipNodeId missing for inbound connection; \
                     dropping connection"
                );
            }
        }
        return ConnectionCloseOutcome::Normal { node_id: None };
    }
    let node_id_opt = Some(sender_node_id_from_message);

    // REMOTE-5 / C-06b: atomically reserve an unallowlisted active-connection
    // slot before allocating per-peer session state so concurrent bursts cannot
    // bypass `max_pooled_connections` across `.await` points.
    let unallowlisted_reservation = if registry.config.inbound_peer_allowlist.is_none()
        && !registry.connection_pool.is_required_peer(&peer_id)
        && !registry.connection_pool.has_connection_by_peer_id(&peer_id)
    {
        let active_cap = registry.config.max_pooled_connections.max(1);
        match UnallowlistedInboundReservation::try_acquire(&registry, active_cap) {
            Some(reservation) => Some(reservation),
            None => {
                warn!(
                    peer_addr = %peer_addr,
                    peer_id = %peer_id,
                    active_cap,
                    "rejecting unallowlisted inbound connection at active connection cap"
                );
                return ConnectionCloseOutcome::Normal { node_id: None };
            }
        }
    } else {
        None
    };

    // Early tie-break / RemoteBootId conflict pre-check BEFORE creating any
    // ownership claim or mutating `PeerInfo`/`PeerDiscovery` for duplicates.
    let is_client_only = inbound_capabilities.is_some_and(|caps| caps.remote_client_only);
    let has_live_incumbent = registry
        .connection_pool
        .peer_current_connection_snapshot(&peer_id)
        .is_some_and(|existing_conn| existing_conn.has_live_stream());

    // Prefer the sender's advertised bind address only after validation. If it
    // is rejected, preserve any configured stable address instead of letting an
    // ephemeral TCP source address replace the peer's dial target.
    let sender_bind_addr = sender_bind_addr_opt.as_deref();
    let (route_addr, required_addr) = {
        let pool = &registry.connection_pool;
        let is_valid = |addr: SocketAddr| addr.port() != 0 && !addr.ip().is_unspecified();
        (
            pool.get_configured_peer_addr(&peer_id)
                .filter(|addr| is_valid(*addr)),
            pool.get_required_peer_addr(&peer_id)
                .filter(|addr| is_valid(*addr)),
        )
    };
    let mut peer_state_addr =
        resolve_inbound_peer_state_addr(sender_bind_addr, peer_addr, route_addr);
    let inbound_claim_projection = registry
        .snapshot_inbound_claim_projection(peer_state_addr, peer_addr, &peer_id)
        .await;
    let observed_claim_projection = if peer_state_addr != peer_addr {
        Some(
            registry
                .snapshot_inbound_claim_projection(peer_addr, peer_state_addr, &peer_id)
                .await,
        )
    } else {
        None
    };
    #[cfg(test)]
    crate::lifecycle::record_transport_event(
        crate::lifecycle::TransportLifecycleEvent::InboundOwnershipSnapshotTaken {
            peer: peer_id.clone(),
            addr: peer_state_addr,
        },
    );
    let mut rollback_claim: Option<(
        SocketAddr,
        crate::registry_owner::CommitSeq,
        crate::registry::InboundClaimProjectionSnapshot,
    )> = None;
    let mut deferred_inbound_observation = false;

    if let Some(node_id) = node_id_opt {
        // TLS authenticates `node_id`, but that alone does not prove
        // ownership of `peer_state_addr`: it usually comes straight from
        // the peer's own self-reported `sender_bind_addr`, which the peer
        // fully controls. Only treat the address claim itself as Verified
        // when it is independently corroborated — it matches the raw
        // observed TCP source of this connection, or it matches an address
        // we ourselves configured for this peer. Otherwise the identity is
        // authenticated but the address is merely self-reported:
        // Provisional, and subject to displacement by a genuinely verified
        // claim for the same address (see `addr_ownership::arbitrate`).
        let addr_claim_kind = inbound_addr_claim_kind(peer_state_addr, peer_addr, required_addr);

        let (claim_outcome, claim_receipt) = registry
            .add_connection_scoped_peer_claim_with_instance(
                peer_state_addr,
                node_id,
                addr_claim_kind,
                peer_addr,
                Some(connection_instance_id),
            )
            .await;

        // The address this connection is actually attributed to after
        // arbitration. On rejection, fall back to the raw observed TCP
        // source instead of abandoning bookkeeping outright: that claim is
        // inherently Verified (it depends on nothing the peer can forge),
        // so it is always safe to retry there.
        //
        // `fell_back_to_observed_source` records that this specific claim
        // took that fallback, so the resulting entry can be marked
        // `PeerInfo::transport_source_keyed` further down. It must not be
        // reconstructed later from `effective_addr == peer_addr`: a peer
        // that legitimately dials out from its own listen port also
        // satisfies that equality via the `Accepted` arm below, and must
        // not be misclassified as a fallback attribution.
        let mut fell_back_to_observed_source = false;
        let effective_claim = match claim_outcome {
            crate::addr_ownership::AddrClaimOutcome::Accepted => {
                claim_receipt.map(|receipt| (peer_state_addr, receipt))
            }
            crate::addr_ownership::AddrClaimOutcome::Rejected if peer_state_addr == peer_addr => {
                // The observed source itself was rejected (a different,
                // already-verified owner holds it) -- no safe address is
                // left to attribute this connection to.
                None
            }
            crate::addr_ownership::AddrClaimOutcome::Rejected => {
                warn!(
                    peer_addr = %peer_addr,
                    peer_state_addr = %peer_state_addr,
                    node_id = %node_id.fmt_short(),
                    "rejecting claimed advertised address for inbound peer; falling back to observed source"
                );
                fell_back_to_observed_source = true;
                let (fallback_outcome, fallback_receipt) = registry
                    .add_connection_scoped_peer_claim_with_instance(
                        peer_addr,
                        node_id,
                        crate::addr_ownership::ClaimKind::Verified,
                        peer_addr,
                        Some(connection_instance_id),
                    )
                    .await;
                match fallback_outcome {
                    crate::addr_ownership::AddrClaimOutcome::Accepted => {
                        fallback_receipt.map(|receipt| (peer_addr, receipt))
                    }
                    crate::addr_ownership::AddrClaimOutcome::Rejected => None,
                }
            }
        };

        let Some((effective_addr, claim_receipt)) = effective_claim else {
            warn!(
                peer_addr = %peer_addr,
                peer_state_addr = %peer_state_addr,
                node_id = %node_id.fmt_short(),
                "no safe address attribution remains for inbound peer; dropping connection"
            );
            return ConnectionCloseOutcome::Normal {
                node_id: Some(sender_node_id),
            };
        };
        if claim_receipt.created_ownership() {
            let rollback_projection = if effective_addr == peer_state_addr {
                inbound_claim_projection.clone()
            } else {
                observed_claim_projection
                    .clone()
                    .expect("observed address projection captured when fallback is possible")
            };
            rollback_claim = Some((
                effective_addr,
                claim_receipt.generation(),
                rollback_projection,
            ));
        }
        peer_state_addr = effective_addr;

        if effective_addr != peer_addr {
            let mut gossip_state = registry.gossip_state.lock().await;
            if let Some(peer_info) = gossip_state.peers.get_mut(&effective_addr) {
                peer_info.peer_address = Some(peer_addr);
            }
        } else if fell_back_to_observed_source {
            // Set BEFORE `mark_peer_connected` below: that call's discovery
            // notification (`record_peer_discovery_connected`) reads this
            // flag off the existing entry to decide whether to admit a
            // `PeerDiscovery` slot, so the flag must already be in place
            // the first time discovery is notified, not only after the
            // second, idempotent post-publish re-mark.
            //
            // Goes through `mark_transport_source_keyed_fallback` rather
            // than a direct assignment, passing `claim_receipt`'s own
            // `created_ownership()` -- the authoritative fact of whether
            // THIS fallback claim is what brought `effective_addr` under
            // ownership. A peer that legitimately connects from its own
            // advertised listen port has its entry created by the
            // `Accepted` arm above instead, never by the fallback; a
            // LATER, unrelated claim falling back to that SAME
            // already-owned address is a same-node refresh
            // (`created_ownership() == false`) and must not reclassify it.
            let mut gossip_state = registry.gossip_state.lock().await;
            if let Some(peer_info) = gossip_state.peers.get_mut(&effective_addr) {
                peer_info.mark_transport_source_keyed_fallback(claim_receipt.created_ownership());
            }
        }

        // Notify peer discovery that a connection is established (incoming),
        // skipping client-only peers which must never occupy a discovery slot.
        // Also avoid overwriting incumbent `PeerInfo` for duplicate sessions
        // (`created_ownership() == false` with a live incumbent) before
        // tie-break resolves.
        if !is_client_only && (claim_receipt.created_ownership() || !has_live_incumbent) {
            registry.mark_peer_connected(effective_addr).await;
        }
        // Attribute liveness to the address arbitration accepted and retain
        // the raw TCP source in `PeerInfo::peer_address`. Skip PeerDiscovery
        // for client-only peers so they never leak into `PeerListGossip`, and
        // skip overwriting incumbent `PeerInfo` when a live duplicate already
        // exists.
        if claim_receipt.created_ownership() || !has_live_incumbent {
            registry
                .mark_inbound_connection_observed_with_options(
                    effective_addr,
                    peer_addr,
                    is_client_only,
                )
                .await;
        } else {
            deferred_inbound_observation = true;
        }

        debug!(
            peer_addr = %peer_addr,
            peer_state_addr = %peer_state_addr,
            effective_addr = %effective_addr,
            "Updated gossip state with GossipNodeId for incoming TLS connection"
        );
    }

    // R-6: handoff for the first-frame StreamingState (see io_task). Created
    // before the IO task is spawned; the accept path fills `cell` and notifies
    // once it has processed the first frame, and the IO task awaits `ready` and
    // inherits the state (a fresh state would split a multi-chunk StreamStart
    // that began as the first frame and tear the connection down on chunk 2).
    let streaming_state_handoff = Arc::new(crate::connection_pool::StreamingStateHandoff {
        cell: std::sync::Mutex::new(None),
        ready: tokio::sync::Notify::new(),
    });

    // Register the TLS stream with the connection pool before handling the first message so responses work
    let (response_correlation, response_connection, client_only_session) = {
        let buffer_config = crate::connection_pool::BufferConfig::default()
            .with_ask_window(registry.config.ask_window);
        let correlation_tracker = registry
            .connection_pool
            .get_or_create_correlation_tracker(&peer_id);
        let response_writer = Arc::new(crate::ask_responder::ResponseWriter::new(peer_addr));
        let read_context = crate::connection_pool::ReadContext {
            // `peer_id` was verified above to equal the TLS client
            // certificate's GossipNodeId (`inbound_tls_sender_is_authenticated`).
            authenticated_peer_id: Some(Arc::new(peer_id.clone())),
            streaming_state_handoff: Some(streaming_state_handoff.clone()),
            registry_weak: Arc::downgrade(&registry),
            peer_addr,
            // Inbound: the remote client's actual TCP source (ephemeral
            // port included) is already unique per connection, so it
            // doubles as the R-11 session discriminator directly.
            session_source: peer_addr,
            peer_id: Some(peer_id.clone()),
            max_message_size,
            expected_schema_hash: registry.config.schema_hash,
            aligned_pool: aligned_pool.clone(),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: Some(correlation_tracker.clone()),
            response_writer: Some(response_writer.clone()),
            tell_handler_sync: registry.actor_tell_handler_sync.load_full(),
            tell_handler_sync_context: registry.actor_tell_handler_sync_context.load_full(),
            ask_immediate_handler_sync: registry.actor_ask_immediate_handler_sync.load_full(),
            ask_handler_sync: registry.actor_ask_handler_sync.load_full(),
            sync_actor_handler: registry.actor_message_handler_sync.load_full(),
        };
        let (stream_handle, writer_task_handle, reader_task_handle) =
            crate::connection_pool::LockFreeStreamHandle::new_with_instance_id(
                stream,
                peer_addr,
                crate::connection_pool::ChannelId::Global,
                buffer_config,
                registry.config.schema_hash,
                Some(read_context),
                connection_instance_id,
                false,
            );
        let stream_handle = Arc::new(stream_handle);
        response_writer.bind_stream_handle(stream_handle.clone());

        let mut connection = crate::connection_pool::LockFreeConnection::new(
            peer_state_addr,
            crate::connection_pool::ConnectionDirection::Inbound,
        );
        // `LockFreeConnection::new`'s default only matches the inbound
        // case when `addr == session_source` -- true when `peer_state_addr`
        // (the arbitration-resolved key, possibly the peer's advertised bind
        // address) happens to equal the raw TCP source, but NOT in the
        // common case where arbitration already knows this peer's bind
        // address and keys the connection by it instead. Set it explicitly
        // to `peer_addr`, matching `ReadContext::session_source` above --
        // both must agree for `peer_info_is_from_current_session`'s case-3
        // self-heal to recognize this connection as the live successor.
        connection.session_source = peer_addr;
        connection.stream_handle = Some(stream_handle);
        connection.set_state(crate::connection_pool::ConnectionState::Connected);
        connection.update_last_used();

        // Track the writer task handle (H-004).
        connection
            .task_tracker
            .set_writer(writer_task_handle.abort_handle());
        if let Some(reader_task_handle) = reader_task_handle {
            connection
                .task_tracker
                .set_reader(reader_task_handle.abort_handle());
        }

        // CRITICAL: Get the shared correlation tracker BEFORE wrapping in Arc
        // This ensures the inbound connection uses the same correlation tracker as the outbound connection
        connection.correlation = Some(correlation_tracker);
        debug!(
            peer_id = %peer_id,
            "Set shared correlation tracker on inbound connection before Arc::new"
        );

        // CRITICAL: Set embedded_peer_id so responses can find the shared correlation tracker
        // even after addr_to_peer_id mapping is migrated from ephemeral to bind address
        connection.embedded_peer_id = Some(peer_id.clone());
        connection.authenticated_peer_id = Some(peer_id.clone());
        connection.peer_capabilities = inbound_capabilities.or_else(|| {
            registry
                .peer_capabilities
                .read_sync(&peer_addr, |_, caps| *caps)
        });
        connection.remote_boot_id = connection.peer_capabilities.map(|caps| caps.remote_boot_id);

        let connection_arc = Arc::new(connection);

        // Routed through the shared identity-only chokepoint
        // (`resolve_connection_conflict`, `connection_pool/pool_connect.rs`)
        // for every case, including the "no existing connection observed"
        // fast path below. It still always ACCEPTS a peer's very first
        // connection unconditionally (matching
        // `finalize_new_outbound_connection`'s own `None => AcceptIncoming`
        // precedent) rather than tie-break-checking it, so a legitimate
        // first contact is never rejected merely because this side happens
        // to be the lower-NodeId side.
        //
        // What it must NOT do is treat the `None` snapshot from this
        // decision read as stable and unconditionally publish over it: two
        // concurrent first inbound accepts for the SAME peer can both
        // observe `None` here, and an unconditional `add_connection_by_peer_id`
        // would let the later one silently overwrite the earlier one's
        // already-published session while both sides' indexing/counting
        // proceed independently — a duplicate counted/indexed zombie, the
        // same snapshot-to-publish race the existing-connection arms below
        // close via compare-and-publish. So this arm is routed through the
        // identical `publish_inbound_or_reresolve` + `finish_indexing_accepted_connection`
        // chokepoint with `expected = None`: it installs this candidate only
        // if the peer session slot is still genuinely empty; on CAS-loss
        // (another first-accept won the race) it re-resolves the
        // address-blind tie-break against whichever connection actually won,
        // exactly like the existing-connection arms.
        //
        // This decision snapshot is deliberately taken via the PURE
        // `peer_current_connection_snapshot`, never the self-healing
        // `get_connection_by_peer_id` (reviewer finding P1): the latter
        // clears an observed-unusable current session as a side effect of
        // being read, so a preferred session published for this peer
        // concurrently, in that self-heal's internal check-then-clear gap,
        // could be silently erased before this decision even runs — the
        // exact same defect the outbound-finalize `existing_before` snapshot
        // had. A pure read can never trigger that clear.
        let keep_connection = {
            let pool = &registry.connection_pool;
            let registry_weak = Arc::downgrade(&registry);

            match pool.peer_current_connection_snapshot(&peer_id) {
                None => {
                    let accepted = if pool.publish_inbound_or_reresolve(
                        &peer_id,
                        &connection_arc,
                        None,
                        &registry_weak,
                    ) {
                        let ephemeral_addr = (peer_addr != peer_state_addr).then_some(peer_addr);
                        pool.finish_indexing_accepted_connection(
                            &peer_id,
                            peer_state_addr,
                            ephemeral_addr,
                            &connection_arc,
                        )
                    } else {
                        false
                    };
                    if accepted {
                        info!(
                            target: "icanact_remote_lifecycle",
                            peer_id = %peer_id,
                            peer_addr = %peer_addr,
                            peer_state_addr = %peer_state_addr,
                            "inbound_connection_accepted"
                        );
                    } else {
                        // Lost the re-resolved tie-break against a
                        // concurrently published rival (or a mid-window
                        // evict raced this candidate out before it was
                        // durably indexed): never indexed, never counted,
                        // rejected exactly like the existing-connection
                        // reject arms below.
                        clear_peer_capabilities_if_not_other_live(
                            &registry,
                            &peer_addr,
                            connection_instance_id,
                        );
                    }
                    accepted
                }
                Some(existing_conn) => {
                    let mut duplicate_process = crate::connection_pool::has_conflicting_remote_boot(
                        &existing_conn,
                        &connection_arc,
                    );
                    let decision = if duplicate_process {
                        if crate::connection_pool::probe_incumbent_connection_liveness(
                            &registry,
                            &existing_conn,
                        )
                        .await
                        {
                            crate::connection_pool::ConnectionConflictDecision::RejectIncoming
                        } else {
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                old_addr = %existing_conn.addr,
                                new_addr = %peer_state_addr,
                                "inbound_evict_half_open_incumbent_for_restarted_peer"
                            );
                            duplicate_process = false;
                            crate::connection_pool::ConnectionConflictDecision::AcceptIncoming
                        }
                    } else {
                        let existing_usable = existing_conn.has_live_stream();
                        let keep_existing = existing_usable
                            && registry.should_keep_connection(
                                &peer_id,
                                existing_conn.direction
                                    == crate::connection_pool::ConnectionDirection::Outbound,
                            );
                        let keep_new_inbound = registry.should_keep_connection(&peer_id, false);
                        crate::connection_pool::resolve_authenticated_connection_conflict(
                            &existing_conn,
                            &connection_arc,
                            keep_existing,
                            keep_new_inbound,
                            crate::connection_pool::incoming_session_is_newer(
                                &connection_arc,
                                &existing_conn,
                            ),
                        )
                    };

                    match decision {
                        crate::connection_pool::ConnectionConflictDecision::AcceptIncoming => {
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                addr = %existing_conn.addr,
                                peer_state_addr = %peer_state_addr,
                                "inbound_tiebreak_evict_stale"
                            );
                            // Instance-scoped: only ever tears down the exact
                            // `existing_conn` this decision was computed
                            // about. A peer-wide `disconnect_connection_by_peer_id`
                            // here would tear down whatever is currently
                            // indexed for the peer — including a fresh
                            // replacement a concurrent accept/finalize
                            // published between the decision above and this
                            // call — reproducing the tie-break reconnect
                            // thrash from the inbound-accept side.
                            //
                            // The follow-up publish must NOT be unconditional
                            // either: `disconnect_connection_instance` above
                            // can decline (a fresh session already superseded
                            // `existing_conn`), and an unconditional
                            // `add_connection_by_peer_id` afterward would
                            // still clobber that fresh session — the exact
                            // reviewer finding this closes. Route through the
                            // same compare-and-publish + bounded re-resolve
                            // `finalize_new_outbound_connection` uses, with
                            // `expected` derived from the eviction's own
                            // outcome. A `false` return means the candidate
                            // lost its re-resolved tie-break: it must not be
                            // indexed, counted, or accepted, mirroring the
                            // `RejectIncoming`/`EvictStaleRejectIncoming` arms
                            // below.
                            let evicted =
                                pool.disconnect_connection_instance(&peer_id, &existing_conn);
                            let expected = if evicted {
                                None
                            } else {
                                Some(existing_conn.clone())
                            };
                            if pool.publish_inbound_or_reresolve(
                                &peer_id,
                                &connection_arc,
                                expected.as_ref(),
                                &registry_weak,
                            ) {
                                // A `false` return here means a concurrent
                                // evict/supersede raced this connection out
                                // of the peer session in the window before it
                                // was durably indexed — `finish_indexing_accepted_connection`
                                // has already undone its own writes, so this
                                // gets the IDENTICAL treatment as the
                                // re-resolved tie-break reject arms below.
                                let ephemeral_addr =
                                    (peer_addr != peer_state_addr).then_some(peer_addr);
                                if pool.finish_indexing_accepted_connection(
                                    &peer_id,
                                    peer_state_addr,
                                    ephemeral_addr,
                                    &connection_arc,
                                ) {
                                    true
                                } else {
                                    clear_peer_capabilities_if_not_other_live(
                                        &registry,
                                        &peer_addr,
                                        connection_instance_id,
                                    );
                                    registry.note_tie_break_eviction(&peer_id);
                                    false
                                }
                            } else {
                                clear_peer_capabilities_if_not_other_live(
                                    &registry,
                                    &peer_addr,
                                    connection_instance_id,
                                );
                                registry.note_tie_break_eviction(&peer_id);
                                false
                            }
                        }
                        crate::connection_pool::ConnectionConflictDecision::EvictStaleRejectIncoming => {
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                addr = %existing_conn.addr,
                                peer_state_addr = %peer_state_addr,
                                "inbound_tiebreak_evict_stale"
                            );
                            // Instance-scoped for the same reason as the
                            // `AcceptIncoming` arm above.
                            let _ = pool.disconnect_connection_instance(&peer_id, &existing_conn);
                            info!(
                                target: "icanact_remote_lifecycle",
                                peer_id = %peer_id,
                                peer_state_addr = %peer_state_addr,
                                "inbound_tiebreak_reject_non_preferred_inbound"
                            );
                            clear_peer_capabilities_if_not_other_live(
                                &registry,
                                &peer_addr,
                                connection_instance_id,
                            );
                            // Direct, local evidence of a duplicate-connection
                            // conflict for this peer — arm the storm-prevention
                            // cooldown (narrow: not on generic socket failures).
                            registry.note_tie_break_eviction(&peer_id);
                            false
                        }
                        crate::connection_pool::ConnectionConflictDecision::ReplaceExisting => {
                            if existing_conn.direction
                                == crate::connection_pool::ConnectionDirection::Inbound
                            {
                                info!(
                                    target: "icanact_remote_lifecycle",
                                    peer_id = %peer_id,
                                    old_addr = %existing_conn.addr,
                                    new_addr = %peer_state_addr,
                                    old_session_epoch = ?existing_conn
                                        .stream_handle
                                        .as_ref()
                                        .map(|handle| handle.instance_id()),
                                    new_session_epoch = ?connection_arc
                                        .stream_handle
                                        .as_ref()
                                        .map(|handle| handle.instance_id()),
                                    "inbound_authenticated_session_supersedes_older_epoch"
                                );
                            } else {
                                info!(
                                    target: "icanact_remote_lifecycle",
                                    peer_id = %peer_id,
                                    addr = %existing_conn.addr,
                                    peer_state_addr = %peer_state_addr,
                                    existing_direction = ?existing_conn.direction,
                                    "inbound_tiebreak_replace_wrong_direction"
                                );
                                crate::lifecycle::record_transport_event(
                                    crate::lifecycle::TransportLifecycleEvent::WrongDirectionEvicted {
                                        peer: peer_id.clone(),
                                        addr: existing_conn.addr,
                                        direction: crate::lifecycle::TransportDirection::Outbound,
                                    },
                                );
                            }
                            // Instance-scoped for the same reason as the
                            // `AcceptIncoming` arm above; the follow-up
                            // publish is compare-and-publish + bounded
                            // re-resolve for the identical reason — see the
                            // `AcceptIncoming` arm's comment above for the
                            // full race this closes.
                            let evicted =
                                pool.disconnect_connection_instance(&peer_id, &existing_conn);
                            let expected = if evicted {
                                None
                            } else {
                                Some(existing_conn.clone())
                            };
                            let mut accepted = pool.publish_inbound_or_reresolve(
                                &peer_id,
                                &connection_arc,
                                expected.as_ref(),
                                &registry_weak,
                            );
                            if accepted {
                                // A `false` return here means a concurrent
                                // evict/supersede raced this connection out
                                // of the peer session in the window before it
                                // was durably indexed — treat it exactly like
                                // the re-resolved tie-break reject case below.
                                let ephemeral_addr =
                                    (peer_addr != peer_state_addr).then_some(peer_addr);
                                accepted = pool.finish_indexing_accepted_connection(
                                    &peer_id,
                                    peer_state_addr,
                                    ephemeral_addr,
                                    &connection_arc,
                                );
                                if !accepted {
                                    clear_peer_capabilities_if_not_other_live(
                                        &registry,
                                        &peer_addr,
                                        connection_instance_id,
                                    );
                                }
                            } else {
                                clear_peer_capabilities_if_not_other_live(
                                    &registry,
                                    &peer_addr,
                                    connection_instance_id,
                                );
                            }
                            // Direct, local evidence of a duplicate-connection
                            // conflict for this peer — arm the storm-prevention
                            // cooldown (narrow: not on generic socket failures)
                            // regardless of whether the re-resolve ultimately
                            // accepted or rejected this candidate: a live
                            // wrong-direction rival was observed and evicted
                            // either way.
                            registry.note_tie_break_eviction(&peer_id);
                            accepted
                        }
                        crate::connection_pool::ConnectionConflictDecision::RejectIncoming => {
                            if duplicate_process {
                                let incumbent_boot_id = existing_conn
                                    .remote_boot_id
                                    .expect("boot conflict requires incumbent boot id");
                                let rejected_boot_id = connection_arc
                                    .remote_boot_id
                                    .expect("boot conflict requires candidate boot id");
                                warn!(
                                    target: "icanact_remote_lifecycle",
                                    peer_id = %peer_id,
                                    addr = %existing_conn.addr,
                                    incumbent_boot_id = ?incumbent_boot_id.as_bytes(),
                                    rejected_boot_id = ?rejected_boot_id.as_bytes(),
                                    "duplicate_peer_identity_rejected"
                                );
                                crate::lifecycle::record_transport_event(
                                    crate::lifecycle::TransportLifecycleEvent::DuplicateIdentityRejected {
                                        peer: peer_id.clone(),
                                        addr: existing_conn.addr,
                                        incumbent_boot_id,
                                        rejected_boot_id,
                                    },
                                );
                            } else {
                                info!(
                                    target: "icanact_remote_lifecycle",
                                    peer_id = %peer_id,
                                    addr = %existing_conn.addr,
                                    peer_state_addr = %peer_state_addr,
                                    existing_direction = ?existing_conn.direction,
                                    "inbound_tiebreak_reject_live_duplicate"
                                );
                                registry.note_tie_break_eviction(&peer_id);
                            }
                            clear_peer_capabilities_if_not_other_live(
                                &registry,
                                &peer_addr,
                                connection_instance_id,
                            );
                            false
                        }
                    }
                }
            }
        };
        // Admission complete (`finish_indexing_accepted_connection` succeeded or
        // candidate was rejected). Release both the handshake permit and the
        // unallowlisted active-connection reservation now.
        drop(handshake_permit.take());
        drop(unallowlisted_reservation);

        if keep_connection {
            crate::lifecycle::record_transport_event(
                crate::lifecycle::TransportLifecycleEvent::InboundReady {
                    peer: peer_id.clone(),
                    addr: peer_state_addr,
                },
            );
        }

        if !keep_connection {
            if let Some(handle) = connection_arc.stream_handle.as_ref() {
                handle.shutdown();
            }
            if let Some((claimed_addr, claim_generation, prior_projection)) = rollback_claim {
                rollback_rejected_inbound_claim(
                    &registry,
                    claimed_addr,
                    &peer_id,
                    claim_generation,
                    prior_projection,
                    connection_instance_id,
                )
                .await;
            }
            return ConnectionCloseOutcome::DroppedByTieBreaker;
        }

        // REMOTE-3 / REMOTE-4: publish capabilities and client-only role ONLY
        // after identity, claim arbitration, and tie-break acceptance, and
        // BEFORE `mark_peer_connected_if_live` so discovery slot accounting
        // observes the peer's client-only role.
        let client_only_session = if let Some(caps) = inbound_capabilities {
            registry.set_peer_capabilities(peer_state_addr, caps);
            if peer_addr != peer_state_addr {
                registry.set_peer_capabilities(peer_addr, caps);
            }
            if let Some(node_id) = node_id_opt {
                associate_inbound_capabilities_after_claim(
                    &registry,
                    peer_addr,
                    node_id,
                    Some(peer_state_addr),
                )
                .await;
            }
            registry.note_remote_role(&peer_id, caps.remote_client_only)
        } else {
            if let Some(node_id) = node_id_opt {
                associate_inbound_capabilities_after_claim(
                    &registry,
                    peer_addr,
                    node_id,
                    Some(peer_state_addr),
                )
                .await;
            }
            None
        };

        // Guaranteed POST-publication discovery mark. The earlier
        // `mark_peer_connected`/`mark_inbound_connection_observed` call
        // above (right after the first frame identifies `node_id`) runs
        // BEFORE `connection_arc` is even constructed, let alone published
        // into `connection_pool` -- necessarily, since publication itself
        // depends on the tie-break resolution just above, which needs
        // `connection_arc` to exist first. The discovery-clear guard
        // (`GossipRegistry::clear_discovery_state_if_no_live_connection`)
        // checks `connection_pool.has_connection` directly, so a stale
        // teardown clear landing in that pre-publish window would see no
        // published connection yet, clear discovery's `Connected` state,
        // and leave this connection permanently uncounted even though it
        // is about to become (or already is) the peer's live session.
        //
        // Reached only when `keep_connection` is true, i.e. `connection_arc`
        // has already been durably published (`finish_indexing_accepted_connection`
        // succeeded above) -- so this re-mark is exactly what closes that
        // window: after it, discovery `Connected` for this address is
        // guaranteed to correspond to a connection `connection_pool` can
        // actually see. Liveness-gated (`mark_peer_connected_if_live`), not
        // the plain unconditional mark: this connection's own I/O task can
        // already have failed and torn itself down (removing the pool
        // entry and clearing discovery) in the time between publish
        // returning and this `.await` acquiring the lock, and an
        // unconditional re-mark would resurrect `Connected` for a session
        // that is already dead, with nothing left to clear it again later.
        #[cfg(feature = "test-helpers")]
        crate::lifecycle::record_test_helper_event(|sequence| {
            crate::lifecycle::TransportTestHelperEvent::PreRemark {
                peer: peer_id.clone(),
                addr: peer_state_addr,
                instance_id: connection_arc
                    .stream_handle
                    .as_ref()
                    .map(|handle| handle.instance_id())
                    .expect("accepted inbound connection must have an instance id"),
                direction: crate::lifecycle::TransportDirection::Inbound,
                sequence,
            }
        });
        registry.mark_peer_connected_if_live(peer_state_addr).await;
        if deferred_inbound_observation {
            registry
                .mark_inbound_connection_observed_with_options(
                    peer_state_addr,
                    peer_addr,
                    is_client_only,
                )
                .await;
        }

        // R-11: this is a new TLS-authenticated session for `node_id`, which is
        // the only evidence we accept that the peer may have restarted. Allow
        // exactly one lower-sequence FullSync through the stale gate, otherwise
        // a peer that restarted at the same address has every FullSync dropped
        // forever and its stale actors survive until the 24h TTL.
        //
        // `node_id` here comes from the TLS client certificate, not from the
        // wire-claimed hello fields, so a peer cannot arm this for a victim.
        // Scoped to THIS connection's verified TCP source (ephemeral port
        // included), so an old connection still draining through the reconnect
        // cannot consume the exemption meant for the new session.
        //
        // Deliberately placed AFTER the tie-break above confirms
        // `keep_connection`, not alongside the rest of this candidate's
        // bookkeeping earlier in this function: a duplicate inbound candidate
        // that loses the tie-break never becomes the peer's live connection,
        // so arming any earlier would strand the exemption on its own
        // dropped ephemeral port while leaving the surviving connection's own
        // session unarmed -- silently failing the `from_current_session`
        // gate for every subsequent FullSync it delivers. Mirrors the
        // outbound arm-after-finalize ordering in
        // `finalize_new_outbound_connection`.
        //
        // `keep_connection` only proves this candidate won at the moment the
        // compare-and-publish above resolved; a concurrent accept/finalize
        // can still supersede it before this `.await` completes.
        // `connection_arc` is passed through so the registry can revalidate
        // it is still the peer's current connection immediately before
        // mutating shared state, and decline to arm otherwise.
        if let Some(node_id) = node_id_opt {
            registry
                .arm_sequence_reset_for_new_session(
                    peer_state_addr,
                    node_id,
                    peer_addr,
                    &peer_id,
                    &connection_arc,
                )
                .await;
        }

        // The ephemeral TCP source address alias (when it differs from
        // `peer_state_addr`) is written as part of the SAME guarded,
        // revalidated operation as the `peer_state_addr` alias itself —
        // either inside `finish_indexing_accepted_connection` (the
        // `AcceptIncoming`/`ReplaceExisting` arms above) or, for the
        // no-existing-connection fast path, immediately alongside
        // `add_connection_by_peer_id` in the `None` arm above. There must be
        // no unconditional alias write here, outside those guarded bodies:
        // a concurrent evict/supersede of `connection_arc` landing after
        // `keep_connection` was decided but before an unconditional write
        // here would resurrect a stale ephemeral alias for an
        // already-evicted, already-aborted connection — the review finding
        // this closes.

        debug!(
            node_id = %sender_node_id,
            peer_addr = %peer_addr,
            "Added incoming TLS connection to pool for bidirectional communication"
        );
        (
            connection_arc.correlation.clone(),
            connection_arc,
            client_only_session,
        )
    };

    let mut streaming_state = crate::protocol::StreamingState::new();

    // Process the initial message with correlation ID if present
    // We can safely unwrap here because the error case was handled by the match block above (returning early)
    if let Err(e) = crate::protocol::process_read_result_with_instance(
        msg_result.unwrap(),
        &mut streaming_state,
        &registry,
        peer_addr,
        // Inbound: the remote client's own TCP source is already unique per
        // connection, so it doubles as the R-11 session discriminator.
        peer_addr,
        Some(connection_instance_id),
        response_correlation.as_ref().map(|c| c.as_ref()),
        Some(&response_connection),
        Some(&peer_id),
    )
    .await
    {
        warn!(error = %e, "Failed to process initial TLS message - connection will be closed");
        // R-6: release the IO task from the handoff wait even on this error
        // path (no first-frame state to hand; it falls back to a fresh state
        // and exits via the connection close).
        streaming_state_handoff.ready.notify_one();
        if peer_addr != peer_state_addr
            && !registry
                .connection_pool
                .connections_by_addr
                .contains_sync(&peer_addr)
        {
            registry.clear_peer_capabilities(&peer_addr);
        }
        if let Some(session) = client_only_session {
            registry
                .release_client_only_session(&peer_id, session)
                .await;
        }
        return ConnectionCloseOutcome::Normal { node_id: None };
    }

    // R-6: hand the first-frame StreamingState to the IO task so a multi-chunk
    // StreamStart that began as the connection's first frame is continued by
    // the IO task (not rejected as "unknown stream_id" against a fresh state).
    {
        let mut cell = streaming_state_handoff
            .cell
            .lock()
            .expect("streaming state handoff cell poisoned");
        *cell = Some(streaming_state);
    }
    streaming_state_handoff.ready.notify_one();

    // Continue processing via the IO task; wait for it to exit.
    if let Some(handle) = response_connection.stream_handle.as_ref() {
        handle.wait_for_exit().await;
    }

    if response_connection
        .stream_handle
        .as_ref()
        .is_some_and(|handle| handle.exited_orderly())
    {
        debug!(peer_addr = %peer_addr, sender_node_id = %sender_node_id,
            "incoming TLS connection handler loop exited after an orderly close");
    } else {
        warn!(peer_addr = %peer_addr, sender_node_id = %sender_node_id,
            "📤 Incoming TLS connection handler loop exited - peer may need reconnection");
    }
    if peer_addr != peer_state_addr
        && !registry
            .connection_pool
            .connections_by_addr
            .contains_sync(&peer_addr)
    {
        registry.clear_peer_capabilities(&peer_addr);
    }
    if let Some(session) = client_only_session {
        registry
            .release_client_only_session(&peer_id, session)
            .await;
    }
    ConnectionCloseOutcome::Normal {
        node_id: Some(sender_node_id),
    }
}

/// Result type for message reading that can handle gossip, actor, and streaming messages
#[derive(Debug)]
pub(crate) enum MessageReadResult {
    /// A connection-local route binding was accepted. It carries no application
    /// message and is deliberately invisible to actor dispatch.
    RouteBound,
    Gossip(RegistryMessage, Option<u32>),
    AskRaw {
        correlation_id: u32,
        payload: AlignedBytes,
    },
    Response {
        correlation_id: u32,
        payload: AlignedBytes,
    },
    /// A peer explicitly declined to answer an ask (see
    /// `framing::ask_nack_reason`). Delivered to the waiter's correlation
    /// slot as an immediate typed error instead of a payload.
    AskNack {
        correlation_id: u32,
        reason: crate::framing::AskNackReason,
    },
    Raw(bytes::Bytes),
    PubSub {
        payload: AlignedBytes,
    },
    Actor {
        msg_type: u8,
        correlation_id: u32,
        actor_id: u64,
        type_hash: u32,
        /// Optional stable caller-controlled identity carried in the
        /// uncompact ActorAsk header. Tells and legacy asks carry `None`.
        request_id: Option<u64>,
        schema_hash: Option<u64>,
        payload: AlignedBytes,
    },
    Streaming {
        msg_type: u8,
        correlation_id: u32,
        schema_hash: Option<u64>,
        stream_header: crate::StreamHeader,
        chunk_data: bytes::Bytes,
    },
    /// Cold-path V5 stream cancellation. It carries no application payload.
    StreamAbort {
        stream_id: u64,
        reason: u32,
    },
    /// Fast-path direct ask (bypasses actor message handler)
    DirectAsk {
        correlation_id: u32,
        /// Stable, caller-controlled, guaranteed-nonzero identity (see
        /// `framing::write_direct_ask_header`), independent of
        /// `correlation_id` (which is a connection-local slot recycled on
        /// every reconnect). Not yet consumed downstream -- there is no
        /// application dispatcher for DirectAsk today (every request is
        /// NACKed, see `protocol::process_read_result`) -- but it is on the
        /// wire, parsed, and fail-closed validated so it's available once
        /// one exists.
        request_id: u64,
        payload: AlignedBytes,
    },
    /// Fast-path direct response
    DirectResponse {
        correlation_id: u32,
        payload: AlignedBytes,
    },
}

/// Answer a raw (unaddressed) `Ask`: it carries opaque bytes with no
/// actor_id/type_hash, so there is no per-actor handler to route to the way
/// `ActorAsk` routes through `AskDisposition` (see registry.rs) -- a raw ask
/// has no production semantics at all. The command-processor echo below
/// (`connection_pool::process_mock_request_payload` -- ECHO:/REVERSE:/
/// COUNT:/HASH:, falling back to a byte-count/content acknowledgement) is
/// test/benchmark scaffolding for exercising the raw-ask wire path without a
/// registered actor; it must never answer a real caller with a fabricated
/// transformation of its own request -- that is worse than the timeout it
/// would otherwise cause, not better (the same class of wrongness as the
/// DirectAsk echo deleted elsewhere in this batch). Production answers
/// `AskNackReason::NoDispatcher` instead: `debug_assertions` is deliberately
/// not part of this gate, since that is what made debug and release diverge
/// in the first place (the standing P0 -- see `handle_raw_ask_no_dispatcher`).
pub(crate) async fn handle_raw_ask_request(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    payload: &[u8],
) {
    #[cfg(any(test, feature = "test-helpers"))]
    {
        let response = if std::env::var("ICANACT_REMOTE_TYPED_ECHO").is_ok() && payload.len() >= 8 {
            payload.to_vec()
        } else {
            crate::connection_pool::process_mock_request_payload(payload)
        };

        let conn = {
            let pool = &registry.connection_pool;
            pool.get_connection_by_addr(&peer_addr)
        };

        if let Some(conn) = conn {
            if let Some(ref stream_handle) = conn.stream_handle {
                let header = match crate::framing::try_write_ask_response_header(
                    crate::MessageType::Response,
                    correlation_id,
                    response.len(),
                ) {
                    Ok(header) => header,
                    Err(e) => {
                        warn!(peer = %peer_addr, error = %e, "Ask response too large to frame");
                        return;
                    }
                };

                if let Err(e) = stream_handle
                    .write_header_and_payload_control(
                        bytes::Bytes::copy_from_slice(&header),
                        bytes::Bytes::from(response),
                    )
                    .await
                {
                    warn!(peer = %peer_addr, error = %e, "Failed to send Ask response");
                } else {
                    // Intentionally quiet: this is the hot-path and can spam logs in benchmarks.
                }
            } else {
                warn!(peer = %peer_addr, "No stream handle for Ask response");
            }
        } else {
            warn!(peer = %peer_addr, "No connection found for Ask response");
        }
    }
    #[cfg(not(any(test, feature = "test-helpers")))]
    {
        let _ = payload;
        handle_raw_ask_no_dispatcher(registry, peer_addr, correlation_id).await;
    }
}

/// A raw (unaddressed) ask has no production dispatcher at all -- see
/// `handle_raw_ask_request`'s doc. Split out so it's unconditionally
/// compiled and can be exercised directly by a test: `cargo test` always
/// runs in the dev profile with `cfg(test)` active, so the
/// `#[cfg(not(any(test, feature = "test-helpers")))]` branch above can never
/// itself execute under `cargo test` (see
/// `raw_ask_with_no_dispatcher_nacks_instead_of_silence`, and
/// `tests/bad_client_stress.rs::raw_ask_nacks_in_a_true_release_build` for
/// direct evidence from an actual `--release` binary).
///
/// `#[allow(dead_code)]`: when the library is linked into an external test
/// binary that enables `feature = "test-helpers"` (as CI does via
/// `--all-features`), `cfg(test)` is false for that copy of the library (it
/// isn't the crate's own `--lib` test target), so both this function's only
/// production call site (excluded, since test-helpers turns the mock branch
/// on) and its unit test (excluded, `#[cfg(test)]`) are absent from that
/// specific build -- there is nothing left calling it there.
#[allow(dead_code)]
pub(crate) async fn handle_raw_ask_no_dispatcher(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
) {
    send_ask_nack(
        registry,
        peer_addr,
        correlation_id,
        crate::framing::AskNackReason::NoDispatcher,
    )
    .await;
}

/// Send a response back to the peer for a streaming ask request.
/// This is called after handle_actor_message returns with a response.
/// Uses send_response_auto_bytes to preserve zero-copy streaming for large responses.
pub(crate) async fn send_streaming_response(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    response: bytes::Bytes,
) {
    let pool = &registry.connection_pool;

    // IMPORTANT: Look up by peer_id first, then fall back to peer_addr
    // For responses, we prefer OUTBOUND connection, but will use INBOUND if that's all we have
    // (both connections use the same TCP wire - responses go back on the same connection)
    let mut conn_opt: Option<Arc<crate::connection_pool::LockFreeConnection>> = None;
    if let Some(peer_id) = pool.get_peer_id_by_addr(&peer_addr) {
        // Get connection by peer_id - this returns the best available connection
        let conn = pool.get_connection_by_peer_id(&peer_id);

        // For responses, we prefer OUTBOUND connection over INBOUND
        // because we typically have an outbound connection for ongoing communication
        if let Some(ref c) = conn {
            if c.direction == crate::connection_pool::ConnectionDirection::Outbound {
                conn_opt = Some(c.clone());
            } else {
                // We only have an inbound connection
                // That's OK! The inbound connection is the same TCP wire, just from the peer's perspective
                // Responses will go back on the same TCP connection
                conn_opt = Some(c.clone());
            }
        }
    } else {
        conn_opt = pool.get_connection_by_addr(&peer_addr);
    };

    if let Some(conn) = conn_opt {
        if let Some(ref stream_handle) = conn.stream_handle {
            // Streaming responses always use the streaming protocol.
            if let Err(e) = stream_handle
                .stream_response_bytes(response, correlation_id)
                .await
            {
                warn!(peer = %peer_addr, error = %e, correlation_id = correlation_id, "Failed to send streaming response");
            } else {
                // Intentionally quiet: this is the hot-path and can spam logs in benchmarks.
            }
        } else {
            // No stream writer available on this connection; fall back to inline response.
            send_inline_response(registry, peer_addr, correlation_id, response).await;
        }
    } else {
        warn!(peer = %peer_addr, correlation_id = correlation_id, "No connection found for streaming response");
    }
}

/// Send a response back to the peer for a non-streaming ask request.
/// Always uses the inline write queue (never streaming).
pub(crate) async fn send_inline_response(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    response: bytes::Bytes,
) {
    let pool = &registry.connection_pool;
    if let Some(conn) = pool.get_existing_connection(peer_addr) {
        if let Err(e) = conn.send_response_bytes(correlation_id, response).await {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id = correlation_id,
                "Failed to send inline response"
            );
        }
    } else {
        warn!(
            peer = %peer_addr,
            correlation_id = correlation_id,
            "No connection found for inline response"
        );
    }
}

/// Send an ask NACK back to the peer: the ask could not be answered with
/// data (see `crate::framing::AskNackReason`). Same connection lookup as
/// `send_inline_response`, so a NACK is delivered on whatever connection a
/// real response would have used.
pub(crate) async fn send_ask_nack(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    reason: crate::framing::AskNackReason,
) {
    let pool = &registry.connection_pool;
    if let Some(conn) = pool.get_existing_connection(peer_addr) {
        if let Err(e) = conn.send_ask_nack(correlation_id, reason).await {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id = correlation_id,
                "Failed to send ask NACK"
            );
        }
    } else {
        warn!(
            peer = %peer_addr,
            correlation_id = correlation_id,
            "No connection found for ask NACK"
        );
    }
}

/// Send a response back to the peer for a non-streaming ask request using aligned bytes.
pub(crate) async fn send_inline_response_aligned(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    response: crate::AlignedBytes,
) {
    send_inline_response(registry, peer_addr, correlation_id, response.into_bytes()).await;
}

/// Send a pooled response back to the peer for an ask request.
/// This keeps rkyv payloads zero-copy by writing the pooled buffer directly.
pub(crate) async fn send_pooled_response(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    payload: crate::typed::PooledPayload,
    prefix: Option<[u8; 16]>,
    payload_len: usize,
) {
    let pool = &registry.connection_pool;
    if let Some(conn) = pool.get_existing_connection(peer_addr) {
        if let Err(e) = conn
            .send_response_pooled(correlation_id, payload, prefix, payload_len)
            .await
        {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id = correlation_id,
                "Failed to send pooled response"
            );
        }
    } else {
        warn!(
            peer = %peer_addr,
            correlation_id = correlation_id,
            "No connection found for pooled response"
        );
    }
}

#[allow(dead_code)]
pub(crate) async fn handle_response_message(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    payload: crate::AlignedBytes,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
) {
    let authenticated_peer_id = response_correlation.and_then(|tracker| {
        registry
            .connection_pool
            .peer_id_for_correlation_tracker(tracker)
    });
    handle_response_message_with_peer(
        registry,
        peer_addr,
        correlation_id,
        payload,
        response_correlation,
        authenticated_peer_id.as_ref(),
    )
    .await;
}

pub(crate) async fn handle_response_message_with_peer(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    payload: crate::AlignedBytes,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
    authenticated_peer_id: Option<&crate::PeerId>,
) {
    let mut payload = Some(payload);
    let authenticated_peer_arc = authenticated_peer_id.map(|peer| Arc::new(peer.clone()));

    if let Some(correlation) = response_correlation {
        if correlation.complete_attributed(
            correlation_id,
            &mut payload,
            authenticated_peer_arc.as_ref(),
        ) {
            return;
        }
    }

    let pool = &registry.connection_pool;

    // First, try to deliver via connection's embedded correlation tracker —
    // never crossing to a different authenticated peer occupying `peer_addr`,
    // and never letting an unauthenticated frame (`authenticated_peer_id == None`)
    // complete an authenticated peer's tracker (REMOTE-3).
    let addr_conn = pool.get_connection_by_addr(&peer_addr);
    if let Some(ref conn) = addr_conn {
        let identity_ok = match authenticated_peer_id {
            Some(authed) => pool.connection_identity_matches_peer(conn, authed),
            None => conn.authenticated_peer_id.is_none(),
        };
        if identity_ok
            && let Some(ref correlation) = conn.correlation
            && correlation.complete_attributed(
                correlation_id,
                &mut payload,
                authenticated_peer_arc.as_ref(),
            )
        {
            return;
        }
    }

    // FALLBACK: Use shared correlation tracker strictly by authenticated
    // peer_id — never widen `None` via unauthenticated `addr_to_peer_id` or
    // `addr_conn.authenticated_peer_id` (REMOTE-3).
    if let Some(peer_id) = authenticated_peer_id {
        if let Some(correlation) = pool.get_shared_correlation_tracker(peer_id) {
            if correlation.complete_attributed(
                correlation_id,
                &mut payload,
                authenticated_peer_arc.as_ref(),
            ) {
                return;
            }
        }
    }

    // No tier claimed this correlation_id -- the ask it was meant for has
    // already timed out and been evicted, or this is spurious traffic.
    registry.note_unmatched_response();
}

/// Deliver an ask NACK to whichever correlation tracker is waiting on
/// `correlation_id`. Mirrors `handle_response_message`'s three-tier lookup
/// (connection-scoped tracker, then the connection's embedded tracker, then
/// the shared-by-peer-id fallback) exactly, but completes the slot with
/// `complete_nack` so the waiter resolves to `Err(GossipError::AskNacked)`
/// immediately instead of the response payload path.
#[allow(dead_code)]
pub(crate) async fn handle_response_nack_message(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    reason: crate::framing::AskNackReason,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
) {
    let authenticated_peer_id = response_correlation.and_then(|tracker| {
        registry
            .connection_pool
            .peer_id_for_correlation_tracker(tracker)
    });
    handle_response_nack_message_with_peer(
        registry,
        peer_addr,
        correlation_id,
        reason,
        response_correlation,
        authenticated_peer_id.as_ref(),
    )
    .await;
}

pub(crate) async fn handle_response_nack_message_with_peer(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    correlation_id: u32,
    reason: crate::framing::AskNackReason,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
    authenticated_peer_id: Option<&crate::PeerId>,
) {
    if let Some(correlation) = response_correlation {
        if correlation.complete_nack(correlation_id, reason) {
            return;
        }
    }

    let pool = &registry.connection_pool;

    let addr_conn = pool.get_connection_by_addr(&peer_addr);
    if let Some(ref conn) = addr_conn {
        let identity_ok = match authenticated_peer_id {
            Some(authed) => pool.connection_identity_matches_peer(conn, authed),
            None => conn.authenticated_peer_id.is_none(),
        };
        if identity_ok
            && let Some(ref correlation) = conn.correlation
            && correlation.complete_nack(correlation_id, reason)
        {
            return;
        }
    }

    // Never widen `None` via unauthenticated `addr_to_peer_id` or
    // `addr_conn.authenticated_peer_id` (REMOTE-3).
    if let Some(peer_id) = authenticated_peer_id {
        if let Some(correlation) = pool.get_shared_correlation_tracker(peer_id) {
            if correlation.complete_nack(correlation_id, reason) {
                return;
            }
        }
    }

    // No tier claimed this correlation_id -- the ask it was meant for has
    // already timed out and been evicted, or this is spurious traffic.
    registry.note_unmatched_response();
}

/// Parse a complete V5 frame. The control word owns kind and body length, so
/// every inline payload offset is fixed by its kind rather than a type byte.
pub(crate) fn parse_message_from_pooled_buffer(
    buffer: crate::PooledAlignedBuffer,
    msg_len: usize,
) -> Result<MessageReadResult> {
    parse_message_from_pooled_buffer_with_routes(buffer, msg_len, None)
}

/// Parse a V5 frame with the route bindings owned by its transport connection.
/// Passing no table is only valid for the pre-connection TLS identification
/// read, where route frames are forbidden.
pub(crate) fn parse_message_from_pooled_buffer_with_routes(
    buffer: crate::PooledAlignedBuffer,
    msg_len: usize,
    routes: Option<&crate::route_interning::RouteTable>,
) -> Result<MessageReadResult> {
    let control = crate::framing::decode_control(
        buffer.as_ref()[..crate::framing::LENGTH_PREFIX_LEN]
            .try_into()
            .expect("frame contains control word"),
    )
    .ok_or_else(|| invalid_v5_frame("unknown wire kind"))?;
    if control.body_len != msg_len {
        return Err(invalid_v5_frame("control/body length mismatch"));
    }
    let body = &buffer.as_ref()[crate::framing::LENGTH_PREFIX_LEN..];
    let body_len = msg_len;
    let raw = |buffer| {
        MessageReadResult::Raw(Bytes::from_owner(buffer).slice(crate::framing::LENGTH_PREFIX_LEN..))
    };
    let aligned = |buffer, offset, len| AlignedBytes::from_pooled_buffer_range(buffer, offset, len);

    match control.kind {
        crate::framing::WireKind::ActorTell => {
            if body.len() < crate::framing::ACTOR_TELL_HEADER_LEN {
                return Err(invalid_v5_frame("truncated actor tell"));
            }
            let actor_id = u64::from_be_bytes(body[..8].try_into().unwrap());
            let type_hash = u32::from_be_bytes(body[8..12].try_into().unwrap());
            Ok(MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorTell as u8,
                correlation_id: 0,
                actor_id,
                type_hash,
                request_id: None,
                schema_hash: None,
                payload: aligned(
                    buffer,
                    crate::framing::ACTOR_TELL_FRAME_HEADER_LEN,
                    body_len - crate::framing::ACTOR_TELL_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::ActorAsk => {
            if body.len() < crate::framing::ACTOR_ASK_HEADER_LEN {
                return Err(invalid_v5_frame("truncated actor ask"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            if correlation_id == 0 {
                return Err(invalid_v5_frame("actor ask has zero correlation id"));
            }
            let actor_id = u64::from_be_bytes(body[4..12].try_into().unwrap());
            let type_hash = u32::from_be_bytes(body[12..16].try_into().unwrap());
            if body[24..28].iter().any(|byte| *byte != 0) {
                return Err(invalid_v5_frame("noncanonical actor ask padding"));
            }
            let request_id = u64::from_be_bytes(body[16..24].try_into().unwrap());
            Ok(MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorAsk as u8,
                correlation_id,
                actor_id,
                type_hash,
                request_id: (request_id != 0).then_some(request_id),
                schema_hash: None,
                payload: aligned(
                    buffer,
                    crate::framing::ACTOR_ASK_FRAME_HEADER_LEN,
                    body_len - crate::framing::ACTOR_ASK_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::RouteBind => {
            if body.len() != crate::framing::ROUTE_BIND_HEADER_LEN {
                return Err(invalid_v5_frame("invalid route bind length"));
            }
            let route_slot = u32::from_be_bytes(body[..4].try_into().unwrap());
            let actor_id = u64::from_be_bytes(body[4..12].try_into().unwrap());
            let type_hash = u32::from_be_bytes(body[12..16].try_into().unwrap());
            if body[16..20].iter().any(|byte| *byte != 0) {
                return Err(invalid_v5_frame("noncanonical route bind padding"));
            }
            let routes =
                routes.ok_or_else(|| invalid_v5_frame("route bind before connection setup"))?;
            if !routes.bind(
                route_slot,
                crate::route_interning::RouteKey {
                    actor_id,
                    type_hash,
                },
            ) {
                return Err(invalid_v5_frame("conflicting route bind"));
            }
            Ok(MessageReadResult::RouteBound)
        }
        crate::framing::WireKind::RoutedActorAsk => {
            if body.len() < crate::framing::ROUTED_ACTOR_ASK_HEADER_LEN {
                return Err(invalid_v5_frame("truncated routed actor ask"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            if correlation_id == 0 {
                return Err(invalid_v5_frame("routed actor ask has zero correlation id"));
            }
            let route_slot = u32::from_be_bytes(body[4..8].try_into().unwrap());
            if body[8..12].iter().any(|byte| *byte != 0) {
                return Err(invalid_v5_frame("noncanonical routed ask padding"));
            }
            let routes =
                routes.ok_or_else(|| invalid_v5_frame("routed ask before connection setup"))?;
            let route = routes
                .resolve(route_slot)
                .ok_or_else(|| invalid_v5_frame("unknown route slot"))?;
            Ok(MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorAsk as u8,
                correlation_id,
                actor_id: route.actor_id,
                type_hash: route.type_hash,
                request_id: None,
                schema_hash: None,
                payload: aligned(
                    buffer,
                    crate::framing::ROUTED_ACTOR_ASK_FRAME_HEADER_LEN,
                    body_len - crate::framing::ROUTED_ACTOR_ASK_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::Ask => {
            if body.len() < crate::framing::ASK_RESPONSE_HEADER_LEN {
                return Err(invalid_v5_frame("truncated ask"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            let offset = crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN;
            match decode_registry_message(&buffer.as_ref()[offset..]) {
                Ok(message) => Ok(MessageReadResult::Gossip(message, Some(correlation_id))),
                Err(_) => Ok(MessageReadResult::AskRaw {
                    correlation_id,
                    payload: aligned(
                        buffer,
                        offset,
                        body_len - crate::framing::ASK_RESPONSE_HEADER_LEN,
                    )?,
                }),
            }
        }
        crate::framing::WireKind::Response => {
            if body.len() < crate::framing::ASK_RESPONSE_HEADER_LEN {
                return Err(invalid_v5_frame("truncated response"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            if let Some(reason) = crate::framing::ask_nack_reason(body) {
                return Ok(MessageReadResult::AskNack {
                    correlation_id,
                    reason,
                });
            }
            Ok(MessageReadResult::Response {
                correlation_id,
                payload: aligned(
                    buffer,
                    crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN,
                    body_len - crate::framing::ASK_RESPONSE_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::DirectAsk => {
            if body.len() < crate::framing::DIRECT_ASK_HEADER_LEN {
                return Err(invalid_v5_frame("truncated direct ask"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            // Fail-closed: a DirectAsk without a stable, nonzero request_id
            // is rejected rather than silently accepted -- see
            // `framing::write_direct_ask_header`.
            let request_id = crate::framing::direct_ask_request_id(body)
                .ok_or_else(|| invalid_v5_frame("direct ask missing a nonzero request_id"))?;
            let payload = aligned(
                buffer,
                crate::framing::DIRECT_ASK_FRAME_HEADER_LEN,
                body_len - crate::framing::DIRECT_ASK_HEADER_LEN,
            )?;
            Ok(MessageReadResult::DirectAsk {
                correlation_id,
                request_id,
                payload,
            })
        }
        crate::framing::WireKind::DirectResponse => {
            if body.len() < crate::framing::DIRECT_ASK_HEADER_LEN {
                return Err(invalid_v5_frame("truncated direct response"));
            }
            let correlation_id = u32::from_be_bytes(body[..4].try_into().unwrap());
            let payload = aligned(
                buffer,
                crate::framing::DIRECT_ASK_FRAME_HEADER_LEN,
                body_len - crate::framing::DIRECT_ASK_HEADER_LEN,
            )?;
            Ok(MessageReadResult::DirectResponse {
                correlation_id,
                payload,
            })
        }
        crate::framing::WireKind::PubSub => {
            if body.len() < crate::framing::PUBSUB_HEADER_LEN {
                return Err(invalid_v5_frame("truncated pubsub"));
            }
            Ok(MessageReadResult::PubSub {
                payload: aligned(
                    buffer,
                    crate::framing::PUBSUB_FRAME_HEADER_LEN,
                    body_len - crate::framing::PUBSUB_HEADER_LEN,
                )?,
            })
        }
        crate::framing::WireKind::Gossip => {
            if body.len() < crate::framing::GOSSIP_HEADER_LEN {
                return Err(invalid_v5_frame("truncated gossip"));
            }
            // Strict: kind 0 is registry gossip only. Raw tells have their own
            // kind (`RawTell`), so there is no raw fallback to guess at here.
            match decode_registry_message(
                &buffer.as_ref()[crate::framing::GOSSIP_FRAME_HEADER_LEN..],
            ) {
                Ok(message) => Ok(MessageReadResult::Gossip(message, None)),
                Err(_) => Err(invalid_v5_frame("undecodable gossip")),
            }
        }
        // No structured header and no decode attempt: the body is the
        // caller's bytes at any length, including zero.
        crate::framing::WireKind::RawTell => Ok(raw(buffer)),
        crate::framing::WireKind::StreamStart => {
            if body.len() < crate::framing::STREAM_REQUEST_START_HEADER_LEN {
                return Err(invalid_v5_frame("truncated stream start"));
            }
            let stream_id = u32::from_be_bytes(body[..4].try_into().unwrap()) as u64;
            let correlation_id = u32::from_be_bytes(body[4..8].try_into().unwrap());
            let total_size = u32::from_be_bytes(body[8..12].try_into().unwrap()) as u64;
            let actor_id = u64::from_be_bytes(body[12..20].try_into().unwrap());
            let type_hash = u32::from_be_bytes(body[20..24].try_into().unwrap());
            let chunk_start = crate::framing::STREAM_REQUEST_START_FRAME_HEADER_LEN;
            let chunk_data = Bytes::from_owner(buffer).slice(chunk_start..);
            Ok(MessageReadResult::Streaming {
                msg_type: crate::MessageType::StreamStart as u8,
                correlation_id,
                schema_hash: None,
                stream_header: crate::StreamHeader {
                    stream_id,
                    total_size,
                    chunk_size: chunk_data.len() as u32,
                    chunk_index: 0,
                    type_hash,
                    actor_id,
                },
                chunk_data,
            })
        }
        crate::framing::WireKind::StreamResponseStart => {
            if body.len() < crate::framing::STREAM_RESPONSE_START_HEADER_LEN {
                return Err(invalid_v5_frame("truncated stream response start"));
            }
            let stream_id = u32::from_be_bytes(body[..4].try_into().unwrap()) as u64;
            let correlation_id = u32::from_be_bytes(body[4..8].try_into().unwrap());
            let total_size = u32::from_be_bytes(body[8..12].try_into().unwrap()) as u64;
            let chunk_start = crate::framing::STREAM_RESPONSE_START_FRAME_HEADER_LEN;
            let chunk_data = Bytes::from_owner(buffer).slice(chunk_start..);
            Ok(MessageReadResult::Streaming {
                msg_type: crate::MessageType::StreamResponseStart as u8,
                correlation_id,
                schema_hash: None,
                stream_header: crate::StreamHeader {
                    stream_id,
                    total_size,
                    chunk_size: chunk_data.len() as u32,
                    chunk_index: 0,
                    type_hash: 0,
                    actor_id: 0,
                },
                chunk_data,
            })
        }
        crate::framing::WireKind::StreamData | crate::framing::WireKind::StreamResponseData => {
            if body.len() < crate::framing::STREAM_DATA_HEADER_LEN {
                return Err(invalid_v5_frame("truncated stream data"));
            }
            let stream_id = u32::from_be_bytes(body[..4].try_into().unwrap()) as u64;
            let chunk_index = u32::from_be_bytes(body[4..8].try_into().unwrap());
            let chunk_start = crate::framing::STREAM_DATA_FRAME_HEADER_LEN;
            let chunk_data = Bytes::from_owner(buffer).slice(chunk_start..);
            Ok(MessageReadResult::Streaming {
                msg_type: if control.kind == crate::framing::WireKind::StreamData {
                    crate::MessageType::StreamData as u8
                } else {
                    crate::MessageType::StreamResponseData as u8
                },
                correlation_id: 0,
                schema_hash: None,
                stream_header: crate::StreamHeader {
                    stream_id,
                    total_size: 0,
                    chunk_size: chunk_data.len() as u32,
                    chunk_index,
                    type_hash: 0,
                    actor_id: 0,
                },
                chunk_data,
            })
        }
        crate::framing::WireKind::StreamAbort => {
            if body.len() != crate::framing::STREAM_DATA_HEADER_LEN {
                return Err(invalid_v5_frame("invalid stream abort length"));
            }
            Ok(MessageReadResult::StreamAbort {
                stream_id: u32::from_be_bytes(body[..4].try_into().unwrap()) as u64,
                reason: u32::from_be_bytes(body[4..8].try_into().unwrap()),
            })
        }
    }
}

fn invalid_v5_frame(message: &str) -> GossipError {
    GossipError::Network(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        message,
    ))
}

/// Read one complete V5 frame for the synchronous TLS connection path.
pub(crate) async fn read_message_from_tls_reader<R>(
    reader: &mut R,
    max_message_size: usize,
    aligned_pool: Option<&Arc<crate::AlignedBytesPool>>,
) -> Result<MessageReadResult>
where
    R: AsyncReadExt + Unpin,
{
    let mut control = [0u8; crate::framing::LENGTH_PREFIX_LEN];
    // Read the prefix by hand so EOF with zero bytes consumed (the peer's
    // orderly close before its first frame) stays distinguishable from a
    // truncated prefix.
    let mut filled = 0;
    while filled < control.len() {
        match reader.read(&mut control[filled..]).await? {
            0 => return Err(crate::connection_pool::eof_in_length_prefix(filled)),
            n => filled += n,
        }
    }
    let decoded = crate::framing::decode_control(control)
        .ok_or_else(|| invalid_v5_frame("unknown wire kind"))?;
    let empty_allowed = decoded.kind == crate::framing::WireKind::RawTell;
    if (!empty_allowed && decoded.body_len == 0) || decoded.body_len > max_message_size {
        return Err(GossipError::MessageTooLarge {
            size: decoded.body_len,
            max: max_message_size,
        });
    }
    let pool = aligned_pool
        .cloned()
        .unwrap_or_else(|| Arc::new(crate::AlignedBytesPool::default()));
    // C-06c (REM-READ-P1-03): pre-identification inbound first-frame read
    // starts at <= 64 KiB and grows incrementally only as body bytes arrive,
    // preventing a 4-byte length prefix from triggering a 10 MiB allocation on
    // half-open connections before the Sybil connection cap runs.
    const INITIAL_FIRST_FRAME_ALLOC_CAP: usize = 64 * 1024;
    let total_len = crate::framing::LENGTH_PREFIX_LEN + decoded.body_len;
    let initial_len = total_len.min(INITIAL_FIRST_FRAME_ALLOC_CAP);
    let mut buffer = crate::PooledAlignedBuffer::with_len(initial_len, pool);
    buffer.as_mut_slice()[..crate::framing::LENGTH_PREFIX_LEN].copy_from_slice(&control);
    if total_len <= INITIAL_FIRST_FRAME_ALLOC_CAP {
        reader
            .read_exact(&mut buffer.as_mut_slice()[crate::framing::LENGTH_PREFIX_LEN..])
            .await?;
    } else {
        let mut read = crate::framing::LENGTH_PREFIX_LEN;
        while read < total_len {
            if read >= buffer.as_ref().len() {
                let doubled = buffer
                    .as_ref()
                    .len()
                    .saturating_mul(2)
                    .max(INITIAL_FIRST_FRAME_ALLOC_CAP);
                let next_len = doubled
                    .min(total_len)
                    .max(read.saturating_add(1).min(total_len));
                buffer.grow_to(next_len);
            }
            let n = reader.read(&mut buffer.as_mut_slice()[read..]).await?;
            if n == 0 {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "early eof while reading initial TLS frame body",
                )));
            }
            read += n;
        }
    }
    parse_message_from_pooled_buffer(buffer, decoded.body_len)
}

#[cfg(test)]
mod framing_tests {
    use super::{
        MessageReadResult, handle_raw_ask_no_dispatcher,
        parse_message_from_pooled_buffer_with_routes, read_message_from_tls_reader,
    };
    use crate::{MessageType, framing, registry::RegistryMessage};
    use std::net::SocketAddr;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_frame(frame: Vec<u8>) -> MessageReadResult {
        let (mut writer, mut reader) = tokio::io::duplex(1024);
        tokio::spawn(async move {
            writer.write_all(&frame).await.unwrap();
        });
        read_message_from_tls_reader(&mut reader, 1024 * 1024, None)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn first_frame_exposes_only_initialized_storage_across_partial_reads() {
        let frame = framing::write_stream_abort_header(7, 9);
        let mut reader = crate::aligned::InitializedReadProbe::new(frame.to_vec());
        assert!(matches!(
            read_message_from_tls_reader(&mut reader, 1024, None)
                .await
                .unwrap(),
            MessageReadResult::StreamAbort {
                stream_id: 7,
                reason: 9
            }
        ));
        let mut truncated =
            crate::aligned::InitializedReadProbe::new(frame[..frame.len() - 1].to_vec());
        assert!(
            read_message_from_tls_reader(&mut truncated, 1024, None)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn first_frame_reader_accepts_zero_byte_raw_tell() {
        let control = framing::try_encode_control(framing::WireKind::RawTell, 0)
            .expect("zero-byte RawTell control word must encode");
        let parsed = read_frame(control.to_vec()).await;
        match parsed {
            MessageReadResult::Raw(bytes) => assert!(bytes.is_empty()),
            other => panic!("expected empty RawTell, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn handle_response_message_with_peer_never_falls_back_to_foreign_peer() {
        let registry = std::sync::Arc::new(crate::registry::GossipRegistry::<()>::new(
            "127.0.0.1:41020".parse().unwrap(),
            crate::GossipConfig {
                key_pair: Some(crate::KeyPair::new_for_testing("r4-resp-local")),
                ..Default::default()
            },
        ));
        let peer_a = crate::KeyPair::new_for_testing("r4-resp-peer-a").peer_id();
        let peer_b = crate::KeyPair::new_for_testing("r4-resp-peer-b").peer_id();
        let shared_addr: SocketAddr = "127.0.0.1:41021".parse().unwrap();

        let tracker_b = registry
            .connection_pool
            .get_or_create_correlation_tracker(&peer_b);
        let slot_b = tracker_b.allocate().expect("allocate ask slot for peer B");
        let corr_id = slot_b.id();
        let mut foreign_conn = crate::connection_pool::LockFreeConnection::new(
            shared_addr,
            crate::connection_pool::ConnectionDirection::Outbound,
        );
        foreign_conn.authenticated_peer_id = Some(peer_b.clone());
        foreign_conn.embedded_peer_id = Some(peer_b.clone());
        foreign_conn.correlation = Some(tracker_b.clone());
        let _ = registry
            .connection_pool
            .connections_by_addr
            .upsert_sync(shared_addr, std::sync::Arc::new(foreign_conn));
        registry
            .connection_pool
            .add_addr_to_peer_id(shared_addr, peer_b.clone());

        // Response authenticated as peer_a must NOT deliver to peer_b occupying shared_addr.
        let tracker_a = registry
            .connection_pool
            .get_or_create_correlation_tracker(&peer_a);
        let aligned_pool = std::sync::Arc::new(crate::AlignedBytesPool::default());
        super::handle_response_message_with_peer(
            &registry,
            shared_addr,
            corr_id,
            crate::AlignedBytes::from_pooled_slice(b"forged", aligned_pool.clone()),
            Some(&tracker_a),
            Some(&peer_a),
        )
        .await;

        // Same for NACKs.
        super::handle_response_nack_message_with_peer(
            &registry,
            shared_addr,
            corr_id,
            framing::AskNackReason::NoDispatcher,
            Some(&tracker_a),
            Some(&peer_a),
        )
        .await;

        // Peer B's correlation slot must still be unclaimed and completable by Peer B.
        let mut legit = Some(crate::AlignedBytes::from_pooled_slice(
            b"legit",
            aligned_pool,
        ));
        assert!(
            tracker_b.complete(corr_id, &mut legit),
            "peer_a response/NACK must never complete or NACK peer_b's in-flight ask via addr fallback"
        );
        drop(slot_b);
        registry.shutdown().await;
    }

    #[tokio::test]
    async fn handle_response_message_with_peer_attributes_and_blocks_unauthenticated_widening() {
        let registry = std::sync::Arc::new(crate::registry::GossipRegistry::<()>::new(
            "127.0.0.1:41022".parse().unwrap(),
            crate::GossipConfig {
                key_pair: Some(crate::KeyPair::new_for_testing("r4-resp-local-2")),
                ..Default::default()
            },
        ));
        let peer_b = crate::KeyPair::new_for_testing("r4-resp-peer-b-2").peer_id();
        let shared_addr: SocketAddr = "127.0.0.1:41023".parse().unwrap();

        let tracker_b = registry
            .connection_pool
            .get_or_create_correlation_tracker(&peer_b);
        let slot_b = tracker_b.allocate().expect("allocate ask slot for peer B");
        let corr_id = slot_b.id();
        let mut authed_conn = crate::connection_pool::LockFreeConnection::new(
            shared_addr,
            crate::connection_pool::ConnectionDirection::Outbound,
        );
        authed_conn.authenticated_peer_id = Some(peer_b.clone());
        authed_conn.embedded_peer_id = Some(peer_b.clone());
        authed_conn.correlation = Some(tracker_b.clone());
        let _ = registry
            .connection_pool
            .connections_by_addr
            .upsert_sync(shared_addr, std::sync::Arc::new(authed_conn));
        registry
            .connection_pool
            .add_addr_to_peer_id(shared_addr, peer_b.clone());

        let aligned_pool = std::sync::Arc::new(crate::AlignedBytesPool::default());

        // Unauthenticated (`None`) response/NACK must NOT widen via addr_to_peer_id
        // or conn.authenticated_peer_id to complete peer_b's slot (REMOTE-3).
        super::handle_response_message_with_peer(
            &registry,
            shared_addr,
            corr_id,
            crate::AlignedBytes::from_pooled_slice(b"unauth", aligned_pool.clone()),
            None,
            None,
        )
        .await;
        super::handle_response_nack_message_with_peer(
            &registry,
            shared_addr,
            corr_id,
            framing::AskNackReason::NoDispatcher,
            None,
            None,
        )
        .await;

        // Authenticated completion via Tier 3 (shared tracker) must preserve
        // certificate attribution so `into_attributed_result` succeeds.
        super::handle_response_message_with_peer(
            &registry,
            "127.0.0.1:41024".parse().unwrap(),
            corr_id,
            crate::AlignedBytes::from_pooled_slice(b"verified-reply", aligned_pool),
            None,
            Some(&peer_b),
        )
        .await;

        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            tracker_b.wait_for_response_no_timeout_outcome(corr_id),
        )
        .await
        .expect("timed out waiting for peer_b slot")
        .expect("peer_b slot must complete via attributed path");
        let _ = slot_b.disarm();
        let (answered_by, payload) = outcome
            .into_attributed_result()
            .expect("attributed completion must preserve PeerId");
        assert_eq!(answered_by, peer_b);
        assert_eq!(payload.as_ref(), b"verified-reply");
        registry.shutdown().await;
    }

    #[tokio::test]
    async fn read_message_from_tls_reader_grows_incrementally_above_64k() {
        // 160 KiB RawTell frame (> 64 KiB incremental cap) must decode intact.
        let body = vec![0xABu8; 160 * 1024];
        let control = framing::encode_control(framing::WireKind::RawTell, body.len());
        let (mut writer, mut reader) = tokio::io::duplex(16 * 1024);
        let write_body = body.clone();
        let writer_task = tokio::spawn(async move {
            writer.write_all(&control).await.unwrap();
            writer.write_all(&write_body).await.unwrap();
        });
        let msg = read_message_from_tls_reader(&mut reader, 1024 * 1024, None)
            .await
            .expect("large first frame should grow incrementally and succeed");
        writer_task.await.unwrap();
        match msg {
            MessageReadResult::Raw(bytes) => assert_eq!(bytes.as_ref(), body.as_slice()),
            other => panic!("expected Raw frame, got {other:?}"),
        }

        // A 4-byte prefix claiming 10 MiB followed by immediate EOF must fail
        // cleanly without allocating 10 MiB.
        let huge_control = framing::encode_control(framing::WireKind::RawTell, 10 * 1024 * 1024);
        let (mut writer, mut reader) = tokio::io::duplex(64);
        let pool = std::sync::Arc::new(crate::AlignedBytesPool::default());
        writer.write_all(&huge_control).await.unwrap();
        drop(writer);
        let err = read_message_from_tls_reader(&mut reader, 10 * 1024 * 1024, Some(&pool))
            .await
            .expect_err("truncated huge first frame must fail with EOF");
        assert!(matches!(err, crate::GossipError::Network(_)));
        let returned = pool.get_buffer(1);
        assert!(
            returned.capacity() <= 64 * 1024,
            "stalled huge prefix must not allocate > 64 KiB before body bytes arrive, got {}",
            returned.capacity()
        );
    }

    fn parse_with_routes(
        frame: &[u8],
        routes: &crate::route_interning::RouteTable,
    ) -> crate::Result<MessageReadResult> {
        let mut buffer = crate::PooledAlignedBuffer::with_len(
            frame.len(),
            std::sync::Arc::new(crate::AlignedBytesPool::default()),
        );
        buffer.as_mut_slice().copy_from_slice(frame);
        parse_message_from_pooled_buffer_with_routes(
            buffer,
            frame.len() - crate::framing::LENGTH_PREFIX_LEN,
            Some(routes),
        )
    }

    /// R6: the initial inbound read is wrapped in a connection-timeout. A peer
    /// that completes the handshake but never sends a first frame must cause the
    /// bounded read to elapse (so the handshake task can drop the connection)
    /// rather than hang forever. This mirrors the timeout guard applied to the
    /// first `read_message_from_tls_reader` call in handle_incoming_connection_tls.
    #[tokio::test(start_paused = true)]
    async fn first_read_times_out_when_peer_never_sends() {
        // `_writer` is kept alive so the stream stays open but idle (no data,
        // no EOF) — exactly the half-open case the timeout must defend against.
        let (_writer, mut reader) = tokio::io::duplex(1024);

        let timeout = std::time::Duration::from_secs(5);
        let result = tokio::time::timeout(
            timeout,
            read_message_from_tls_reader(&mut reader, 1024 * 1024, None),
        )
        .await;

        assert!(
            result.is_err(),
            "first read on an idle stream must elapse, not hang"
        );
    }

    /// R6: documents the inbound-handshake admission-gate contract used in the
    /// accept loop — permits are bounded, exhaustion rejects (try_acquire fails),
    /// and releasing a permit frees a slot for the next inbound handshake.
    #[tokio::test]
    async fn inbound_handshake_gate_caps_and_releases() {
        let gate = std::sync::Arc::new(tokio::sync::Semaphore::new(2));

        let p1 = gate.clone().try_acquire_owned().expect("slot 1");
        let p2 = gate.clone().try_acquire_owned().expect("slot 2");
        assert!(
            gate.clone().try_acquire_owned().is_err(),
            "third inbound handshake must be rejected when budget is exhausted"
        );

        // Releasing one permit (handshake finished) frees a slot.
        drop(p1);
        let _p3 = gate
            .clone()
            .try_acquire_owned()
            .expect("slot freed after a handshake completes");
        drop(p2);
    }

    #[tokio::test]
    async fn ask_raw_parses_with_padded_header() {
        let payload_bytes = b"hello";
        let header =
            framing::try_write_ask_response_header(MessageType::Ask, 42, payload_bytes.len())
                .unwrap();
        let mut frame = Vec::with_capacity(header.len() + payload_bytes.len());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(payload_bytes);

        match read_frame(frame).await {
            MessageReadResult::AskRaw {
                correlation_id,
                payload: body,
            } => {
                assert_eq!(correlation_id, 42);
                assert_eq!(body.as_ref(), payload_bytes);
            }
            _ => panic!("unexpected result"),
        }
    }

    #[tokio::test]
    async fn response_parses_with_padded_header() {
        let payload_bytes = b"world";
        let header =
            framing::try_write_ask_response_header(MessageType::Response, 7, payload_bytes.len())
                .unwrap();
        let mut frame = Vec::with_capacity(header.len() + payload_bytes.len());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(payload_bytes);

        match read_frame(frame).await {
            MessageReadResult::Response {
                correlation_id,
                payload: body,
            } => {
                assert_eq!(correlation_id, 7);
                assert_eq!(body.as_ref(), payload_bytes);
            }
            _ => panic!("unexpected result"),
        }
    }

    #[tokio::test]
    async fn ask_nack_header_parses_as_a_distinct_result_not_a_zero_length_response() {
        let header = framing::write_ask_nack_header(99, framing::AskNackReason::UnknownActor);

        match read_frame(header.to_vec()).await {
            MessageReadResult::AskNack {
                correlation_id,
                reason,
            } => {
                assert_eq!(correlation_id, 99);
                assert_eq!(reason, framing::AskNackReason::UnknownActor);
            }
            other => panic!("expected AskNack, got {other:?}"),
        }
    }

    /// Item 2 (standing P0, corrected): a raw (unaddressed) `Ask` has no
    /// production dispatcher -- `cargo test` always runs in the dev profile
    /// with `cfg(test)` active, so it can never itself exercise the
    /// `#[cfg(not(any(test, feature = "test-helpers")))]` branch of
    /// `handle_raw_ask_request`. This calls the unconditionally-compiled
    /// `handle_raw_ask_no_dispatcher` that branch delegates to directly,
    /// emulating what a release build does, and proves it sends a real NACK
    /// (not silence, and not a fabricated echo of the request) rather than
    /// merely asserting cfg-gate wiring. It does NOT prove the release
    /// binary compiles/links this path; only `cargo build --release` does
    /// that, and `tests/bad_client_stress.rs::raw_ask_nacks_in_a_true_release_build`
    /// is the direct evidence from an actual `--release` binary.
    #[tokio::test]
    async fn raw_ask_with_no_dispatcher_nacks_instead_of_silence() {
        let addr: SocketAddr = "127.0.0.1:19997".parse().unwrap();
        let config = crate::GossipConfig {
            key_pair: Some(crate::KeyPair::new_for_testing(
                "raw-ask-no-dispatcher-self",
            )),
            ..Default::default()
        };
        let registry = crate::registry::GossipRegistry::<()>::new(addr, config);

        let (io, mut peer_io) = tokio::io::duplex(256);
        let (stream_handle, _writer_task, _reader_task) =
            crate::connection_pool::LockFreeStreamHandle::new(
                io,
                addr,
                crate::connection_pool::ChannelId::Global,
                crate::connection_pool::BufferConfig::default(),
                None,
                None,
            );
        let mut conn = crate::connection_pool::LockFreeConnection::new(
            addr,
            crate::connection_pool::ConnectionDirection::Inbound,
        );
        conn.stream_handle = Some(std::sync::Arc::new(stream_handle));
        conn.set_state(crate::connection_pool::ConnectionState::Connected);
        let peer_id = crate::KeyPair::new_for_testing("raw-ask-no-dispatcher-peer").peer_id();
        registry.connection_pool.add_connection_by_peer_id(
            peer_id,
            addr,
            std::sync::Arc::new(conn),
        );

        let registry = std::sync::Arc::new(registry);
        handle_raw_ask_no_dispatcher(&registry, addr, 555).await;

        let mut frame = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN];
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            peer_io.read_exact(&mut frame),
        )
        .await
        .expect("a NACK must be sent immediately, not left to a timeout")
        .expect("peer must receive the NACK frame");

        let control = crate::framing::decode_control(frame[..4].try_into().unwrap())
            .expect("valid control word");
        assert_eq!(control.kind, crate::framing::WireKind::Response);
        assert_eq!(u32::from_be_bytes(frame[4..8].try_into().unwrap()), 555);
        assert_eq!(
            crate::framing::ask_nack_reason(&frame[4..]),
            Some(crate::framing::AskNackReason::NoDispatcher)
        );
    }

    /// Item 4, fail-closed: a DirectAsk frame with request_id == 0 (the
    /// wire's reserved "absent" sentinel -- see
    /// `framing::write_direct_ask_header`) must be rejected, not silently
    /// accepted with an ambiguous identity.
    #[test]
    fn direct_ask_with_zero_request_id_is_rejected() {
        let payload = b"PING";
        let header = framing::write_direct_ask_header(1, 0, payload.len());
        let mut frame = header.to_vec();
        frame.extend_from_slice(payload);

        let routes = crate::route_interning::RouteTable::new();
        assert!(
            parse_with_routes(&frame, &routes).is_err(),
            "a DirectAsk with request_id == 0 must be rejected, not parsed"
        );
    }

    fn raw_tell_frame(body: &[u8]) -> Vec<u8> {
        let mut frame = framing::encode_control(framing::WireKind::RawTell, body.len()).to_vec();
        frame.extend_from_slice(body);
        frame
    }

    fn gossip_frame(body: &[u8]) -> Vec<u8> {
        let mut frame = framing::encode_control(framing::WireKind::Gossip, body.len()).to_vec();
        frame.extend_from_slice(body);
        frame
    }

    /// A `RawTell` body is delivered as raw at any length -- notably below
    /// `GOSSIP_HEADER_LEN` (which used to be rejected as "truncated gossip")
    /// and at the exact boundary. Zero-length frames are refused by the
    /// stream readers before parsing for every other kind; the `RawTell`
    /// empty body is exercised through the connection pipeline in
    /// `read_pipeline` tests and `tests/raw_tell_wire_kind.rs`.
    #[test]
    fn raw_tell_of_any_length_is_delivered_as_raw() {
        let routes = crate::route_interning::RouteTable::new();
        for len in [
            0usize,
            1,
            9,
            framing::GOSSIP_HEADER_LEN - 1,
            framing::GOSSIP_HEADER_LEN,
            13,
            257,
        ] {
            let body: Vec<u8> = (0..len).map(|i| i as u8).collect();
            match parse_with_routes(&raw_tell_frame(&body), &routes).unwrap() {
                MessageReadResult::Raw(payload) => assert_eq!(payload.as_ref(), body.as_slice()),
                other => panic!("{len}-byte raw tell must parse as Raw, got {other:?}"),
            }
        }
    }

    /// A raw tell whose bytes happen to be a valid encoded registry message
    /// (after the 12 bytes kind 0 skipped) is still raw: the kind, not a
    /// speculative decode, decides.
    #[test]
    fn raw_tell_shaped_like_gossip_is_not_interpreted_as_gossip() {
        let routes = crate::route_interning::RouteTable::new();
        let message = RegistryMessage::PeerListGossip {
            peers: Vec::new(),
            timestamp: 1,
            sender_addr: "127.0.0.1:1".to_string(),
        };
        let encoded = rkyv::to_bytes::<rkyv::rancor::Error>(&message).unwrap();
        let mut body = vec![0u8; framing::GOSSIP_HEADER_LEN];
        body.extend_from_slice(&encoded);

        // Sanity: the same bytes under kind 0 do parse as gossip.
        assert!(matches!(
            parse_with_routes(&gossip_frame(&body), &routes).unwrap(),
            MessageReadResult::Gossip(..)
        ));
        match parse_with_routes(&raw_tell_frame(&body), &routes).unwrap() {
            MessageReadResult::Raw(payload) => assert_eq!(payload.as_ref(), body.as_slice()),
            other => panic!("gossip-shaped raw tell must stay Raw, got {other:?}"),
        }
    }

    /// Kind 0 is strict: a body that is too short or does not decode as a
    /// registry message is a protocol error, not a silent raw fallback.
    #[test]
    fn gossip_kind_frames_that_do_not_decode_are_rejected() {
        let routes = crate::route_interning::RouteTable::new();
        let short = [0u8; framing::GOSSIP_HEADER_LEN - 1];
        assert!(parse_with_routes(&gossip_frame(&short), &routes).is_err());
        let garbage = [0xA5u8; framing::GOSSIP_HEADER_LEN + 40];
        assert!(
            parse_with_routes(&gossip_frame(&garbage), &routes).is_err(),
            "a kind-0 body that is not a registry message must be rejected"
        );
    }

    /// Item 4: a well-formed, nonzero request_id round-trips through the
    /// shared frame parser (not just the standalone framing::write/read
    /// helpers tested in framing.rs).
    #[tokio::test]
    async fn direct_ask_carries_its_request_id_through_the_frame_parser() {
        let payload = b"PING";
        let header = framing::write_direct_ask_header(7, 0xabad_1dea, payload.len());
        let mut frame = header.to_vec();
        frame.extend_from_slice(payload);

        match read_frame(frame).await {
            MessageReadResult::DirectAsk {
                correlation_id,
                request_id,
                payload: body,
            } => {
                assert_eq!(correlation_id, 7);
                assert_eq!(request_id, 0xabad_1dea);
                assert_eq!(body.as_ref(), payload);
            }
            other => panic!("expected DirectAsk, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn stream_abort_parses_as_control_not_raw_payload() {
        let header = framing::write_stream_abort_header(17, 23);
        match read_frame(header.to_vec()).await {
            MessageReadResult::StreamAbort { stream_id, reason } => {
                assert_eq!(stream_id, 17);
                assert_eq!(reason, 23);
            }
            _ => panic!("unexpected result"),
        }
    }

    #[test]
    fn routed_actor_ask_requires_a_bound_connection_local_route() {
        let routes = crate::route_interning::RouteTable::new();
        let actor_id = 0x0102_0304_0506_0708;
        let type_hash = 0x1122_3344;
        let route_slot = 9;
        let bind = framing::write_route_bind_header(route_slot, actor_id, type_hash);
        assert!(matches!(
            parse_with_routes(&bind, &routes).unwrap(),
            MessageReadResult::RouteBound
        ));

        let payload = b"routed payload";
        let header =
            framing::try_write_routed_actor_ask_header(7, route_slot, payload.len()).unwrap();
        let mut frame = header.to_vec();
        frame.extend_from_slice(payload);
        match parse_with_routes(&frame, &routes).unwrap() {
            MessageReadResult::Actor {
                msg_type,
                correlation_id,
                actor_id: actual_actor_id,
                type_hash: actual_type_hash,
                payload: actual_payload,
                ..
            } => {
                assert_eq!(msg_type, MessageType::ActorAsk as u8);
                assert_eq!(correlation_id, 7);
                assert_eq!(actual_actor_id, actor_id);
                assert_eq!(actual_type_hash, type_hash);
                assert_eq!(actual_payload.as_ref(), payload);
            }
            other => panic!("expected routed actor ask, got {other:?}"),
        }

        let fresh_connection = crate::route_interning::RouteTable::new();
        assert!(parse_with_routes(&frame, &fresh_connection).is_err());
    }

    #[tokio::test]
    async fn actor_ask_request_id_is_parsed_out_of_band() {
        let payload = b"opaque payload";
        let header = framing::write_actor_ask_header_with_request_id(
            7,
            0x0102_0304_0506_0708,
            0x1122_3344,
            payload.len(),
            Some(42),
        );
        let mut frame = header.to_vec();
        frame.extend_from_slice(payload);
        match read_frame(frame).await {
            MessageReadResult::Actor {
                msg_type,
                correlation_id,
                actor_id,
                type_hash,
                request_id,
                payload: actual_payload,
                ..
            } => {
                assert_eq!(msg_type, MessageType::ActorAsk as u8);
                assert_eq!(correlation_id, 7);
                assert_eq!(actor_id, 0x0102_0304_0506_0708);
                assert_eq!(type_hash, 0x1122_3344);
                assert_eq!(request_id, Some(42));
                assert_eq!(actual_payload.as_ref(), payload);
            }
            other => panic!("expected actor ask, got {other:?}"),
        }
    }

    #[test]
    fn route_bind_conflicts_are_rejected() {
        let routes = crate::route_interning::RouteTable::new();
        let first = framing::write_route_bind_header(3, 7, 9);
        let conflicting = framing::write_route_bind_header(3, 8, 9);
        assert!(parse_with_routes(&first, &routes).is_ok());
        assert!(parse_with_routes(&conflicting, &routes).is_err());
    }

    #[test]
    fn route_bind_requires_zero_padding() {
        let routes = crate::route_interning::RouteTable::new();
        let mut bind = framing::write_route_bind_header(3, 7, 9);
        bind[20] = 1;
        assert!(parse_with_routes(&bind, &routes).is_err());
    }

    #[test]
    fn routed_actor_ask_requires_zero_padding() {
        let routes = crate::route_interning::RouteTable::new();
        assert!(routes.bind(
            3,
            crate::route_interning::RouteKey {
                actor_id: 7,
                type_hash: 9
            }
        ));
        let mut ask = framing::try_write_routed_actor_ask_header(5, 3, 0).unwrap();
        ask[12] = 1;
        assert!(parse_with_routes(&ask, &routes).is_err());
    }

    #[tokio::test]
    async fn actor_tell_parses_with_reordered_header() {
        let payload_bytes = b"actor_payload";
        let actor_id = 0x0102030405060708u64;
        let type_hash = 0x11223344u32;

        let header =
            framing::try_write_actor_tell_header(actor_id, type_hash, payload_bytes.len()).unwrap();
        let mut frame = Vec::with_capacity(header.len() + payload_bytes.len());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(payload_bytes);

        match read_frame(frame).await {
            MessageReadResult::Actor {
                msg_type,
                correlation_id,
                actor_id: parsed_actor_id,
                type_hash: parsed_type_hash,
                request_id,
                schema_hash,
                payload: body,
            } => {
                assert_eq!(msg_type, MessageType::ActorTell as u8);
                assert_eq!(correlation_id, 0);
                assert_eq!(parsed_actor_id, actor_id);
                assert_eq!(parsed_type_hash, type_hash);
                assert_eq!(request_id, None);
                assert_eq!(schema_hash, None);
                assert_eq!(body.as_ref(), payload_bytes);
            }
            _ => panic!("unexpected result"),
        }
    }

    #[tokio::test]
    async fn gossip_registry_payload_deserializes_from_aligned_buffer() {
        let message = RegistryMessage::PeerListGossip {
            peers: Vec::new(),
            timestamp: 1_700_000_123,
            sender_addr: "127.0.0.1:9200".to_string(),
        };
        let payload = rkyv::to_bytes::<rkyv::rancor::Error>(&message).unwrap();
        let header = framing::try_write_gossip_frame_prefix(payload.len()).unwrap();
        let mut frame = Vec::with_capacity(header.len() + payload.len());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(&payload);

        match read_frame(frame).await {
            MessageReadResult::Gossip(parsed, correlation_id) => {
                assert!(correlation_id.is_none());
                match parsed {
                    RegistryMessage::PeerListGossip {
                        timestamp,
                        sender_addr,
                        ..
                    } => {
                        assert_eq!(timestamp, 1_700_000_123);
                        assert_eq!(sender_addr, "127.0.0.1:9200");
                    }
                    other => panic!("unexpected gossip payload: {:?}", other),
                }
            }
            other => panic!("unexpected result: {:?}", other),
        }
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

/// The periodic gossip loop's send is fire-and-forget (`tell()`): it writes
/// the request and returns as soon as the local write completes, without
/// waiting for or reading any reply. Whatever the peer sends back arrives
/// later, asynchronously, on that same persistent connection's own read
/// task, and is dispatched there via `process_read_result` ->
/// `handle_incoming_message` -- which threads that connection's real,
/// per-socket `session_source` correctly (see `ReadContext::session_source`).
///
/// `send_gossip_message_zero_copy`'s `Result<()>` return type makes this the
/// ONLY possible mapping to `GossipResult::outcome`: there is no response to
/// carry. `apply_gossip_results`' `handle_gossip_response` call for a
/// `FullSyncResponse` is therefore unreachable for real wire traffic --
/// `response_opt` is always `None` here. If `send_gossip_message_zero_copy`
/// is ever changed to synchronously return a genuine response, this mapping
/// must change too, and `handle_gossip_response`'s call into
/// `merge_full_sync_from` must be updated to thread the actual connection's
/// session source (not `None`), or a legitimate current-session
/// FullSyncResponse for an outbound peer will be silently dropped by the
/// R-11 `from_current_session` gate (its fallback to
/// `verified_sender_addr` -- the peer's fixed dial-target address -- will
/// not match `current_session_source`, which for an outbound session is the
/// dialling socket's own local ephemeral port).
fn gossip_send_outcome_to_result(
    outcome: Result<()>,
) -> Result<Option<crate::registry::RegistryMessage>> {
    outcome.map(|_| None)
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

/// Zero-copy gossip message sender - eliminates bottlenecks in serialization and connection handling
async fn send_gossip_message_zero_copy(
    task: &mut GossipTask,
    registry: Arc<GossipRegistry>,
) -> Result<()> {
    let mut conn = registry
        .connection_pool
        .get_existing_connection(task.peer_addr);
    if conn.is_none() && !registry.should_attempt_outbound_dial(task.peer_addr).await {
        debug!(
            peer = %task.peer_addr,
            "Skipping outbound dial for inbound-only undialable peer; waiting for remote-side reconnect"
        );
        return Ok(());
    }

    // Check if this is a retry attempt and if DNS refresh is needed
    let (is_retry, has_dns) = {
        let gossip_state = registry.gossip_state.lock().await;
        let peer_info = gossip_state.peers.get(&task.peer_addr);
        (
            peer_info.map(|p| p.failures > 0).unwrap_or(false),
            peer_info.map(|p| p.dns_name.is_some()).unwrap_or(false),
        )
    };

    if is_retry {
        info!(
            peer = %task.peer_addr,
            has_dns = has_dns,
            "🔄 GOSSIP RETRY: Attempting to reconnect to previously failed peer"
        );

        // If the peer has a DNS name, try to re-resolve it before connecting
        // This handles Kubernetes pod restarts where the IP changes
        if has_dns {
            if let Some(new_addr) = registry.refresh_peer_dns(task.peer_addr).await {
                info!(
                    old_addr = %task.peer_addr,
                    new_addr = %new_addr,
                    "🔄 DNS refresh: Using new IP address for peer"
                );
                task.peer_addr = new_addr;
            }
        }
    }

    // Get connection with minimal lock contention
    let conn = if let Some(conn) = conn.take() {
        conn
    } else {
        let pool = &registry.connection_pool;
        debug!(
            "GOSSIP: Pool has {} connections before get_connection",
            pool.connection_count()
        );
        match pool.get_connection(task.peer_addr).await {
            Ok(conn) => {
                if is_retry {
                    info!(
                        peer = %task.peer_addr,
                        "✅ GOSSIP RETRY: Successfully reconnected to peer"
                    );
                }
                conn
            }
            Err(e) => {
                if is_retry {
                    info!(
                        peer = %task.peer_addr,
                        error = %e,
                        "❌ GOSSIP RETRY: Failed to reconnect to peer"
                    );
                }
                return Err(e);
            }
        }
    };

    if matches!(
        task.message,
        crate::registry::RegistryMessage::PeerListGossip { .. }
    ) && !registry.peer_supports_peer_list(&task.peer_addr).await
    {
        debug!(
            peer = %task.peer_addr,
            "Skipping PeerListGossip send - peer lacks negotiated capability"
        );
        return Ok(());
    }

    // Set transport timing immediately before the write. Actor-location
    // timestamps are immutable conflict-resolution data: rewriting one here
    // makes an unchanged actor win LWW again on every gossip hop and prevents
    // the registry from ever becoming quiescent.
    let current_time_nanos = crate::current_timestamp_nanos();

    match &mut task.message {
        crate::registry::RegistryMessage::DeltaGossip { delta, extensions } => {
            delta.precise_timing_nanos = current_time_nanos;
            *extensions = registry
                .gossip_extensions_for_outbound(task.peer_addr, current_time_nanos)
                .await;
        }
        crate::registry::RegistryMessage::FullSync { extensions, .. } => {
            *extensions = registry
                .gossip_extensions_for_outbound(task.peer_addr, current_time_nanos)
                .await;
        }
        _ => {}
    }

    // Serialize AFTER updating timing. Oversized FullSync/delta payloads are
    // split into fitting frames here so periodic gossip uses the same inline
    // limit as identifying bootstrap, without a truncated FullSync prefix
    // that would omission-prune overflow actors on a live connection.
    let payloads = registry.encode_outbound_gossip_for_inline_limit(&task.message)?;
    for payload in payloads {
        conn.send_gossip_payload(payload).await?;
    }
    Ok(())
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
