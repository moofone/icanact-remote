use arc_swap::{ArcSwapOption, ArcSwapWeak};
use bytes::{Buf, BytesMut};
use futures::task::AtomicWaker;
use scc::HashMap as SccHashMap;
use std::cell::UnsafeCell;
use std::fmt::Debug;
use std::future::Future;
use std::marker::PhantomData;
use std::mem::MaybeUninit;
use std::sync::OnceLock;
use std::sync::atomic::{
    AtomicBool, AtomicIsize, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering,
};
use std::task::{Context, Poll};
use std::{net::SocketAddr, pin::Pin, sync::Arc, time::Duration, time::Instant};
#[cfg(test)]
use tokio::io::AsyncReadExt;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::Notify;
use tokio::task::{AbortHandle, JoinHandle};
#[cfg(feature = "trace-correlation")]
use tracing::trace;
use tracing::{debug, error, info, warn};

/// Atomic publication-vs-delivery linearization.
///
/// The low two bits encode the transition phase, while the remaining bits
/// identify the generation. A notifier changes `Idle -> Armed -> Entered`.
/// Publication changes `Idle/Armed -> Publishing -> Idle`; the CAS that wins
/// the Armed race is the publication-vs-entry linearization point. No mutex is
/// held across handler construction or future polling, so synchronous
/// re-entry into publication is safe.
struct DisconnectDeliveryState {
    generation: AtomicU64,
    waiters: AtomicUsize,
    wait_sync: OnceLock<(std::sync::Mutex<()>, std::sync::Condvar)>,
}

impl DisconnectDeliveryState {
    const fn new() -> Self {
        Self {
            generation: AtomicU64::new(0),
            waiters: AtomicUsize::new(0),
            wait_sync: OnceLock::new(),
        }
    }

    fn sync_pair(&self) -> &(std::sync::Mutex<()>, std::sync::Condvar) {
        self.wait_sync
            .get_or_init(|| (std::sync::Mutex::new(()), std::sync::Condvar::new()))
    }

    #[cfg(test)]
    fn try_arm(&'static self) -> Option<DisconnectDeliveryClaim> {
        Self::try_arm_ref(DisconnectDeliveryStateRef::Static(self))
    }

    fn try_arm_arc(self: &Arc<Self>) -> Option<DisconnectDeliveryClaim> {
        Self::try_arm_ref(DisconnectDeliveryStateRef::Arc(Arc::clone(self)))
    }

    fn try_arm_ref(state: DisconnectDeliveryStateRef) -> Option<DisconnectDeliveryClaim> {
        loop {
            let current = state.generation.load(Ordering::Acquire);
            if current & 3 != 0 {
                return None;
            }
            let armed = current.wrapping_add(1);
            if state
                .generation
                .compare_exchange(current, armed, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Some(DisconnectDeliveryClaim {
                    state,
                    armed,
                    entered: false,
                });
            }
        }
    }

    #[cfg(test)]
    fn begin(&'static self) -> DisconnectPublicationGuard {
        Self::begin_ref(DisconnectDeliveryStateRef::Static(self))
    }

    fn begin_arc(self: &Arc<Self>) -> DisconnectPublicationGuard {
        Self::begin_ref(DisconnectDeliveryStateRef::Arc(Arc::clone(self)))
    }

    fn begin_ref(state: DisconnectDeliveryStateRef) -> DisconnectPublicationGuard {
        loop {
            let current = state.generation.load(Ordering::Acquire);
            match current & 3 {
                0 => {
                    // Idle -> Publishing. The generation changes before the
                    // pool slot is touched, so a notifier cannot arm against
                    // the old slot during this publication's commit window.
                    let publishing = current.wrapping_add(3);
                    if state
                        .generation
                        .compare_exchange(current, publishing, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        return DisconnectPublicationGuard { state, owned: true };
                    }
                }
                1 => {
                    // Armed -> Publishing supersedes the stale callback.
                    let publishing = current.wrapping_add(2);
                    if state
                        .generation
                        .compare_exchange(current, publishing, Ordering::AcqRel, Ordering::Acquire)
                        .is_ok()
                    {
                        return DisconnectPublicationGuard { state, owned: true };
                    }
                }
                _ => {
                    let (lock, cvar) = state.sync_pair();
                    state.waiters.fetch_add(1, Ordering::AcqRel);
                    let mut guard = lock
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner);
                    while (state.generation.load(Ordering::Acquire) & 3) >= 2 {
                        guard = cvar
                            .wait(guard)
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                    }
                    drop(guard);
                    state.waiters.fetch_sub(1, Ordering::AcqRel);
                }
            }
        }
    }

    /// Non-blocking supersede of any armed claim without entering `Publishing`.
    /// Used so per-pool publication never blocks on another pool while legacy
    /// global-claim tests remain linearized against publication.
    fn supersede_if_armed(&self) {
        loop {
            let current = self.generation.load(Ordering::Acquire);
            if current & 3 != 1 {
                return;
            }
            if self
                .generation
                .compare_exchange(
                    current,
                    current.wrapping_add(3),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_ok()
            {
                return;
            }
        }
    }

    fn finish(&self) {
        let current = self.generation.load(Ordering::Acquire);
        debug_assert_eq!(current & 3, 3);
        let _ = self.generation.compare_exchange(
            current,
            current.wrapping_add(1),
            Ordering::Release,
            Ordering::Relaxed,
        );
        if self.waiters.load(Ordering::Acquire) > 0 {
            let (lock, cvar) = self.sync_pair();
            let _guard = lock
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            cvar.notify_all();
        }
    }
}

enum DisconnectDeliveryStateRef {
    #[cfg(test)]
    Static(&'static DisconnectDeliveryState),
    Arc(Arc<DisconnectDeliveryState>),
}

impl std::ops::Deref for DisconnectDeliveryStateRef {
    type Target = DisconnectDeliveryState;

    fn deref(&self) -> &Self::Target {
        match self {
            #[cfg(test)]
            Self::Static(state) => state,
            Self::Arc(state) => state,
        }
    }
}

static DISCONNECT_DELIVERY_STATE: DisconnectDeliveryState = DisconnectDeliveryState::new();
static POOL_DISCONNECT_DELIVERY_STATES: OnceLock<SccHashMap<usize, Arc<DisconnectDeliveryState>>> =
    OnceLock::new();

fn pool_disconnect_delivery_state(pool_key: usize) -> Arc<DisconnectDeliveryState> {
    POOL_DISCONNECT_DELIVERY_STATES
        .get_or_init(SccHashMap::default)
        .entry_sync(pool_key)
        .or_insert_with(|| Arc::new(DisconnectDeliveryState::new()))
        .get()
        .clone()
}

pub(crate) fn remove_pool_disconnect_delivery_state(pool_key: usize) {
    if let Some(states) = POOL_DISCONNECT_DELIVERY_STATES.get() {
        let _ = states.remove_sync(&pool_key);
    }
}

pub(crate) struct DisconnectDeliveryClaim {
    state: DisconnectDeliveryStateRef,
    armed: u64,
    entered: bool,
}

impl DisconnectDeliveryClaim {
    /// Enter user callback code iff publication did not supersede the armed
    /// notification. A single CAS moves Armed directly to Idle, so no
    /// intermediate state exists for publication to observe.
    pub(crate) fn enter(mut self) -> bool {
        let entered = self
            .state
            .generation
            .compare_exchange(
                self.armed,
                self.armed.wrapping_add(3),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        self.entered = entered;
        entered
    }
}

impl Drop for DisconnectDeliveryClaim {
    fn drop(&mut self) {
        if !self.entered {
            let _ = self.state.generation.compare_exchange(
                self.armed,
                self.armed.wrapping_add(3),
                Ordering::Release,
                Ordering::Acquire,
            );
        }
    }
}

pub(crate) struct DisconnectPublicationGuard {
    state: DisconnectDeliveryStateRef,
    owned: bool,
}

impl Drop for DisconnectPublicationGuard {
    fn drop(&mut self) {
        if self.owned {
            self.state.finish();
        }
    }
}

#[cfg(test)]
pub(crate) fn try_arm_disconnect_delivery() -> Option<DisconnectDeliveryClaim> {
    DISCONNECT_DELIVERY_STATE.try_arm()
}

pub(crate) fn try_arm_pool_disconnect_delivery(pool_key: usize) -> Option<DisconnectDeliveryClaim> {
    pool_disconnect_delivery_state(pool_key).try_arm_arc()
}

#[cfg(test)]
#[allow(dead_code)]
pub(crate) fn begin_disconnect_publication() -> DisconnectPublicationGuard {
    DISCONNECT_DELIVERY_STATE.begin()
}

pub(crate) fn begin_pool_disconnect_publication(pool_key: usize) -> DisconnectPublicationGuard {
    DISCONNECT_DELIVERY_STATE.supersede_if_armed();
    pool_disconnect_delivery_state(pool_key).begin_arc()
}

#[cfg(any(test, feature = "test-helpers"))]
use sha2::{Digest, Sha256};

use crate::{
    GossipError, Result, current_timestamp, framing,
    registry::{GossipRegistry, RegistryMessage, resolve_peer_addr_checked},
};

include!("constants.rs");
include!("types.rs");
include!("buffers.rs");
include!("read_pipeline.rs");
include!("writer_commands.rs");
include!("stream_writer/helpers.rs");
include!("stream_writer/io_task.rs");
include!("stream_writer/commands.rs");
include!("pool_index.rs");
include!("correlation.rs");
include!("handle.rs");
include!("pool_connect/conflict.rs");
include!("pool_connect/session_publish.rs");
include!("pool_connect/eviction.rs");
include!("pool_connect/outbound.rs");
include!("pool_connect/inbound_dispatch.rs");

pub(crate) mod reply_slots;

#[cfg(test)]
mod disconnect_delivery_tests {
    use std::{net::SocketAddr, sync::Arc, time::Duration};

    use super::{
        ConnectionDirection, ConnectionPool, DisconnectDeliveryState, LockFreeConnection,
        try_arm_disconnect_delivery,
    };

    #[test]
    fn publication_supersedes_an_armed_callback_without_waiting() {
        static STATE: DisconnectDeliveryState = DisconnectDeliveryState::new();
        let claim = STATE.try_arm().expect("test callback must arm");
        let publication = STATE.begin();
        assert!(!claim.enter(), "publication must win the armed-entry CAS");
        drop(publication);
        assert!(
            STATE.try_arm().is_some(),
            "publication must leave the state idle"
        );
    }

    #[test]
    fn publication_always_owns_publishing_state_while_callbacks_enter() {
        static STATE: DisconnectDeliveryState = DisconnectDeliveryState::new();
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let notifier_stop = stop.clone();
        let notifier = std::thread::spawn(move || {
            while !notifier_stop.load(std::sync::atomic::Ordering::Acquire) {
                if let Some(claim) = STATE.try_arm() {
                    let _ = claim.enter();
                }
            }
        });
        for _ in 0..200_000 {
            let publication = STATE.begin();
            assert_eq!(
                STATE.generation.load(std::sync::atomic::Ordering::Acquire) & 3,
                3,
                "begin() must always own the Publishing state"
            );
            drop(publication);
        }
        stop.store(true, std::sync::atomic::Ordering::Release);
        notifier.join().unwrap();
    }

    #[test]
    fn entered_claim_returns_to_idle_and_publication_then_blocks_arming() {
        static STATE: DisconnectDeliveryState = DisconnectDeliveryState::new();
        let claim = STATE.try_arm().expect("test callback must arm");
        assert!(claim.enter());
        let publication = STATE.begin();
        assert_eq!(
            STATE.generation.load(std::sync::atomic::Ordering::Acquire) & 3,
            3
        );
        assert!(STATE.try_arm().is_none());
        drop(publication);
        assert!(STATE.try_arm().is_some());
    }

    #[test]
    fn observed_dead_connection_removal_is_identity_scoped() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let addr: SocketAddr = "127.0.0.1:41002".parse().unwrap();
        let dead = Arc::new(LockFreeConnection::new(addr, ConnectionDirection::Outbound));
        let replacement = Arc::new(LockFreeConnection::new(addr, ConnectionDirection::Outbound));
        let _ = pool
            .connections_by_addr
            .upsert_sync(addr, replacement.clone());

        pool.remove_observed_dead_connection(addr, &dead);
        assert!(
            pool.connections_by_addr
                .read_sync(&addr, |_, c| Arc::ptr_eq(c, &replacement))
                .unwrap_or(false),
            "replacement published at addr must survive removal of the observed dead connection"
        );

        let _ = pool.connections_by_addr.upsert_sync(addr, dead.clone());
        pool.remove_observed_dead_connection(addr, &dead);
        assert!(
            pool.connections_by_addr
                .read_sync(&addr, |_, _| ())
                .is_none()
        );
    }

    #[tokio::test]
    async fn existing_connection_lookup_rejects_connected_state_with_exited_stream() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let addr: SocketAddr = "127.0.0.1:41003".parse().unwrap();
        let (io, _peer_io) = tokio::io::duplex(1024);
        let (stream_handle, _w, _r) = super::LockFreeStreamHandle::new(
            io,
            addr,
            super::ChannelId::Global,
            super::BufferConfig::default(),
            None,
            None,
        );
        stream_handle
            .exit_flag
            .store(true, std::sync::atomic::Ordering::Release);
        let mut conn = LockFreeConnection::new(addr, ConnectionDirection::Outbound);
        conn.stream_handle = Some(Arc::new(stream_handle));
        conn.set_state(super::ConnectionState::Connected);
        let _ = pool.connections_by_addr.upsert_sync(addr, Arc::new(conn));

        assert!(pool.get_existing_connection(addr).is_none());
        assert!(
            pool.connections_by_addr
                .read_sync(&addr, |_, _| ())
                .is_none()
        );
    }

    #[tokio::test]
    async fn get_connection_to_peer_at_does_not_publish_address_entry_under_peer() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let addr: SocketAddr = "127.0.0.1:41004".parse().unwrap();
        let peer_id = crate::KeyPair::new_for_testing("lane-a-peer").peer_id();
        let (io, _peer_io) = tokio::io::duplex(1024);
        let (stream_handle, _w, _r) = super::LockFreeStreamHandle::new(
            io,
            addr,
            super::ChannelId::Global,
            super::BufferConfig::default(),
            None,
            None,
        );
        let mut conn = LockFreeConnection::new(addr, ConnectionDirection::Outbound);
        conn.stream_handle = Some(Arc::new(stream_handle));
        conn.set_state(super::ConnectionState::Connected);
        let conn = Arc::new(conn);
        let _ = pool.connections_by_addr.upsert_sync(addr, conn);

        pool.get_connection_to_peer_at(&peer_id, addr)
            .await
            .expect("address connection is reused");

        assert!(
            pool.get_connection_by_peer_id(&peer_id).is_none(),
            "post-connect indexing must not overwrite peer session with the address entry"
        );
        assert!(pool.addr_to_peer_id.read_sync(&addr, |_, _| ()).is_none());
    }

    #[test]
    fn address_index_publication_supersedes_an_armed_callback() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let addr: SocketAddr = "127.0.0.1:41001".parse().unwrap();
        let connection = Arc::new(LockFreeConnection::new(addr, ConnectionDirection::Inbound));
        let claim = try_arm_disconnect_delivery().expect("test callback must arm");

        pool.publish_address_index(addr, connection.clone(), None);

        assert!(
            !claim.enter(),
            "address-index publication must supersede an armed address-only callback"
        );
        assert!(
            pool.connections_by_addr
                .read_sync(&addr, |_, current| Arc::ptr_eq(current, &connection))
                .unwrap_or(false)
        );
    }

    #[test]
    fn publish_current_peer_connection_refuses_mismatched_authenticated_peer_and_resets_timeout_streak()
     {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let peer_a = crate::KeyPair::new_for_testing("r4-pub-peer-a").peer_id();
        let peer_b = crate::KeyPair::new_for_testing("r4-pub-peer-b").peer_id();
        let addr: SocketAddr = "127.0.0.1:41010".parse().unwrap();

        let mut foreign = LockFreeConnection::new(addr, ConnectionDirection::Outbound);
        foreign.authenticated_peer_id = Some(peer_b.clone());
        foreign.embedded_peer_id = Some(peer_a.clone());
        assert!(
            !pool.publish_current_peer_connection(&peer_a, Arc::new(foreign)),
            "publish_current_peer_connection must refuse mismatched authenticated_peer_id"
        );
        assert!(pool.peer_current_connection_snapshot(&peer_a).is_none());

        // Seed consecutive_ask_timeouts and verify publishing a valid new session resets it.
        let session = pool.get_or_create_peer_session(&peer_a);
        assert_eq!(session.record_ask_timeout(), 1);
        assert_eq!(session.record_ask_timeout(), 2);

        let mut valid = LockFreeConnection::new(addr, ConnectionDirection::Outbound);
        valid.authenticated_peer_id = Some(peer_a.clone());
        valid.embedded_peer_id = Some(peer_a.clone());
        assert!(pool.publish_current_peer_connection(&peer_a, Arc::new(valid)));
        assert_eq!(
            session
                .consecutive_ask_timeouts
                .load(std::sync::atomic::Ordering::Acquire),
            0,
            "publishing a fresh current_connection must reset consecutive_ask_timeouts"
        );
    }

    #[test]
    fn connection_identity_matches_peer_prefers_authenticated_over_stale_embedded() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let peer_a = crate::KeyPair::new_for_testing("r4-id-peer-a").peer_id();
        let peer_b = crate::KeyPair::new_for_testing("r4-id-peer-b").peer_id();
        let addr: SocketAddr = "127.0.0.1:41011".parse().unwrap();

        let mut conn = LockFreeConnection::new(addr, ConnectionDirection::Outbound);
        conn.embedded_peer_id = Some(peer_a.clone());
        conn.authenticated_peer_id = Some(peer_b.clone());

        assert!(
            !pool.connection_identity_matches_peer(&conn, &peer_a),
            "stale embedded_peer_id must not override a mismatched authenticated_peer_id"
        );
        assert!(pool.connection_identity_matches_peer(&conn, &peer_b));
    }

    #[test]
    fn peer_current_connection_snapshot_rejects_foreign_peer_at_configured_addr() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let peer_a = crate::KeyPair::new_for_testing("r4-snap-peer-a").peer_id();
        let peer_b = crate::KeyPair::new_for_testing("r4-snap-peer-b").peer_id();
        let addr: SocketAddr = "127.0.0.1:41012".parse().unwrap();

        pool.set_configured_peer_addr(&peer_a, addr);
        let mut foreign = LockFreeConnection::new(addr, ConnectionDirection::Outbound);
        foreign.authenticated_peer_id = Some(peer_b.clone());
        foreign.embedded_peer_id = Some(peer_b);
        let _ = pool
            .connections_by_addr
            .upsert_sync(addr, Arc::new(foreign));

        assert!(
            pool.peer_current_connection_snapshot(&peer_a).is_none(),
            "peer_current_connection_snapshot must not return another peer's connection at configured addr"
        );
    }

    #[test]
    fn idle_peer_sessions_are_lru_capped_for_sybil_resistance() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let cap = pool.max_idle_peer_sessions();
        for i in 0..(cap + 32) {
            let p = crate::KeyPair::new_for_testing(format!("r4-sybil-{i}")).peer_id();
            let _ = pool.get_or_create_peer_session(&p);
        }
        pool.prune_idle_peer_sessions();
        assert!(
            pool.peer_sessions.len() <= cap,
            "idle peer_sessions ({}) must stay bounded at <= {}",
            pool.peer_sessions.len(),
            cap
        );
    }

    #[test]
    fn held_live_remote_connection_slot_pins_idle_peer_session_against_eviction() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let cap = pool.max_idle_peer_sessions();
        let pinned_peer = crate::KeyPair::new_for_testing("pinned-slot-peer").peer_id();
        let held_slot = pool.peer_live_connection_slot(&pinned_peer);

        // Flood with enough disposable idle peers to trigger LRU eviction.
        for i in 0..(cap + 16) {
            let p = crate::KeyPair::new_for_testing(format!("evict-flood-{i}")).peer_id();
            let _ = pool.get_or_create_peer_session(&p);
        }
        pool.evict_excess_idle_peer_sessions(cap);
        assert!(
            pool.peer_sessions.contains_sync(&pinned_peer),
            "eviction must keep PeerSession while a live_remote_connection slot handle is held"
        );

        // Dropping the shared slot allows the session to become evictable again.
        drop(held_slot);
        for i in 0..(cap + 16) {
            let p = crate::KeyPair::new_for_testing(format!("evict-flood-2-{i}")).peer_id();
            let _ = pool.get_or_create_peer_session(&p);
        }
        pool.evict_excess_idle_peer_sessions(cap);
        assert!(
            !pool.peer_sessions.contains_sync(&pinned_peer),
            "once live_remote_connection slot is dropped, the oldest idle PeerSession may be evicted"
        );
    }

    #[test]
    fn per_pool_disconnect_delivery_states_are_isolated() {
        let pool_a = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let pool_b = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let _pub_a = pool_a.begin_disconnect_publication();
        // Pool B must be able to arm and enter without blocking on Pool A's publication.
        let claim_b = pool_b
            .try_arm_disconnect_delivery()
            .expect("pool B must arm independently of pool A");
        assert!(claim_b.enter());
    }

    #[tokio::test]
    async fn evict_lru_victim_instance_retires_superseded_stale_connection_without_disturbing_active_session()
     {
        let pool = ConnectionPool::<()>::new(2, Duration::from_secs(1));
        let peer_id = crate::KeyPair::new_for_testing("r4-lru-superseded-peer").peer_id();
        let old_addr: SocketAddr = "127.0.0.1:41201".parse().unwrap();
        let new_addr: SocketAddr = "127.0.0.1:41202".parse().unwrap();

        let shared_tracker = pool.get_or_create_correlation_tracker(&peer_id);
        let active_ask_slot = shared_tracker
            .allocate()
            .expect("allocate active ask slot on shared tracker");
        let active_corr_id = active_ask_slot.id();

        let (old_io, _old_peer_io) = tokio::io::duplex(1024);
        let (old_handle, _old_w, _old_r) = super::LockFreeStreamHandle::new(
            old_io,
            old_addr,
            super::ChannelId::Global,
            super::BufferConfig::default(),
            None,
            None,
        );
        let old_handle = Arc::new(old_handle);
        let mut stale_conn = LockFreeConnection::new(old_addr, ConnectionDirection::Outbound);
        stale_conn.authenticated_peer_id = Some(peer_id.clone());
        stale_conn.embedded_peer_id = Some(peer_id.clone());
        stale_conn.stream_handle = Some(old_handle.clone());
        stale_conn.correlation = Some(shared_tracker.clone());
        stale_conn.set_state(super::ConnectionState::Connected);
        stale_conn
            .last_used
            .store(1, std::sync::atomic::Ordering::Release);
        let stale_conn = Arc::new(stale_conn);
        pool.count_in_new_instance(old_handle.instance_id());
        let _ = pool
            .connections_by_addr
            .upsert_sync(old_addr, stale_conn.clone());
        let _ = pool.addr_to_peer_id.upsert_sync(old_addr, peer_id.clone());

        // Publish a newer active session for the SAME peer at `new_addr`, superseding
        // `stale_conn` in `peer_sessions` / `connections_by_peer`.
        let (new_io, _new_peer_io) = tokio::io::duplex(1024);
        let (new_handle, _new_w, _new_r) = super::LockFreeStreamHandle::new(
            new_io,
            new_addr,
            super::ChannelId::Global,
            super::BufferConfig::default(),
            None,
            None,
        );
        let new_handle = Arc::new(new_handle);
        let mut active_conn = LockFreeConnection::new(new_addr, ConnectionDirection::Outbound);
        active_conn.authenticated_peer_id = Some(peer_id.clone());
        active_conn.embedded_peer_id = Some(peer_id.clone());
        active_conn.stream_handle = Some(new_handle.clone());
        active_conn.correlation = Some(shared_tracker.clone());
        active_conn.set_state(super::ConnectionState::Connected);
        active_conn
            .last_used
            .store(100, std::sync::atomic::Ordering::Release);
        let active_conn = Arc::new(active_conn);
        pool.add_connection_by_peer_id(peer_id.clone(), new_addr, active_conn.clone());

        let (victim_addr, victim_conn) = pool
            .select_lru_eviction_victim_instance(true)
            .expect("stale old_addr must be selected as LRU victim");
        assert_eq!(victim_addr, old_addr);
        assert!(Arc::ptr_eq(&victim_conn, &stale_conn));

        assert!(
            pool.evict_lru_victim_instance(victim_addr, &victim_conn),
            "evicting a superseded stale victim must retire it and return true"
        );
        assert!(
            pool.connections_by_addr
                .read_sync(&old_addr, |_, _| ())
                .is_none(),
            "stale superseded victim must be removed from connections_by_addr"
        );
        assert!(
            pool.addr_to_peer_id
                .read_sync(&old_addr, |_, _| ())
                .is_none(),
            "stale superseded victim addr_to_peer_id entry must be removed"
        );
        assert!(
            old_handle
                .exit_flag
                .load(std::sync::atomic::Ordering::Acquire),
            "stale superseded victim stream must be signaled to shut down"
        );
        assert_eq!(
            stale_conn.get_state(),
            super::ConnectionState::Disconnected,
            "stale superseded victim must be marked Disconnected"
        );

        // Newer active session at `new_addr` MUST remain completely intact.
        let current = pool
            .get_connection_by_peer_id(&peer_id)
            .expect("newer active session must remain indexed for peer");
        assert!(Arc::ptr_eq(&current, &active_conn));
        assert!(
            pool.connections_by_addr
                .read_sync(&new_addr, |_, c| Arc::ptr_eq(c, &active_conn))
                .unwrap_or(false),
            "newer active session must remain indexed at new_addr"
        );
        assert!(
            !new_handle
                .exit_flag
                .load(std::sync::atomic::Ordering::Acquire),
            "newer active session stream must not be shut down"
        );
        let aligned_pool = Arc::new(crate::AlignedBytesPool::default());
        let mut reply = Some(crate::AlignedBytes::from_pooled_slice(
            b"alive",
            aligned_pool,
        ));
        assert!(
            shared_tracker.complete(active_corr_id, &mut reply),
            "evicting a superseded stale connection must not cancel the active session's shared correlation tracker"
        );
        drop(active_ask_slot);
    }

    #[test]
    fn publish_rejects_mismatched_embedded_peer_id_when_unauthenticated() {
        let pool = ConnectionPool::<()>::new(4, Duration::from_secs(1));
        let target_peer = crate::KeyPair::new_for_testing("r4-pub-target").peer_id();
        let other_peer = crate::KeyPair::new_for_testing("r4-pub-other").peer_id();
        let addr: SocketAddr = "127.0.0.1:41210".parse().unwrap();

        let mut foreign = LockFreeConnection::new(addr, ConnectionDirection::Outbound);
        foreign.authenticated_peer_id = None;
        foreign.embedded_peer_id = Some(other_peer);
        let foreign = Arc::new(foreign);

        assert!(
            !pool.publish_current_peer_connection(&target_peer, foreign.clone()),
            "publish_current_peer_connection must reject mismatched embedded_peer_id even when authenticated_peer_id is None"
        );
        assert!(
            pool.compare_and_publish_peer_connection(&target_peer, None, foreign)
                .is_err(),
            "compare_and_publish_peer_connection must reject mismatched embedded_peer_id even when authenticated_peer_id is None"
        );
        assert!(
            pool.get_connection_by_peer_id(&target_peer).is_none(),
            "target peer must not receive a connection carrying another peer's embedded_peer_id"
        );
        assert!(
            pool.connections_by_peer
                .read_sync(&target_peer, |_, _| ())
                .is_none(),
            "connections_by_peer must remain empty for target peer"
        );
    }

    #[tokio::test]
    async fn lru_eviction_never_evicts_live_healthy_session_and_deduplicates_aliases() {
        let pool = ConnectionPool::<()>::new(1, Duration::from_secs(1));
        let peer_id = crate::KeyPair::new_for_testing("r9-live-session-no-evict").peer_id();
        let peer_state_addr: SocketAddr = "127.0.0.1:41301".parse().unwrap();
        let ephemeral_addr: SocketAddr = "127.0.0.1:41302".parse().unwrap();

        let (io, _peer_io) = tokio::io::duplex(1024);
        let (handle, _w, _r) = super::LockFreeStreamHandle::new(
            io,
            peer_state_addr,
            super::ChannelId::Global,
            super::BufferConfig::default(),
            None,
            None,
        );
        let mut conn = LockFreeConnection::new(peer_state_addr, ConnectionDirection::Inbound);
        conn.authenticated_peer_id = Some(peer_id.clone());
        conn.embedded_peer_id = Some(peer_id.clone());
        conn.stream_handle = Some(Arc::new(handle));
        conn.set_state(super::ConnectionState::Connected);
        let conn = Arc::new(conn);

        assert!(pool.add_connection_by_peer_id(peer_id.clone(), peer_state_addr, conn.clone()));
        pool.publish_address_index(ephemeral_addr, conn.clone(), Some(&peer_id));

        assert_eq!(pool.connections_by_addr.len(), 2);
        assert_eq!(
            pool.connection_count(),
            1,
            "peer_state_addr and ephemeral_addr aliases of one stream must count as 1 live session"
        );
        assert!(
            pool.select_lru_eviction_victim_instance(true).is_none(),
            "LRU eviction must never select a healthy live current session"
        );
    }
}

#[cfg(test)]
mod lease_test_support;

#[cfg(test)]
mod pending_write_cleanup_tests;

#[cfg(any(test, feature = "test-helpers"))]
pub(crate) mod lease_stats;

pub(crate) mod transport_stream;

#[cfg(test)]
pub(crate) mod tests;

#[cfg(test)]
#[path = "stream_writer/tests/mod.rs"]
mod stream_writer_tests;

#[cfg(test)]
mod stream_writer_lease_tests;
