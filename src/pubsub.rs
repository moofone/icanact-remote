use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use arc_swap::{ArcSwap, ArcSwapOption};
use bytes::Bytes;
use lru::LruCache;
use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tracing::warn;

use crate::{GossipError, PeerId, RegistrationPriority, RemoteActorLocation, Result};

const CONTROL_PLANE_FALLBACK_INTERVAL: Duration = Duration::from_secs(1);
const DEFAULT_TTL: u8 = 8;
/// Hard ingress upper bound on `hops_remaining` for multi-hop PSF1 frames
/// (`REM-REG-P1-06`). Prevents crafted `hops_remaining = 255` frames from
/// traversing or amplifying beyond bounded mesh depth.
pub const MAX_PUBSUB_HOPS: u8 = 16;
const SEEN_MESSAGE_CAPACITY: usize = 16_384;
const SEEN_MESSAGE_SHARDS: usize = 16;
const SEEN_MESSAGE_SHARD_CAPACITY: usize = SEEN_MESSAGE_CAPACITY / SEEN_MESSAGE_SHARDS;
const INTEREST_PREFIX: &str = "icanact/pubsub/interest/v1";
const FAST_FRAME_MAGIC: &[u8; 4] = b"PSF1";
const FAST_FRAME_HEADER_LEN: usize = 120;
const FAST_FRAME_DEST_PEER_LEN: usize = 32;
/// Upper bound on destination peers per PSF1 frame to prevent memcpy / routing
/// amplification from a single frame listing up to `u16::MAX` unknown peers.
const MAX_FAST_FRAME_DESTINATIONS: usize = 1024;
const FAST_FRAME_POOL_BUFFERS: usize = 4096;
const FAST_FRAME_POOL_BUFFER_CAPACITY: usize = 4096;
/// A subscriber must not be able to stall transport ingress.  A full queue
/// drops that subscriber's newest delivery rather than blocking the reader.
const SUBSCRIBER_QUEUE_CAPACITY: usize = 64;
#[cfg(test)]
const UDP_MAX_DATAGRAM_SIZE: usize = 65_507;

async fn wait_for_route_provider_change(
    revision: &AtomicU64,
    notify: &tokio::sync::Notify,
    after: u64,
) -> u64 {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let current = revision.load(Ordering::Acquire);
        if current != after {
            return current;
        }
        notified.await;
    }
}

type TopicKey = u64;
type TypeHash = u64;
type SubscriberKey = (TopicKey, TypeHash);
#[derive(Clone)]
struct SubscriberEntry {
    id: u64,
    worker: Arc<SubscriberWorker<Bytes>>,
}
#[derive(Clone)]
struct BorrowedSubscriberEntry {
    id: u64,
    worker: Arc<SubscriberWorker<(Bytes, PubSubFrameMetadata)>>,
}
#[derive(Clone)]
struct TypeSubscriberEntry {
    id: u64,
    worker: Arc<SubscriberWorker<(u64, Bytes)>>,
}
type SubscriberMap = HashMap<SubscriberKey, Arc<[SubscriberEntry]>>;
type BorrowedSubscriberMap = HashMap<SubscriberKey, Arc<[BorrowedSubscriberEntry]>>;
type TypeSubscriberMap = HashMap<TypeHash, Arc<[TypeSubscriberEntry]>>;
type RouteGroups = HashMap<PeerId, Arc<[PeerId]>>;
type TopicRouteGroups = HashMap<TopicKey, Arc<RouteGroups>>;

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
struct SeenMessageKey {
    origin_peer_id: [u8; 32],
    msg_id: u128,
}

struct ShardedSeenMessages {
    hasher: RandomState,
    shards: [Mutex<LruCache<SeenMessageKey, ()>>; SEEN_MESSAGE_SHARDS],
}

impl ShardedSeenMessages {
    fn new() -> Self {
        let cap = NonZeroUsize::new(SEEN_MESSAGE_SHARD_CAPACITY)
            .expect("seen-message shard capacity must be non-zero");
        Self {
            hasher: RandomState::new(),
            shards: std::array::from_fn(|_| Mutex::new(LruCache::new(cap))),
        }
    }

    #[inline]
    fn shard_index(&self, origin: &[u8; 32], msg_id: u128) -> usize {
        (self.hasher.hash_one((origin, msg_id)) as usize) & (SEEN_MESSAGE_SHARDS - 1)
    }

    fn accept(&self, origin: &[u8; 32], msg_id: u128) -> bool {
        let key = SeenMessageKey {
            origin_peer_id: *origin,
            msg_id,
        };
        let shard = &self.shards[self.shard_index(origin, msg_id)];
        let mut seen = shard.lock().unwrap_or_else(|error| {
            warn!(%error, "pubsub seen-message cache lock poisoned, recovering");
            error.into_inner()
        });
        if seen.get(&key).is_some() {
            return false;
        }
        seen.put(key, ());
        true
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.lock().unwrap().len())
            .sum()
    }
}

#[derive(Clone)]
struct HotBorrowedSubscriber {
    key: SubscriberKey,
    entry: BorrowedSubscriberEntry,
}

#[derive(Clone)]
struct HotRouteGroups {
    topic_key: TopicKey,
    entries: Arc<[HotRouteEntry]>,
}

#[derive(Clone)]
struct HotRouteEntry {
    next_hop: PeerId,
    destinations: Arc<[PeerId]>,
    conn: Arc<ArcSwapOption<crate::RemoteConnection>>,
}

struct SubscriberWorker<T> {
    sender: mpsc::Sender<T>,
    abort: tokio::task::AbortHandle,
}

impl<T> Drop for SubscriberWorker<T> {
    fn drop(&mut self) {
        self.abort.abort();
    }
}

/// Spawns an async delivery worker on `runtime`, the single runtime captured at
/// `RoutedPubSub::install`. Idle subscriptions await `receiver.recv().await`
/// with zero blocking-pool threads pinned; on wakeup, up to
/// `SUBSCRIBER_QUEUE_CAPACITY` queued messages are drained into a batch and
/// executed in one `runtime.spawn_blocking` dispatch with per-message panic
/// isolation, keeping slow/blocking callbacks off Tokio async worker threads
/// (even on `current_thread` runtimes) while amortizing blocking dispatch under
/// burst load. Never selects the caller's runtime and never creates a fallback
/// runtime, so it is safe to call from any thread (including one with no tokio
/// context).
fn spawn_subscriber_worker<T, F>(
    runtime: &tokio::runtime::Handle,
    deliver: F,
) -> Arc<SubscriberWorker<T>>
where
    T: Send + 'static,
    F: Fn(T) + Send + Sync + 'static,
{
    async fn drain<T, F>(
        mut receiver: mpsc::Receiver<T>,
        deliver: Arc<F>,
        runtime: tokio::runtime::Handle,
    ) where
        T: Send + 'static,
        F: Fn(T) + Send + Sync + 'static,
    {
        while let Some(first) = receiver.recv().await {
            let mut batch = Vec::with_capacity(1);
            batch.push(first);
            while batch.len() < SUBSCRIBER_QUEUE_CAPACITY {
                match receiver.try_recv() {
                    Ok(msg) => batch.push(msg),
                    Err(_) => break,
                }
            }
            let deliver = Arc::clone(&deliver);
            let _ = runtime
                .spawn_blocking(move || {
                    for message in batch {
                        if std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            deliver(message)
                        }))
                        .is_err()
                        {
                            warn!(
                                "pubsub subscriber callback panicked; continuing delivery worker"
                            );
                        }
                    }
                })
                .await;
        }
    }

    let (sender, receiver) = mpsc::channel(SUBSCRIBER_QUEUE_CAPACITY);
    let deliver = Arc::new(deliver);
    let worker_rt = runtime.clone();
    let abort = runtime
        .spawn(drain(receiver, deliver, worker_rt))
        .abort_handle();
    Arc::new(SubscriberWorker { sender, abort })
}

impl SubscriberEntry {
    fn new<F>(id: u64, runtime: &tokio::runtime::Handle, deliver: F) -> Self
    where
        F: Fn(Bytes) + Send + Sync + 'static,
    {
        let worker = spawn_subscriber_worker(runtime, deliver);
        Self { id, worker }
    }

    #[inline]
    fn enqueue(&self, payload: Bytes) -> bool {
        self.worker.sender.try_send(payload).is_ok()
    }
}

impl BorrowedSubscriberEntry {
    fn new<F>(id: u64, runtime: &tokio::runtime::Handle, deliver: F) -> Self
    where
        F: Fn(&[u8]) + Send + Sync + 'static,
    {
        let worker = spawn_subscriber_worker(
            runtime,
            move |(payload, _metadata): (Bytes, PubSubFrameMetadata)| deliver(payload.as_ref()),
        );
        Self { id, worker }
    }

    fn new_with_metadata<F>(id: u64, runtime: &tokio::runtime::Handle, deliver: F) -> Self
    where
        F: Fn(&[u8], PubSubFrameMetadata) + Send + Sync + 'static,
    {
        let worker = spawn_subscriber_worker(
            runtime,
            move |(payload, metadata): (Bytes, PubSubFrameMetadata)| {
                deliver(payload.as_ref(), metadata)
            },
        );
        Self { id, worker }
    }

    #[inline]
    fn enqueue(&self, payload: Bytes, metadata: PubSubFrameMetadata) -> bool {
        self.worker.sender.try_send((payload, metadata)).is_ok()
    }
}

impl TypeSubscriberEntry {
    fn new<F>(id: u64, runtime: &tokio::runtime::Handle, deliver: F) -> Self
    where
        F: Fn(u64, Bytes) + Send + Sync + 'static,
    {
        let worker = spawn_subscriber_worker(runtime, move |(topic_key, payload)| {
            deliver(topic_key, payload)
        });
        Self { id, worker }
    }

    #[inline]
    fn enqueue(&self, topic_key: u64, payload: Bytes) -> bool {
        self.worker.sender.try_send((topic_key, payload)).is_ok()
    }
}

#[derive(Archive, RkyvSerialize, RkyvDeserialize, Clone, Copy, Debug, Default, Eq, PartialEq)]
#[repr(u8)]
pub enum PubSubDeliveryMode {
    /// Best-effort delivery: no acknowledgement, no retry. Frames may be
    /// dropped under backpressure / TTL exhaustion. The default.
    #[default]
    AtMostOnce = 0,
    /// RESERVED — NOT YET IMPLEMENTED (ACTOR_REM_2 R12). The discriminant is
    /// stable on the wire so the variant round-trips, but local publish APIs
    /// reject this mode because there is no pending-ack table, ack frame, or
    /// retry timer. This prevents callers from receiving a false reliability
    /// guarantee.
    AtLeastOnceHopAck = 1,
}

#[cfg(test)]
mod delivery_mode_tests {
    use super::*;

    #[test]
    fn delivery_mode_discriminants_are_stable() {
        assert_eq!(PubSubDeliveryMode::AtMostOnce as u8, 0);
        assert_eq!(PubSubDeliveryMode::AtLeastOnceHopAck as u8, 1);
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PubSubDeliveryPolicy {
    pub hops_limit: u8,
    pub mode: PubSubDeliveryMode,
}

impl Default for PubSubDeliveryPolicy {
    fn default() -> Self {
        Self {
            hops_limit: DEFAULT_TTL,
            mode: PubSubDeliveryMode::AtMostOnce,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PubSubScope {
    LocalOnly,
    AutoExternal,
    SelectedPeers(Vec<PeerId>),
    ClusterWide,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PubSubPublishStats {
    pub local_delivered: u32,
    pub remote_attempted: u32,
    pub remote_enqueued: u32,
    pub remote_full: u32,
    pub remote_route_miss: u32,
    pub remote_transport_errors: u32,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PubSubFrameMetadata {
    /// Sender-side Unix nanoseconds stamped immediately before the frame is
    /// enqueued to the routed PubSub transport. 0 = not provided.
    pub publisher_enqueued_ns: u64,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PubSubIngressStats {
    pub accepted: u64,
    pub delivered_local: u64,
    pub forwarded_frames: u64,
    pub duplicate_drops: u64,
    pub ttl_drops: u64,
    pub reflection_drops: u64,
    pub route_miss_drops: u64,
    pub decode_drops: u64,
    pub queue_full_drops: u64,
    pub subscriber_queue_drops: u64,
}

#[derive(Default)]
struct PubSubIngressCounters {
    accepted: AtomicU64,
    delivered_local: AtomicU64,
    forwarded_frames: AtomicU64,
    duplicate_drops: AtomicU64,
    ttl_drops: AtomicU64,
    reflection_drops: AtomicU64,
    route_miss_drops: AtomicU64,
    decode_drops: AtomicU64,
    queue_full_drops: AtomicU64,
    subscriber_queue_drops: AtomicU64,
}

impl PubSubIngressCounters {
    fn snapshot(&self) -> PubSubIngressStats {
        PubSubIngressStats {
            accepted: self.accepted.load(Ordering::Relaxed),
            delivered_local: self.delivered_local.load(Ordering::Relaxed),
            forwarded_frames: self.forwarded_frames.load(Ordering::Relaxed),
            duplicate_drops: self.duplicate_drops.load(Ordering::Relaxed),
            ttl_drops: self.ttl_drops.load(Ordering::Relaxed),
            reflection_drops: self.reflection_drops.load(Ordering::Relaxed),
            route_miss_drops: self.route_miss_drops.load(Ordering::Relaxed),
            decode_drops: self.decode_drops.load(Ordering::Relaxed),
            queue_full_drops: self.queue_full_drops.load(Ordering::Relaxed),
            subscriber_queue_drops: self.subscriber_queue_drops.load(Ordering::Relaxed),
        }
    }
}

pub trait PubSubIngressHandler: Send + Sync {
    fn handle_pubsub_frame(
        &self,
        authenticated_source_peer_id: &PeerId,
        payload: crate::AlignedBytes,
    ) -> Result<()>;

    fn handle_pubsub_frame_borrowed(
        &self,
        authenticated_source_peer_id: &PeerId,
        payload: &[u8],
    ) -> Result<()> {
        self.handle_pubsub_frame(
            authenticated_source_peer_id,
            crate::AlignedBytes::from_pooled_slice(
                payload,
                Arc::new(crate::AlignedBytesPool::default()),
            ),
        )
    }
}

pub trait PubSubRouteProvider: Send + Sync {
    fn group_destinations(
        &self,
        topic_key: u64,
        destinations: &[PeerId],
    ) -> HashMap<PeerId, Arc<[PeerId]>>;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum SubscriptionKind {
    Owned { topic_key: u64, type_hash: u64 },
    Borrowed { topic_key: u64, type_hash: u64 },
    Type { type_hash: u64 },
}

/// RAII handle for a routed-pubsub subscription (ACTOR_REM_2 R13a).
///
/// Dropping the handle unsubscribes: the subscriber entry is removed from the
/// map and its worker task is torn down. Holding the handle does NOT keep the
/// [`RoutedPubSub`] engine alive — it holds only a `Weak` back-reference, so
/// engine shutdown is never blocked by a forgotten handle.
///
/// Explicit [`RoutedPubSub::unsubscribe`] consumes the handle and is
/// idempotent with `Drop` (release happens exactly once, guarded by an
/// atomic flag).
#[derive(Debug)]
pub struct PubSubSubscription {
    kind: SubscriptionKind,
    id: u64,
    pubsub: Weak<RoutedPubSub>,
    released: AtomicBool,
}

impl PubSubSubscription {
    /// Removes the subscription exactly once. Returns whether an entry was
    /// actually removed (false on second release or when the engine is gone).
    fn release(&self) -> bool {
        if self.released.swap(true, Ordering::AcqRel) {
            return false;
        }
        let Some(pubsub) = self.pubsub.upgrade() else {
            return false;
        };
        pubsub.remove_subscription(self.kind, self.id)
    }
}

impl Drop for PubSubSubscription {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Default)]
struct InterestState {
    local_counts: HashMap<TopicKey, usize>,
    /// Desired-state generation per topic: bumped on every 0->1 / 1->0
    /// local-subscriber-count transition. Shares its lifecycle with
    /// `local_counts` — an entry is only removed once the dispatch loop in
    /// `drive_interest_dispatch` has converged on the "absent" state for
    /// that topic, so a topic that churns to zero subscribers does not
    /// leak an entry here forever (contrast the pre-fix version of this
    /// map, which only ever inserted).
    generations: HashMap<TopicKey, u64>,
    /// Topics with a `note_interest` register/unregister dispatch loop
    /// currently running. Single-flights dispatch per topic: while a loop
    /// is in flight, further transitions only bump `generations` (observed
    /// by the in-flight loop's post-await revalidation) instead of
    /// spawning a second, independently-racing task. This is what
    /// eliminates the TOCTOU between two temporally-overlapping
    /// register/unregister calls for the same topic — there is only ever
    /// one registry call for a topic in flight at a time, and the last one
    /// dispatched is always for the most recent generation.
    dispatch_in_flight: HashMap<TopicKey, u64>,
    /// Source of unique per-claim tokens for `dispatch_in_flight`.
    next_claim_token: u64,
    /// Wakes any retry backoff sleep in `drive_interest_dispatch` immediately
    /// when a topic's desired-state generation advances.
    generation_notify: Arc<tokio::sync::Notify>,
    #[cfg(test)]
    dispatch_abort: HashMap<TopicKey, tokio::task::AbortHandle>,
}

/// Ownership of one topic's single-flight interest-update claim. The claim
/// is identified by a unique token, and `Drop` releases the claim only if the
/// token still matches. A cancelled update (aborted task, dropped future, or
/// a runtime torn down before the task ever polled) therefore frees its own
/// claim so the next transition can spawn a replacement, while a stale guard
/// dropping late can never clear a newer update's claim.
struct InterestClaim {
    state: Arc<Mutex<InterestState>>,
    topic_key: TopicKey,
    token: u64,
}

impl InterestClaim {
    /// Takes the claim for `topic_key` if no update currently holds it.
    fn acquire(
        state_arc: &Arc<Mutex<InterestState>>,
        state: &mut InterestState,
        topic_key: TopicKey,
    ) -> Option<Self> {
        if state.dispatch_in_flight.contains_key(&topic_key) {
            return None;
        }
        let token = state.next_claim_token;
        state.next_claim_token = token.wrapping_add(1);
        state.dispatch_in_flight.insert(topic_key, token);
        Some(Self {
            state: Arc::clone(state_arc),
            topic_key,
            token,
        })
    }

    /// Releases the claim on an already-locked state (convergence path).
    fn release_locked(&self, state: &mut InterestState) {
        if state.dispatch_in_flight.get(&self.topic_key) == Some(&self.token) {
            state.dispatch_in_flight.remove(&self.topic_key);
        }
    }
}

impl Drop for InterestClaim {
    fn drop(&mut self) {
        let mut state = match self.state.lock() {
            Ok(g) => g,
            Err(e) => e.into_inner(),
        };
        self.release_locked(&mut state);
    }
}

pub struct RoutedPubSub {
    /// Back-reference handed to RAII subscription handles so their `Drop`
    /// can unsubscribe without keeping the engine alive. Always set: every
    /// constructor goes through `Arc::new_cyclic`.
    weak_self: Weak<RoutedPubSub>,
    /// The single tokio runtime that owns all pubsub background work
    /// (subscriber delivery workers, interest updates, the control plane).
    /// Captured once at `install`; never re-derived from the caller.
    runtime: tokio::runtime::Handle,
    registry: Arc<crate::registry::GossipRegistry>,
    local_peer_id: PeerId,
    subscribers: ArcSwap<SubscriberMap>,
    borrowed_subscribers: ArcSwap<BorrowedSubscriberMap>,
    hot_borrowed_subscriber: ArcSwapOption<HotBorrowedSubscriber>,
    type_subscribers: ArcSwap<TypeSubscriberMap>,
    /// Serializes the seven subscriber-map writers (subscribe_* /
    /// remove_*_subscriber). Each writer performs a
    /// `load_full -> clone -> mutate -> store` read-modify-write on an
    /// `ArcSwap` map; without mutual exclusion two concurrent writers both
    /// clone the same snapshot and the second `store` silently erases the
    /// first writer's update (a subscriber then holds a live
    /// `PubSubSubscription` handle with no map entry — permanent silent
    /// delivery loss — or a dropped subscription keeps its stale entry).
    /// Holding the guard across `refresh_hot_borrowed_subscriber` and
    /// `note_interest` linearizes the hot-cache and interest-count updates
    /// with the subscriber maps so out-of-order `note_interest(T, false)`
    /// cannot race past a concurrent subscribe. Readers stay lock-free
    /// (`ArcSwap::load`); strict lock ordering is
    /// `subscriber_write_lock` -> `interest_state` (never reversed).
    subscriber_write_lock: Mutex<()>,
    interest_state: Arc<Mutex<InterestState>>,
    route_groups: ArcSwap<TopicRouteGroups>,
    hot_route_groups: ArcSwapOption<HotRouteGroups>,
    conns: ArcSwap<HashMap<PeerId, Arc<ArcSwapOption<crate::RemoteConnection>>>>,
    seen_messages: ShardedSeenMessages,
    counters: PubSubIngressCounters,
    next_sub_id: AtomicU64,
    msg_id_epoch: u64,
    next_msg_id: AtomicU64,
    route_provider: ArcSwap<Option<Arc<dyn PubSubRouteProvider>>>,
    route_provider_revision: Arc<AtomicU64>,
    route_provider_change_notify: Arc<tokio::sync::Notify>,
    /// Serializes route-snapshot rebuilds. This is control-plane only;
    /// publish and ingress never acquire it.
    control_plane_refresh_lock: AsyncMutex<()>,
    last_actor_routing_revision: AtomicU64,
    last_connection_routing_revision: AtomicU64,
    last_route_provider_revision: AtomicU64,
    #[cfg(test)]
    control_plane_refreshes: AtomicU64,
    /// Test-only gate for opening the exact gap between the revision check and
    /// construction of the control-plane select. A provider notification can
    /// be consumed in this window, so the provider wait future itself must
    /// re-check the revision instead of relying on the permit.
    #[cfg(test)]
    control_plane_wait_hook_enabled: AtomicBool,
    #[cfg(test)]
    control_plane_wait_hook_entered: Arc<tokio::sync::Notify>,
    #[cfg(test)]
    control_plane_wait_hook_release: Arc<tokio::sync::Notify>,
}

/// Fires the test-only subscriber-map RMW hook (see
/// `test_helpers::fire_pubsub_subscriber_rmw_hook`). Compiles to nothing in
/// production builds; with test helpers enabled but no hook installed the
/// cost is a single relaxed atomic load.
#[inline]
fn subscriber_rmw_window_hook() {
    #[cfg(any(test, feature = "test-helpers"))]
    crate::test_helpers::fire_pubsub_subscriber_rmw_hook();
}

/// Fires the test-only interest-dispatch hook (see
/// `test_helpers::fire_pubsub_interest_dispatch_hook`) immediately before
/// a `note_interest` background task issues its register/unregister
/// registry call. Compiles to a no-op in production builds.
#[inline]
#[cfg(any(test, feature = "test-helpers"))]
async fn interest_dispatch_hook(topic_key: u64, present: bool) {
    crate::test_helpers::fire_pubsub_interest_dispatch_hook(topic_key, present).await;
}

#[inline]
#[cfg(not(any(test, feature = "test-helpers")))]
async fn interest_dispatch_hook(_topic_key: u64, _present: bool) {}

impl RoutedPubSub {
    pub async fn install(registry: Arc<crate::registry::GossipRegistry>) -> Arc<Self> {
        crate::typed::prewarm_pooled_byte_buffers(
            FAST_FRAME_POOL_BUFFERS,
            FAST_FRAME_POOL_BUFFER_CAPACITY,
        );
        // The one runtime that owns this engine's background work. `install`
        // is async, so a runtime context is guaranteed here.
        let runtime = tokio::runtime::Handle::current();
        let msg_id_epoch = new_msg_id_epoch();
        let this = Arc::new_cyclic(|weak_self| Self {
            weak_self: Weak::clone(weak_self),
            runtime: runtime.clone(),
            local_peer_id: registry.peer_id.clone(),
            registry,
            subscribers: ArcSwap::from_pointee(HashMap::new()),
            borrowed_subscribers: ArcSwap::from_pointee(HashMap::new()),
            hot_borrowed_subscriber: ArcSwapOption::empty(),
            type_subscribers: ArcSwap::from_pointee(HashMap::new()),
            subscriber_write_lock: Mutex::new(()),
            interest_state: Arc::new(Mutex::new(InterestState::default())),
            route_groups: ArcSwap::from_pointee(HashMap::new()),
            hot_route_groups: ArcSwapOption::empty(),
            conns: ArcSwap::from_pointee(HashMap::new()),
            seen_messages: new_seen_messages(),
            counters: PubSubIngressCounters::default(),
            next_sub_id: AtomicU64::new(1),
            msg_id_epoch,
            next_msg_id: AtomicU64::new(1),
            route_provider: ArcSwap::from_pointee(None),
            route_provider_revision: Arc::new(AtomicU64::new(0)),
            route_provider_change_notify: Arc::new(tokio::sync::Notify::new()),
            control_plane_refresh_lock: AsyncMutex::new(()),
            last_actor_routing_revision: AtomicU64::new(u64::MAX),
            last_connection_routing_revision: AtomicU64::new(u64::MAX),
            last_route_provider_revision: AtomicU64::new(u64::MAX),
            #[cfg(test)]
            control_plane_refreshes: AtomicU64::new(0),
            #[cfg(test)]
            control_plane_wait_hook_enabled: AtomicBool::new(false),
            #[cfg(test)]
            control_plane_wait_hook_entered: Arc::new(tokio::sync::Notify::new()),
            #[cfg(test)]
            control_plane_wait_hook_release: Arc::new(tokio::sync::Notify::new()),
        });
        this.registry
            .set_pubsub_ingress_handler(Arc::clone(&this))
            .await;
        Self::spawn_control_plane(&this);
        this
    }

    pub fn set_route_provider(&self, provider: Arc<dyn PubSubRouteProvider>) {
        self.route_provider.store(Arc::new(Some(provider)));
        self.route_provider_revision.fetch_add(1, Ordering::AcqRel);
        self.route_provider_change_notify.notify_one();
    }

    fn next_msg_id(&self) -> u128 {
        let counter = self.next_msg_id.fetch_add(1, Ordering::Relaxed);
        (u128::from(self.msg_id_epoch) << 64) | u128::from(counter)
    }

    pub fn stats(&self) -> PubSubIngressStats {
        self.counters.snapshot()
    }

    /// Takes the subscriber-map writer lock (see `subscriber_write_lock`).
    /// A poisoned lock is recovered: the maps are only ever replaced
    /// wholesale via `store`, so a writer that panicked mid-window leaves
    /// the last consistent snapshot in place.
    fn lock_subscriber_writes(&self) -> std::sync::MutexGuard<'_, ()> {
        match self.subscriber_write_lock.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    pub fn subscribe_bytes(
        &self,
        topic_key: u64,
        type_hash: u64,
        deliver: impl Fn(Bytes) + Send + Sync + 'static,
    ) -> PubSubSubscription {
        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        let key = (topic_key, type_hash);
        let write_guard = self.lock_subscriber_writes();
        let mut next = (*self.subscribers.load_full()).clone();
        subscriber_rmw_window_hook();
        let mut topic_subs = next.get(&key).map(|subs| subs.to_vec()).unwrap_or_default();
        topic_subs.push(SubscriberEntry::new(id, &self.runtime, deliver));
        next.insert(key, Arc::from(topic_subs.into_boxed_slice()));
        self.subscribers.store(Arc::new(next));
        self.note_interest(topic_key, true);
        drop(write_guard);
        self.make_handle(
            SubscriptionKind::Owned {
                topic_key,
                type_hash,
            },
            id,
        )
    }

    pub fn subscribe_borrowed_bytes(
        &self,
        topic_key: u64,
        type_hash: u64,
        deliver: impl Fn(&[u8]) + Send + Sync + 'static,
    ) -> PubSubSubscription {
        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        let key = (topic_key, type_hash);
        let write_guard = self.lock_subscriber_writes();
        let mut next = (*self.borrowed_subscribers.load_full()).clone();
        subscriber_rmw_window_hook();
        let mut topic_subs = next.get(&key).map(|subs| subs.to_vec()).unwrap_or_default();
        let entry = BorrowedSubscriberEntry::new(id, &self.runtime, deliver);
        topic_subs.push(entry);
        self.refresh_hot_borrowed_subscriber(key, &topic_subs);
        next.insert(key, Arc::from(topic_subs.into_boxed_slice()));
        self.borrowed_subscribers.store(Arc::new(next));
        self.note_interest(topic_key, true);
        drop(write_guard);
        self.make_handle(
            SubscriptionKind::Borrowed {
                topic_key,
                type_hash,
            },
            id,
        )
    }

    pub fn subscribe_borrowed_bytes_with_metadata(
        &self,
        topic_key: u64,
        type_hash: u64,
        deliver: impl Fn(&[u8], PubSubFrameMetadata) + Send + Sync + 'static,
    ) -> PubSubSubscription {
        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        let key = (topic_key, type_hash);
        let write_guard = self.lock_subscriber_writes();
        let mut next = (*self.borrowed_subscribers.load_full()).clone();
        subscriber_rmw_window_hook();
        let mut topic_subs = next.get(&key).map(|subs| subs.to_vec()).unwrap_or_default();
        let entry = BorrowedSubscriberEntry::new_with_metadata(id, &self.runtime, deliver);
        topic_subs.push(entry);
        self.refresh_hot_borrowed_subscriber(key, &topic_subs);
        next.insert(key, Arc::from(topic_subs.into_boxed_slice()));
        self.borrowed_subscribers.store(Arc::new(next));
        self.note_interest(topic_key, true);
        drop(write_guard);
        self.make_handle(
            SubscriptionKind::Borrowed {
                topic_key,
                type_hash,
            },
            id,
        )
    }

    pub fn subscribe_type_bytes(
        &self,
        type_hash: u64,
        deliver: impl Fn(u64, Bytes) + Send + Sync + 'static,
    ) -> PubSubSubscription {
        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        let _write_guard = self.lock_subscriber_writes();
        let mut next = (*self.type_subscribers.load_full()).clone();
        subscriber_rmw_window_hook();
        let mut subs = next
            .get(&type_hash)
            .map(|subs| subs.to_vec())
            .unwrap_or_default();
        subs.push(TypeSubscriberEntry::new(id, &self.runtime, deliver));
        next.insert(type_hash, Arc::from(subs.into_boxed_slice()));
        self.type_subscribers.store(Arc::new(next));
        self.make_handle(SubscriptionKind::Type { type_hash }, id)
    }

    fn make_handle(&self, kind: SubscriptionKind, id: u64) -> PubSubSubscription {
        PubSubSubscription {
            kind,
            id,
            pubsub: Weak::clone(&self.weak_self),
            released: AtomicBool::new(false),
        }
    }

    /// Explicitly releases a subscription. Consumes the handle; equivalent to
    /// dropping it, and idempotent with `Drop` (the handle's release flag
    /// guarantees the removal runs at most once). Returns whether a live
    /// subscription entry was removed.
    pub fn unsubscribe(&self, sub: PubSubSubscription) -> bool {
        sub.release()
    }

    fn remove_subscription(&self, kind: SubscriptionKind, id: u64) -> bool {
        match kind {
            SubscriptionKind::Owned {
                topic_key,
                type_hash,
            } => self.remove_owned_subscriber(topic_key, type_hash, id),
            SubscriptionKind::Borrowed {
                topic_key,
                type_hash,
            } => self.remove_borrowed_subscriber(topic_key, type_hash, id),
            SubscriptionKind::Type { type_hash } => self.remove_type_subscriber(type_hash, id),
        }
    }

    fn remove_owned_subscriber(&self, topic_key: u64, type_hash: u64, id: u64) -> bool {
        let key = (topic_key, type_hash);
        let write_guard = self.lock_subscriber_writes();
        let current = self.subscribers.load_full();
        subscriber_rmw_window_hook();
        let Some(existing) = current.get(&key) else {
            return false;
        };
        if existing.is_empty() {
            return false;
        }
        let mut next = current.as_ref().clone();
        let mut topic_subs = existing.to_vec();
        let Some(pos) = topic_subs.iter().position(|entry| entry.id == id) else {
            return false;
        };
        topic_subs.remove(pos);
        if topic_subs.is_empty() {
            next.remove(&key);
        } else {
            next.insert(key, Arc::from(topic_subs.into_boxed_slice()));
        }
        self.subscribers.store(Arc::new(next));
        self.note_interest(topic_key, false);
        drop(write_guard);
        true
    }

    fn remove_borrowed_subscriber(&self, topic_key: u64, type_hash: u64, id: u64) -> bool {
        let key = (topic_key, type_hash);
        let write_guard = self.lock_subscriber_writes();
        let current = self.borrowed_subscribers.load_full();
        subscriber_rmw_window_hook();
        let Some(existing) = current.get(&key) else {
            return false;
        };
        if existing.is_empty() {
            return false;
        }
        let mut next = current.as_ref().clone();
        let mut topic_subs = existing.to_vec();
        let Some(pos) = topic_subs.iter().position(|entry| entry.id == id) else {
            return false;
        };
        topic_subs.remove(pos);
        if topic_subs.is_empty() {
            next.remove(&key);
        } else {
            self.refresh_hot_borrowed_subscriber(key, &topic_subs);
            next.insert(key, Arc::from(topic_subs.into_boxed_slice()));
        }
        if !next.contains_key(&key) {
            self.refresh_hot_borrowed_subscriber(key, &[]);
        }
        self.borrowed_subscribers.store(Arc::new(next));
        self.note_interest(topic_key, false);
        drop(write_guard);
        true
    }

    fn remove_type_subscriber(&self, type_hash: u64, id: u64) -> bool {
        let _write_guard = self.lock_subscriber_writes();
        let current = self.type_subscribers.load_full();
        subscriber_rmw_window_hook();
        let Some(existing) = current.get(&type_hash) else {
            return false;
        };
        let Some(pos) = existing.iter().position(|entry| entry.id == id) else {
            return false;
        };
        let mut next = current.as_ref().clone();
        let mut subs = existing.to_vec();
        subs.remove(pos);
        if subs.is_empty() {
            next.remove(&type_hash);
        } else {
            next.insert(type_hash, Arc::from(subs.into_boxed_slice()));
        }
        self.type_subscribers.store(Arc::new(next));
        true
    }

    pub fn publish_typed<M>(
        &self,
        topic_key: u64,
        msg: &M,
        scope: PubSubScope,
        policy: PubSubDeliveryPolicy,
    ) -> Result<PubSubPublishStats>
    where
        M: crate::WireEncode + crate::WireType,
    {
        use bytes::Buf;
        let pooled = crate::typed::encode_typed_pooled(msg)?;
        let (body, prefix, total_len) = crate::typed::typed_payload_parts::<M>(pooled);
        let payload = crate::typed::PooledPayload::try_from_pooled_bytes(total_len, |out| {
            if let Some(prefix) = prefix {
                out.extend_from_slice(&prefix);
            }
            out.extend_from_slice(body.chunk());
        })
        .map(crate::typed::PooledPayload::into_remaining_bytes)
        .unwrap_or_else(|| {
            let mut buf = Vec::with_capacity(total_len);
            if let Some(prefix) = prefix {
                buf.extend_from_slice(&prefix);
            }
            buf.extend_from_slice(body.chunk());
            Bytes::from(buf)
        });
        self.publish_bytes(topic_key, M::TYPE_HASH, payload, scope, policy)
    }

    pub fn publish_bytes(
        &self,
        topic_key: u64,
        type_hash: u64,
        payload: Bytes,
        scope: PubSubScope,
        policy: PubSubDeliveryPolicy,
    ) -> Result<PubSubPublishStats> {
        Self::validate_delivery_mode(policy.mode)?;
        let mut stats = PubSubPublishStats::default();
        stats.local_delivered = self.deliver_local(topic_key, type_hash, Bytes::clone(&payload));
        self.publish_remote_bytes_inner(topic_key, type_hash, payload, scope, policy, &mut stats)?;
        Ok(stats)
    }

    pub fn publish_remote_bytes(
        &self,
        topic_key: u64,
        type_hash: u64,
        payload: Bytes,
        scope: PubSubScope,
        policy: PubSubDeliveryPolicy,
    ) -> Result<PubSubPublishStats> {
        let mut stats = PubSubPublishStats::default();
        self.publish_remote_bytes_inner(topic_key, type_hash, payload, scope, policy, &mut stats)?;
        Ok(stats)
    }

    pub fn publish_remote_bytes_with_metadata(
        &self,
        topic_key: u64,
        type_hash: u64,
        payload: Bytes,
        scope: PubSubScope,
        policy: PubSubDeliveryPolicy,
        metadata: PubSubFrameMetadata,
    ) -> Result<PubSubPublishStats> {
        let mut stats = PubSubPublishStats::default();
        self.publish_remote_bytes_inner_with_metadata(
            topic_key, type_hash, payload, scope, policy, metadata, &mut stats,
        )?;
        Ok(stats)
    }

    fn publish_remote_bytes_inner(
        &self,
        topic_key: u64,
        type_hash: u64,
        payload: Bytes,
        scope: PubSubScope,
        policy: PubSubDeliveryPolicy,
        stats: &mut PubSubPublishStats,
    ) -> Result<()> {
        self.publish_remote_bytes_inner_with_metadata(
            topic_key,
            type_hash,
            payload,
            scope,
            policy,
            PubSubFrameMetadata::default(),
            stats,
        )
    }

    fn publish_remote_bytes_inner_with_metadata(
        &self,
        topic_key: u64,
        type_hash: u64,
        payload: Bytes,
        scope: PubSubScope,
        policy: PubSubDeliveryPolicy,
        metadata: PubSubFrameMetadata,
        stats: &mut PubSubPublishStats,
    ) -> Result<()> {
        Self::validate_delivery_mode(policy.mode)?;
        if matches!(scope, PubSubScope::LocalOnly) || policy.hops_limit == 0 {
            return Ok(());
        }

        match scope {
            PubSubScope::LocalOnly => Ok(()),
            PubSubScope::AutoExternal | PubSubScope::ClusterWide => {
                let hot_routes = self.hot_route_groups.load();
                if let Some(hot) = hot_routes.as_ref()
                    && hot.topic_key == topic_key
                {
                    for entry in hot.entries.iter() {
                        if let Some(conn) = entry.conn.load_full()
                            && !conn.is_closed()
                        {
                            self.publish_frame_to_conn(
                                &entry.next_hop,
                                &conn,
                                entry.destinations.as_ref(),
                                topic_key,
                                type_hash,
                                payload.as_ref(),
                                policy,
                                metadata,
                                stats,
                            );
                        } else {
                            self.publish_frame_to_next_hop(
                                &entry.next_hop,
                                entry.destinations.as_ref(),
                                topic_key,
                                type_hash,
                                payload.as_ref(),
                                policy,
                                metadata,
                                stats,
                            );
                        }
                    }
                    return Ok(());
                }
                drop(hot_routes);

                let groups = self.route_groups.load();
                let Some(groups) = groups.get(&topic_key) else {
                    // R-1: no route for this topic (e.g. the owning
                    // subscriber's interest actor was TTL-reaped). Surface it
                    // via the route-miss stat instead of a silent Ok with zero
                    // sends.
                    stats.remote_route_miss = stats.remote_route_miss.saturating_add(1);
                    warn!(
                        topic = ?topic_key,
                        "publish to topic with no remote route (remote_route_miss)"
                    );
                    return Ok(());
                };
                for (next_hop, destinations) in groups.iter() {
                    self.publish_frame_to_next_hop(
                        next_hop,
                        destinations.as_ref(),
                        topic_key,
                        type_hash,
                        payload.as_ref(),
                        policy,
                        metadata,
                        stats,
                    );
                }
                Ok(())
            }
            PubSubScope::SelectedPeers(peers) => {
                let groups = if let Some(provider) = self.route_provider.load().as_ref() {
                    provider.group_destinations(topic_key, &peers)
                } else {
                    peers
                        .into_iter()
                        .filter(|peer| peer != &self.local_peer_id)
                        .map(|peer| (peer.clone(), Arc::from(vec![peer].into_boxed_slice())))
                        .collect()
                };
                for (next_hop, destinations) in &groups {
                    self.publish_frame_to_next_hop(
                        next_hop,
                        destinations.as_ref(),
                        topic_key,
                        type_hash,
                        payload.as_ref(),
                        policy,
                        metadata,
                        stats,
                    );
                }
                Ok(())
            }
        }
    }

    fn validate_delivery_mode(mode: PubSubDeliveryMode) -> Result<()> {
        if matches!(mode, PubSubDeliveryMode::AtLeastOnceHopAck) {
            return Err(GossipError::InvalidConfig(
                "PubSubDeliveryMode::AtLeastOnceHopAck is not implemented".into(),
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_frame_to_next_hop(
        &self,
        next_hop: &PeerId,
        destinations: &[PeerId],
        topic_key: u64,
        type_hash: u64,
        payload: &[u8],
        policy: PubSubDeliveryPolicy,
        metadata: PubSubFrameMetadata,
        stats: &mut PubSubPublishStats,
    ) {
        let conn = match self.lookup_next_hop_conn(next_hop) {
            Ok(conn) => conn,
            Err(err) => {
                tracing::trace!(next_hop = %next_hop, error = %err, "routed pubsub route lookup failed");
                stats.remote_transport_errors = stats.remote_transport_errors.saturating_add(1);
                return;
            }
        };
        self.publish_frame_to_conn(
            next_hop,
            &conn,
            destinations,
            topic_key,
            type_hash,
            payload,
            policy,
            metadata,
            stats,
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_frame_to_conn(
        &self,
        next_hop: &PeerId,
        conn: &crate::RemoteConnection,
        destinations: &[PeerId],
        topic_key: u64,
        type_hash: u64,
        payload: &[u8],
        policy: PubSubDeliveryPolicy,
        metadata: PubSubFrameMetadata,
        stats: &mut PubSubPublishStats,
    ) {
        for chunk in destinations.chunks(MAX_FAST_FRAME_DESTINATIONS) {
            stats.remote_attempted = stats.remote_attempted.saturating_add(1);
            // Allocate a fresh collision-free msg_id per emitted chunk across
            // all route groups and publishes so converging relay paths and
            // subsequent publishes never collide in `(origin, msg_id)` dedup.
            let chunk_msg_id = self.next_msg_id();
            let Some((frame, prefix, payload_len)) = encode_fast_frame_pooled(
                topic_key,
                type_hash,
                chunk_msg_id,
                &self.local_peer_id,
                &self.local_peer_id,
                policy.hops_limit,
                policy.mode,
                metadata,
                chunk,
                payload,
            ) else {
                stats.remote_full = stats.remote_full.saturating_add(1);
                self.counters
                    .queue_full_drops
                    .fetch_add(1, Ordering::Relaxed);
                continue;
            };
            match conn.try_pubsub_frame_pooled(frame, prefix, payload_len) {
                Ok(()) => stats.remote_enqueued = stats.remote_enqueued.saturating_add(1),
                Err(GossipError::WriteQueueFull) => {
                    stats.remote_full = stats.remote_full.saturating_add(1);
                    self.counters
                        .queue_full_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    tracing::trace!(next_hop = %next_hop, error = %err, "routed pubsub send failed");
                    stats.remote_transport_errors = stats.remote_transport_errors.saturating_add(1)
                }
            }
        }
    }

    pub async fn refresh_control_plane(&self) {
        self.refresh_control_plane_inner().await;
    }

    async fn refresh_control_plane_if_changed(&self) {
        self.refresh_control_plane_inner().await;
    }

    async fn refresh_control_plane_inner(&self) {
        let _refresh_guard = self.control_plane_refresh_lock.lock().await;
        #[cfg(test)]
        self.control_plane_refreshes.fetch_add(1, Ordering::Relaxed);

        // A route rebuild reads several independently revisioned projections.
        // Keep the refresh lock across the whole operation, then verify that
        // none of those revisions changed while the snapshot was assembled.
        // Publishing the route map with a revision captured before a concurrent
        // mutation would acknowledge that mutation without incorporating it;
        // the control-plane loop could then park until the fallback timer.
        loop {
            let actor_revision = self.registry.actor_state.pubsub_routing_revision();
            let connection_revision = self.registry.connection_pool.routing_revision();
            let provider_revision = self.route_provider_revision.load(Ordering::Acquire);
            let has_provider = self.route_provider.load().is_some();
            if self.last_actor_routing_revision.load(Ordering::Acquire) == actor_revision
                && self
                    .last_connection_routing_revision
                    .load(Ordering::Acquire)
                    == connection_revision
                && self.last_route_provider_revision.load(Ordering::Acquire) == provider_revision
                && self
                    .conns
                    .load()
                    .values()
                    .all(|slot| slot.load().as_ref().is_some_and(|conn| !conn.is_closed()))
                // A provider is intentionally re-evaluated on every actual
                // refresh. Its public trait accepts `&self`, so interior
                // mutable topology has no revision to wake this loop; the
                // one-second fallback is the provider's invalidation path.
                && !has_provider
            {
                return;
            }

            let mut interests: HashMap<TopicKey, HashSet<PeerId>> = HashMap::new();
            for (name, location) in self.registry.snapshot_known_actors() {
                if let Some((topic, peer)) = parse_interest_name(&name)
                    && location.peer_id == peer
                {
                    interests.entry(topic).or_default().insert(peer);
                }
            }

            let provider = self.route_provider.load_full();
            let mut next_routes = HashMap::new();
            let mut next_conns = (*self.conns.load_full()).clone();
            for (topic, peers) in interests {
                let peers: Vec<PeerId> = peers
                    .into_iter()
                    .filter(|peer| peer != &self.local_peer_id)
                    .collect();
                if peers.is_empty() {
                    continue;
                }
                let grouped = if let Some(provider) = provider.as_ref() {
                    provider.group_destinations(topic, &peers)
                } else {
                    peers
                        .into_iter()
                        .map(|peer| (peer.clone(), Arc::from(vec![peer].into_boxed_slice())))
                        .collect()
                };

                // Subscriptions are gated on the pool already holding a live
                // connection to each next-hop. We deliberately do NOT call
                // `client.lookup_peer` here: it goes through
                // `pool.get_connection_to_peer` → `get_connection_by_peer_id`,
                // which warn-logs the "No connection found for peer" pair on
                // every miss (`connection_pool::pool_connect.rs:669-682`).
                // Before route changes became event-driven, this refresh ticked
                // every 25 ms. An unreachable peer whose interest entry is being
                // re-gossiped to us produces ~80 warn lines/sec — observed on
                // `stratum-devnet-a` 2026-05-11.
                //
                // Connection lifecycle belongs to the gossip/peer-discovery
                // layer (`peer_discovery.rs`), not to pubsub. We just
                // observe pool state via the non-warning
                // `lookup_connected_peer` and route only to next-hops the
                // pool currently has a usable connection for. When a peer
                // (re)connects, the next refresh tick picks it up. When a
                // peer drops, the next refresh tick removes it — the user's
                // "subscription terminates on disconnect; re-subscribes on
                // reconnect" invariant.
                let mut routable: HashMap<PeerId, Arc<[PeerId]>> = HashMap::new();
                for (next_hop, destinations) in grouped {
                    let cached_live = next_conns
                        .get(&next_hop)
                        .and_then(|slot| slot.load_full())
                        .map(|conn| {
                            !conn.is_closed()
                                && conn.instance_id().is_some()
                                && conn.instance_id()
                                    == self
                                        .registry
                                        .connection_pool
                                        .current_peer_connection_instance(&next_hop)
                        })
                        .unwrap_or(false);
                    if cached_live {
                        routable.insert(next_hop, destinations);
                        continue;
                    }
                    // Silent pre-check: only resolve a peer session slot when
                    // the pool already holds a usable connection.
                    if !self
                        .registry
                        .connection_pool
                        .has_connection_by_peer_id(&next_hop)
                    {
                        next_conns.remove(&next_hop);
                        continue;
                    }
                    let slot = self
                        .registry
                        .connection_pool
                        .peer_live_connection_slot(&next_hop);
                    if slot.load().as_ref().is_some_and(|conn| !conn.is_closed()) {
                        next_conns.insert(next_hop.clone(), slot);
                        routable.insert(next_hop, destinations);
                    } else {
                        next_conns.remove(&next_hop);
                    }
                }
                if !routable.is_empty() {
                    next_routes.insert(topic, Arc::new(routable));
                }
            }
            // ACTOR_REM_2 R13(b): the conns cache is cloned forward each tick and
            // only next-hops in the current interest set are visited above, so a
            // peer that stops being any topic's next-hop would be carried forever.
            // Retain only next-hops referenced by a current route (they are
            // re-added by the loop above when interest and a live connection
            // return), keeping the cache bounded by live routes, not history.
            let live_next_hops: std::collections::HashSet<PeerId> = next_routes
                .values()
                .flat_map(|groups| groups.keys().cloned())
                .collect();
            next_conns.retain(|next_hop, _| live_next_hops.contains(next_hop));

            // Do not acknowledge a revision that changed while the snapshot
            // was being built. The next pass incorporates that mutation before
            // this refresh publishes any state or baseline.
            let actor_after = self.registry.actor_state.pubsub_routing_revision();
            let connection_after = self.registry.connection_pool.routing_revision();
            let provider_after = self.route_provider_revision.load(Ordering::Acquire);
            if actor_after != actor_revision
                || connection_after != connection_revision
                || provider_after != provider_revision
            {
                continue;
            }

            self.refresh_hot_route_groups(&next_routes, &next_conns);
            self.route_groups.store(Arc::new(next_routes));
            self.conns.store(Arc::new(next_conns));
            self.last_actor_routing_revision
                .store(actor_revision, Ordering::Release);
            self.last_connection_routing_revision
                .store(connection_revision, Ordering::Release);
            self.last_route_provider_revision
                .store(provider_revision, Ordering::Release);
            return;
        }
    }

    fn refresh_hot_route_groups(
        &self,
        routes: &HashMap<TopicKey, Arc<RouteGroups>>,
        conns: &HashMap<PeerId, Arc<ArcSwapOption<crate::RemoteConnection>>>,
    ) {
        if routes.len() == 1
            && let Some((&topic_key, groups)) = routes.iter().next()
        {
            let mut entries = Vec::with_capacity(groups.len());
            for (next_hop, destinations) in groups.iter() {
                let Some(conn) = conns.get(next_hop) else {
                    self.hot_route_groups.store(None);
                    return;
                };
                entries.push(HotRouteEntry {
                    next_hop: next_hop.clone(),
                    destinations: Arc::clone(destinations),
                    conn: Arc::clone(conn),
                });
            }
            self.hot_route_groups.store(Some(Arc::new(HotRouteGroups {
                topic_key,
                entries: entries.into_boxed_slice().into(),
            })));
        } else {
            self.hot_route_groups.store(None);
        }
    }

    fn deliver_local(&self, topic_key: u64, type_hash: u64, payload: Bytes) -> u32 {
        let mut delivered = 0u32;
        let borrowed_subscribers = self.borrowed_subscribers.load();
        if let Some(callbacks) = borrowed_subscribers.get(&(topic_key, type_hash)).cloned() {
            for entry in callbacks.iter() {
                if entry.enqueue(Bytes::clone(&payload), PubSubFrameMetadata::default()) {
                    delivered = delivered.saturating_add(1);
                } else {
                    self.counters
                        .subscriber_queue_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        drop(borrowed_subscribers);

        let subscribers = self.subscribers.load();
        if let Some(callbacks) = subscribers.get(&(topic_key, type_hash)).cloned() {
            for entry in callbacks.iter() {
                if entry.enqueue(Bytes::clone(&payload)) {
                    delivered = delivered.saturating_add(1);
                } else {
                    self.counters
                        .subscriber_queue_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        drop(subscribers);

        let type_subscribers = self.type_subscribers.load();
        if let Some(callbacks) = type_subscribers.get(&type_hash).cloned() {
            for callback in callbacks.iter() {
                if callback.enqueue(topic_key, Bytes::clone(&payload)) {
                    delivered = delivered.saturating_add(1);
                } else {
                    self.counters
                        .subscriber_queue_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        delivered
    }

    fn deliver_local_borrowed(
        &self,
        topic_key: u64,
        type_hash: u64,
        payload: &[u8],
        metadata: PubSubFrameMetadata,
    ) -> u32 {
        let hot_subscriber = self.hot_borrowed_subscriber.load();
        if let Some(hot) = hot_subscriber.as_ref()
            && hot.key == (topic_key, type_hash)
        {
            let subscribers = self.subscribers.load();
            let has_owned_subscribers = subscribers
                .get(&(topic_key, type_hash))
                .is_some_and(|callbacks| !callbacks.is_empty());
            drop(subscribers);

            let type_subscribers = self.type_subscribers.load();
            let has_type_subscribers = type_subscribers
                .get(&type_hash)
                .is_some_and(|callbacks| !callbacks.is_empty());
            drop(type_subscribers);

            if !has_owned_subscribers && !has_type_subscribers {
                if hot.entry.enqueue(Bytes::copy_from_slice(payload), metadata) {
                    return 1;
                }
                self.counters
                    .subscriber_queue_drops
                    .fetch_add(1, Ordering::Relaxed);
                return 0;
            }
        }
        drop(hot_subscriber);

        let mut delivered = 0u32;
        let mut shared_payload: Option<Bytes> = None;
        let borrowed_subscribers = self.borrowed_subscribers.load();
        if let Some(callbacks) = borrowed_subscribers.get(&(topic_key, type_hash)).cloned() {
            let owned = shared_payload
                .get_or_insert_with(|| Bytes::copy_from_slice(payload))
                .clone();
            for entry in callbacks.iter() {
                if entry.enqueue(Bytes::clone(&owned), metadata) {
                    delivered = delivered.saturating_add(1);
                } else {
                    self.counters
                        .subscriber_queue_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        drop(borrowed_subscribers);

        let subscribers = self.subscribers.load();
        if let Some(callbacks) = subscribers.get(&(topic_key, type_hash)).cloned() {
            let owned = shared_payload
                .get_or_insert_with(|| Bytes::copy_from_slice(payload))
                .clone();
            for entry in callbacks.iter() {
                if entry.enqueue(Bytes::clone(&owned)) {
                    delivered = delivered.saturating_add(1);
                } else {
                    self.counters
                        .subscriber_queue_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        drop(subscribers);

        let type_subscribers = self.type_subscribers.load();
        if let Some(callbacks) = type_subscribers.get(&type_hash).cloned() {
            let owned = shared_payload
                .get_or_insert_with(|| Bytes::copy_from_slice(payload))
                .clone();
            for callback in callbacks.iter() {
                if callback.enqueue(topic_key, Bytes::clone(&owned)) {
                    delivered = delivered.saturating_add(1);
                } else {
                    self.counters
                        .subscriber_queue_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
        }
        delivered
    }

    fn refresh_hot_borrowed_subscriber(
        &self,
        key: SubscriberKey,
        entries: &[BorrowedSubscriberEntry],
    ) {
        if entries.len() == 1 {
            self.hot_borrowed_subscriber
                .store(Some(Arc::new(HotBorrowedSubscriber {
                    key,
                    entry: entries[0].clone(),
                })));
        } else {
            self.hot_borrowed_subscriber.store(None);
        }
    }

    fn lookup_next_hop_conn(&self, next_hop: &PeerId) -> Result<crate::RemoteConnection> {
        let conns = self.conns.load();
        if let Some(slot) = conns.get(next_hop)
            && let Some(conn) = slot.load_full()
            && !conn.is_closed()
        {
            return Ok((*conn).clone());
        }
        drop(conns);
        if self
            .registry
            .connection_pool
            .has_connection_by_peer_id(next_hop)
        {
            let slot = self
                .registry
                .connection_pool
                .peer_live_connection_slot(next_hop);
            if let Some(conn) = slot.load_full()
                && !conn.is_closed()
            {
                self.conns.rcu(|current| {
                    let mut next = (**current).clone();
                    next.insert(next_hop.clone(), Arc::clone(&slot));
                    Arc::new(next)
                });
                return Ok((*conn).clone());
            }
        }
        self.counters
            .route_miss_drops
            .fetch_add(1, Ordering::Relaxed);
        Err(GossipError::ActorNotFound("missing pubsub next-hop".into()))
    }

    fn note_interest(&self, topic_key: u64, present: bool) {
        let claim = {
            let mut state = match self.interest_state.lock() {
                Ok(g) => g,
                Err(e) => e.into_inner(),
            };
            let prev = state.local_counts.get(&topic_key).copied().unwrap_or(0);
            let next = if present {
                prev.saturating_add(1)
            } else {
                prev.saturating_sub(1)
            };
            if next == 0 {
                state.local_counts.remove(&topic_key);
            } else {
                state.local_counts.insert(topic_key, next);
            }

            let is_transition = (present && prev == 0) || (!present && prev == 1);
            if is_transition {
                let next_generation = state
                    .generations
                    .get(&topic_key)
                    .copied()
                    .unwrap_or(0)
                    .saturating_add(1);
                state.generations.insert(topic_key, next_generation);
                state.generation_notify.notify_waiters();
            }

            // Single-flight per topic: if a dispatch loop is already
            // running for this topic, do not spawn a second, independent
            // task that would race the first on the registry call. The
            // generation bump above is enough — the in-flight loop
            // re-reads `local_counts`/`generations` after every registry
            // `.await` and keeps dispatching until it observes no change,
            // so it will pick up this transition itself. This is what
            // makes the last dispatched registry call always correspond
            // to the most recent desired state (R6a fix).
            if is_transition {
                InterestClaim::acquire(&self.interest_state, &mut state, topic_key)
            } else {
                None
            }
        };

        if let Some(claim) = claim {
            let registry = Arc::clone(&self.registry);
            let peer = self.local_peer_id.clone();
            let interest_state = Arc::clone(&self.interest_state);
            // Always the runtime captured at `install`: never the caller's.
            // The claim moves into the task so that it is released if the
            // task is cancelled or dropped without ever running.
            let _abort = self
                .runtime
                .spawn(async move {
                    Self::drive_interest_dispatch(interest_state, registry, peer, topic_key, claim)
                        .await;
                })
                .abort_handle();
            #[cfg(test)]
            {
                let mut state = match self.interest_state.lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                };
                state.dispatch_abort.insert(topic_key, _abort);
            }
        }
    }

    /// Test-only: cancels the in-flight interest-dispatch task for `topic_key`
    /// (as a dropped future / aborted task would be). Returns whether a task
    /// was found.
    #[cfg(test)]
    fn abort_interest_dispatch_for_test(&self, topic_key: u64) -> bool {
        let abort = {
            let mut state = match self.interest_state.lock() {
                Ok(g) => g,
                Err(e) => e.into_inner(),
            };
            state.dispatch_abort.remove(&topic_key)
        };
        match abort {
            Some(abort) => {
                abort.abort();
                true
            }
            None => false,
        }
    }

    /// Single-flight interest-dispatch loop for `topic_key`. Only one of
    /// these ever runs per topic at a time (enforced by
    /// `InterestState::dispatch_in_flight` in `note_interest`). Each
    /// iteration reads the *current* desired state under the lock,
    /// releases the lock, performs the (slow) registry call, then
    /// re-locks and compares generations: if the generation is unchanged
    /// the desired state did not move during the `.await` and the loop
    /// converged; if it changed, another `note_interest` transition raced
    /// in while we were awaiting and we loop again to dispatch the latest
    /// state. This removes the TOCTOU entirely — the registry is never
    /// called from two concurrently in-flight tasks for the same topic —
    /// and it is last-write-wins by construction rather than by
    /// whichever `.await` happens to resolve first (R6a).
    ///
    /// `generations` and `local_counts` share one lifecycle: the
    /// `generations` entry for a topic is only removed once this loop
    /// converges on the "absent" state, which prevents it from growing
    /// without bound under topic churn (R6b).
    async fn drive_interest_dispatch(
        interest_state: Arc<Mutex<InterestState>>,
        registry: Arc<crate::registry::GossipRegistry>,
        peer: PeerId,
        topic_key: u64,
        claim: InterestClaim,
    ) {
        const INITIAL_RETRY_BACKOFF: Duration = Duration::from_millis(50);
        const MAX_RETRY_BACKOFF: Duration = Duration::from_secs(2);
        let mut retry_backoff = INITIAL_RETRY_BACKOFF;

        loop {
            let (want_present, generation, generation_notify) = {
                let state = match interest_state.lock() {
                    Ok(g) => g,
                    Err(e) => e.into_inner(),
                };
                (
                    state.local_counts.get(&topic_key).copied().unwrap_or(0) > 0,
                    state.generations.get(&topic_key).copied().unwrap_or(0),
                    Arc::clone(&state.generation_notify),
                )
            };

            interest_dispatch_hook(topic_key, want_present).await;

            let name = interest_name(topic_key, &peer);
            let result = if want_present {
                // Advertise through `advertised_addr()`, never the raw
                // `bind_addr` — a node bound to a wildcard address
                // (`0.0.0.0:<port>`, a normal deployment pattern) would
                // otherwise gossip an undialable interest-actor
                // location, starving peers of a route to it (the
                // wildcard-advertise reconnect-storm class of bug; see
                // `tests/wildcard_advertise_interest_storm.rs`). When
                // no `GossipConfig::advertise_address` override is
                // configured this can still resolve to an unspecified
                // IP; that is deliberately not rejected here.
                // Registration proceeds and the receiving side's
                // `validate_remote_actor_addr` (`registry.rs`) rewrites
                // an unspecified advertised IP using the gossiping
                // peer's own verified address — the same trust anchor
                // `resolve_peer_addr_checked` already uses for peer
                // bind-address resolution — so wildcard-bound nodes
                // work correctly with zero required configuration,
                // exactly like peer addresses already do.
                let advertised = registry.advertised_addr();
                let mut location = RemoteActorLocation::new_with_peer(advertised, peer.clone());
                location.priority = RegistrationPriority::Immediate;
                match registry
                    .register_actor_with_priority(
                        name.clone(),
                        location.clone(),
                        RegistrationPriority::Immediate,
                    )
                    .await
                {
                    Err(GossipError::ActorAlreadyExists(_))
                        if !registry
                            .actor_state
                            .local_actors
                            .contains_sync(name.as_str()) =>
                    {
                        // Evict any squatted foreign `known_actors[name]` entry
                        // for our own interest actor name, merging its vector
                        // clock so our legitimate registration causally
                        // dominates across the mesh.
                        let replaced = registry
                            .register_actor_replacing_known(name.clone(), location)
                            .await;
                        if replaced.is_ok()
                            && let Err(err) = registry.trigger_immediate_gossip().await
                        {
                            warn!(
                                error = %err,
                                "failed to trigger immediate gossip after pubsub interest reclaim"
                            );
                        }
                        replaced
                    }
                    other => other,
                }
            } else {
                registry.unregister_actor(&name).await.map(|_| ())
            };

            let should_retry = match result {
                Ok(()) => {
                    retry_backoff = INITIAL_RETRY_BACKOFF;
                    false
                }
                Err(GossipError::Shutdown) => {
                    tracing::debug!(
                        topic_key,
                        present = want_present,
                        generation,
                        "stopping pubsub interest dispatch on registry shutdown"
                    );
                    false
                }
                Err(GossipError::ActorAlreadyExists(_))
                    if want_present
                        && registry
                            .actor_state
                            .local_actors
                            .contains_sync(name.as_str()) =>
                {
                    // Desired local interest actor is already registered.
                    retry_backoff = INITIAL_RETRY_BACKOFF;
                    false
                }
                Err(err) => {
                    warn!(
                        topic_key,
                        present = want_present,
                        generation,
                        retry_in_ms = retry_backoff.as_millis() as u64,
                        error = %err,
                        "failed to update pubsub interest actor; will retry"
                    );
                    true
                }
            };

            if should_retry {
                if registry.is_shutdown().await {
                    let mut state = match interest_state.lock() {
                        Ok(g) => g,
                        Err(e) => e.into_inner(),
                    };
                    claim.release_locked(&mut state);
                    if !want_present {
                        state.generations.remove(&topic_key);
                    }
                    break;
                }

                // Wait up to `retry_backoff` unless THIS topic's generation
                // changes or the registry shuts down. An inner `sleep_until`
                // loop ensures notifications from unrelated topics neither
                // reset our backoff nor cause a premature retry.
                let deadline = tokio::time::Instant::now() + retry_backoff;
                let mut generation_moved = false;
                loop {
                    let notified = generation_notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();

                    let moved_now = {
                        let state = match interest_state.lock() {
                            Ok(g) => g,
                            Err(e) => e.into_inner(),
                        };
                        state.generations.get(&topic_key).copied().unwrap_or(0) != generation
                    };
                    if moved_now {
                        generation_moved = true;
                        break;
                    }
                    if registry.is_shutdown().await {
                        break;
                    }

                    tokio::select! {
                        _ = notified => {
                            continue;
                        }
                        _ = tokio::time::sleep_until(deadline) => {
                            break;
                        }
                    }
                }
                if generation_moved {
                    retry_backoff = INITIAL_RETRY_BACKOFF;
                } else {
                    retry_backoff = (retry_backoff * 2).min(MAX_RETRY_BACKOFF);
                }
                if registry.is_shutdown().await {
                    let mut state = match interest_state.lock() {
                        Ok(g) => g,
                        Err(e) => e.into_inner(),
                    };
                    claim.release_locked(&mut state);
                    if !want_present {
                        state.generations.remove(&topic_key);
                    }
                    break;
                }
                continue;
            }

            let mut state = match interest_state.lock() {
                Ok(g) => g,
                Err(e) => e.into_inner(),
            };
            let current_generation = state.generations.get(&topic_key).copied().unwrap_or(0);
            if current_generation == generation {
                // Converged: nothing changed while we were awaiting the
                // registry call. Release single-flight ownership.
                claim.release_locked(&mut state);
                if !want_present {
                    // The last dispatched (and now converged) state is
                    // "absent" — fold the generation bookkeeping's
                    // lifecycle into `local_counts`'s so this map does not
                    // grow without bound under topic churn (R6b).
                    state.generations.remove(&topic_key);
                }
                break;
            }
            retry_backoff = INITIAL_RETRY_BACKOFF;
            // The desired state moved during the `.await` above (another
            // `note_interest` call bumped the generation). Loop again and
            // dispatch the latest state instead of returning.
        }
    }

    fn spawn_control_plane(this: &Arc<Self>) {
        let weak = Arc::downgrade(this);
        let actor_state = Arc::clone(&this.registry.actor_state);
        let connection_pool = Arc::clone(&this.registry.connection_pool);
        let provider_revision_signal = Arc::clone(&this.route_provider_revision);
        let provider_changed = Arc::clone(&this.route_provider_change_notify);
        this.runtime.spawn(async move {
            let Some(initial) = weak.upgrade() else {
                return;
            };
            initial.refresh_control_plane().await;

            let mut actor_revision = initial.last_actor_routing_revision.load(Ordering::Acquire);
            let mut connection_revision = initial
                .last_connection_routing_revision
                .load(Ordering::Acquire);
            let mut provider_revision =
                initial.last_route_provider_revision.load(Ordering::Acquire);
            drop(initial);

            loop {
                // A provider notification can be consumed or lost while a
                // refresh holds its serialization guard. Re-check every
                // revision before constructing the next wait future so a
                // mutation that landed between refresh completion and this
                // loop iteration forces an immediate rebuild instead of
                // parking until the fallback timer.
                let current_actor_revision = actor_state.pubsub_routing_revision();
                let current_connection_revision = connection_pool.routing_revision();
                let current_provider_revision = provider_revision_signal.load(Ordering::Acquire);
                if current_actor_revision != actor_revision
                    || current_connection_revision != connection_revision
                    || current_provider_revision != provider_revision
                {
                    let Some(this) = weak.upgrade() else {
                        return;
                    };
                    this.refresh_control_plane_if_changed().await;
                    actor_revision = this.last_actor_routing_revision.load(Ordering::Acquire);
                    connection_revision = this
                        .last_connection_routing_revision
                        .load(Ordering::Acquire);
                    provider_revision = this.last_route_provider_revision.load(Ordering::Acquire);
                    continue;
                }

                #[cfg(test)]
                if let Some(this) = weak.upgrade()
                    && this
                        .control_plane_wait_hook_enabled
                        .swap(false, Ordering::AcqRel)
                {
                    this.control_plane_wait_hook_entered.notify_one();
                    this.control_plane_wait_hook_release.notified().await;
                }

                tokio::select! {
                    _ = actor_state.wait_for_pubsub_routing_change(actor_revision) => false,
                    _ = connection_pool.wait_for_routing_change(connection_revision) => false,
                    _ = wait_for_route_provider_change(
                        provider_revision_signal.as_ref(),
                        provider_changed.as_ref(),
                        provider_revision,
                    ) => false,
                    _ = tokio::time::sleep(CONTROL_PLANE_FALLBACK_INTERVAL) => true,
                };
                let Some(this) = weak.upgrade() else {
                    return;
                };
                // Both event-driven and fallback passes use the same stable
                // snapshot builder. A provider has no revision contract for
                // interior state, so every actual pass re-evaluates it; the
                // fallback is the bounded polling path when no notification
                // exists for that state change.
                this.refresh_control_plane_if_changed().await;
                actor_revision = this.last_actor_routing_revision.load(Ordering::Acquire);
                connection_revision = this
                    .last_connection_routing_revision
                    .load(Ordering::Acquire);
                provider_revision = this.last_route_provider_revision.load(Ordering::Acquire);
            }
        });
    }

    fn accept_seen_bytes(&self, origin: &[u8; 32], msg_id: u128) -> bool {
        self.seen_messages.accept(origin, msg_id)
    }
}

impl PubSubIngressHandler for RoutedPubSub {
    fn handle_pubsub_frame_borrowed(
        &self,
        authenticated_source_peer_id: &PeerId,
        payload: &[u8],
    ) -> Result<()> {
        if payload.starts_with(FAST_FRAME_MAGIC) {
            return self.handle_fast_pubsub_frame(authenticated_source_peer_id, payload);
        }

        // Only PSF1 fast frames exist on the wire; the legacy rkyv
        // `PubSubFrameV1` decode shim was removed (zero-back-compat policy).
        // Anything else is dropped with a decode stat.
        self.counters.decode_drops.fetch_add(1, Ordering::Relaxed);
        warn!(
            source = %authenticated_source_peer_id,
            len = payload.len(),
            "dropping unrecognized pubsub frame (not PSF1; legacy rkyv V1 frames unsupported)"
        );
        Ok(())
    }

    fn handle_pubsub_frame(
        &self,
        authenticated_source_peer_id: &PeerId,
        payload: crate::AlignedBytes,
    ) -> Result<()> {
        self.handle_pubsub_frame_borrowed(authenticated_source_peer_id, payload.as_ref())
    }
}

impl RoutedPubSub {
    fn handle_fast_pubsub_frame(
        &self,
        authenticated_source_peer_id: &PeerId,
        frame: &[u8],
    ) -> Result<()> {
        let Some(decoded) = FastFrameView::parse(frame) else {
            self.counters.decode_drops.fetch_add(1, Ordering::Relaxed);
            return Err(GossipError::InvalidConfig(
                "malformed fast pubsub frame".into(),
            ));
        };
        if decoded.hops_remaining == 0 {
            self.counters.ttl_drops.fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        let clamped_hops = decoded.hops_remaining.min(MAX_PUBSUB_HOPS);
        if decoded.source_peer_id != *authenticated_source_peer_id.as_bytes() {
            self.counters
                .reflection_drops
                .fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        let local_peer_id = self.local_peer_id.as_bytes();
        if decoded.origin_peer_id == *local_peer_id || decoded.source_peer_id == *local_peer_id {
            self.counters
                .reflection_drops
                .fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        if !self.accept_seen_bytes(&decoded.origin_peer_id, decoded.msg_id) {
            self.counters
                .duplicate_drops
                .fetch_add(1, Ordering::Relaxed);
            return Ok(());
        }
        self.counters.accepted.fetch_add(1, Ordering::Relaxed);

        let mut should_deliver_local = false;
        let mut has_remaining = false;
        for index in 0..decoded.destination_count {
            let Some(peer) = decoded.destination_peer_bytes_at(index) else {
                self.counters.decode_drops.fetch_add(1, Ordering::Relaxed);
                return Ok(());
            };
            if peer == local_peer_id {
                should_deliver_local = true;
            } else {
                has_remaining = true;
            }
        }

        if should_deliver_local {
            let delivered = self.deliver_local_borrowed(
                decoded.topic_key,
                decoded.type_hash,
                decoded.payload,
                decoded.metadata,
            );
            self.counters
                .delivered_local
                .fetch_add(delivered as u64, Ordering::Relaxed);
        }

        if clamped_hops <= 1 || !has_remaining {
            return Ok(());
        }

        let origin_peer_id = match PeerId::from_bytes(&decoded.origin_peer_id) {
            Ok(peer_id) => peer_id,
            Err(err) => {
                self.counters.decode_drops.fetch_add(1, Ordering::Relaxed);
                return Err(err);
            }
        };
        let mut seen_dests = HashSet::new();
        let remaining: Vec<PeerId> = decoded
            .destination_peer_iter()
            .filter(|peer| peer.as_bytes() != local_peer_id && seen_dests.insert(peer.clone()))
            .collect();
        if remaining.is_empty() {
            return Ok(());
        }

        // Inbound `FastFrameView::parse` already caps `destination_count <=
        // MAX_FAST_FRAME_DESTINATIONS`, and `remaining` is deduplicated. Never
        // rewrite `decoded.msg_id` on relays (a rewritten ID could collide with
        // a future message from `origin_peer_id`).
        let forwarded_hops = clamped_hops.saturating_sub(1);
        let forward_to_conn = |conn: &crate::RemoteConnection, peers: &[PeerId]| {
            let Some((encoded, prefix, payload_len)) = encode_fast_frame_pooled(
                decoded.topic_key,
                decoded.type_hash,
                decoded.msg_id,
                &origin_peer_id,
                &self.local_peer_id,
                forwarded_hops,
                decoded.mode,
                decoded.metadata,
                peers,
                decoded.payload,
            ) else {
                self.counters
                    .queue_full_drops
                    .fetch_add(1, Ordering::Relaxed);
                return;
            };
            match conn.try_pubsub_frame_pooled(encoded, prefix, payload_len) {
                Ok(()) => {
                    self.counters
                        .forwarded_frames
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(GossipError::WriteQueueFull) => {
                    self.counters
                        .queue_full_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
                Err(err) => {
                    warn!(error = %err, "failed to forward fast routed pubsub frame");
                }
            }
        };

        if let Some(provider) = self.route_provider.load().as_ref() {
            let grouped = provider.group_destinations(decoded.topic_key, &remaining);
            for (next_hop, peers) in grouped {
                let mut group_seen = HashSet::with_capacity(peers.len());
                let deduped: Vec<PeerId> = peers
                    .iter()
                    .filter(|peer| group_seen.insert((*peer).clone()))
                    .cloned()
                    .collect();
                if deduped.is_empty() {
                    continue;
                }
                if deduped.len() > MAX_FAST_FRAME_DESTINATIONS {
                    warn!(
                        next_hop = %next_hop,
                        destinations = deduped.len(),
                        max = MAX_FAST_FRAME_DESTINATIONS,
                        "route provider expanded relay destinations beyond MAX_FAST_FRAME_DESTINATIONS; dropping group"
                    );
                    self.counters
                        .route_miss_drops
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let Ok(conn) = self.lookup_next_hop_conn(&next_hop) else {
                    continue;
                };
                forward_to_conn(&conn, &deduped);
            }
        } else {
            // REM-REG-P1-06: When no explicit `PubSubRouteProvider` is installed,
            // never act as a blind 1-to-1024 open relay — only forward to peers
            // with known interest in `decoded.topic_key`.
            let known_routes = self.route_groups.load();
            let Some(topic_routes) = known_routes.get(&decoded.topic_key) else {
                self.counters
                    .route_miss_drops
                    .fetch_add(remaining.len() as u64, Ordering::Relaxed);
                return Ok(());
            };
            for peer in remaining {
                if !topic_routes.contains_key(&peer) {
                    self.counters
                        .route_miss_drops
                        .fetch_add(1, Ordering::Relaxed);
                    continue;
                }
                let Ok(conn) = self.lookup_next_hop_conn(&peer) else {
                    continue;
                };
                forward_to_conn(&conn, std::slice::from_ref(&peer));
            }
        }
        Ok(())
    }
}

struct FastFrameView<'a> {
    topic_key: u64,
    type_hash: u64,
    msg_id: u128,
    origin_peer_id: [u8; 32],
    source_peer_id: [u8; 32],
    hops_remaining: u8,
    mode: PubSubDeliveryMode,
    metadata: PubSubFrameMetadata,
    destination_peers: &'a [u8],
    destination_count: usize,
    payload: &'a [u8],
}

impl<'a> FastFrameView<'a> {
    fn parse(frame: &'a [u8]) -> Option<Self> {
        if frame.len() < FAST_FRAME_HEADER_LEN || &frame[..4] != FAST_FRAME_MAGIC {
            return None;
        }
        if frame[4] != 1 {
            return None;
        }
        let mode = decode_delivery_mode(frame[5])?;
        let hops_remaining = frame[6];
        let topic_key = u64::from_be_bytes(frame[8..16].try_into().ok()?);
        let type_hash = u64::from_be_bytes(frame[16..24].try_into().ok()?);
        let msg_id = u128::from_be_bytes(frame[24..40].try_into().ok()?);
        let origin_peer_id = frame[40..72].try_into().ok()?;
        let source_peer_id = frame[72..104].try_into().ok()?;
        let destination_count = u16::from_be_bytes(frame[104..106].try_into().ok()?) as usize;
        if destination_count > MAX_FAST_FRAME_DESTINATIONS {
            return None;
        }
        let metadata = PubSubFrameMetadata {
            publisher_enqueued_ns: u64::from_be_bytes(frame[112..120].try_into().ok()?),
        };
        let destinations_len = destination_count.checked_mul(FAST_FRAME_DEST_PEER_LEN)?;
        let payload_offset = FAST_FRAME_HEADER_LEN.checked_add(destinations_len)?;
        if payload_offset > frame.len() {
            return None;
        }
        let destination_peers = &frame[FAST_FRAME_HEADER_LEN..payload_offset];
        Some(Self {
            topic_key,
            type_hash,
            msg_id,
            origin_peer_id,
            source_peer_id,
            hops_remaining,
            mode,
            metadata,
            destination_peers,
            destination_count,
            payload: &frame[payload_offset..],
        })
    }

    fn destination_peer_bytes_at(&self, index: usize) -> Option<&'a [u8; 32]> {
        if index >= self.destination_count {
            return None;
        }
        let start = index.checked_mul(FAST_FRAME_DEST_PEER_LEN)?;
        let end = start.checked_add(FAST_FRAME_DEST_PEER_LEN)?;
        self.destination_peers[start..end].try_into().ok()
    }

    fn destination_peer_at(&self, index: usize) -> Option<PeerId> {
        PeerId::from_bytes(self.destination_peer_bytes_at(index)?).ok()
    }

    fn destination_peer_iter(&self) -> impl Iterator<Item = PeerId> + '_ {
        (0..self.destination_count).filter_map(|index| self.destination_peer_at(index))
    }
}

fn encode_delivery_mode(mode: PubSubDeliveryMode) -> u8 {
    match mode {
        PubSubDeliveryMode::AtMostOnce => 0,
        PubSubDeliveryMode::AtLeastOnceHopAck => 1,
    }
}

fn decode_delivery_mode(mode: u8) -> Option<PubSubDeliveryMode> {
    match mode {
        0 => Some(PubSubDeliveryMode::AtMostOnce),
        1 => Some(PubSubDeliveryMode::AtLeastOnceHopAck),
        _ => None,
    }
}

fn new_seen_messages() -> ShardedSeenMessages {
    ShardedSeenMessages::new()
}

fn new_msg_id_epoch() -> u64 {
    new_msg_id_epoch_with(rand::random::<u64>)
}

fn new_msg_id_epoch_with(entropy: impl FnOnce() -> u64) -> u64 {
    entropy().max(1)
}

#[cfg(test)]
fn legacy_seen_fingerprint_bytes(origin: &[u8; 32], msg_id: u128) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;

    #[inline]
    fn mix(mut hash: u64, bytes: &[u8]) -> u64 {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        hash
    }

    let hash = mix(mix(FNV_OFFSET, origin), &msg_id.to_be_bytes());
    if hash == 0 { 1 } else { hash }
}

fn encode_fast_frame_pooled(
    topic_key: u64,
    type_hash: u64,
    msg_id: u128,
    origin_peer_id: &PeerId,
    source_peer_id: &PeerId,
    hops_remaining: u8,
    mode: PubSubDeliveryMode,
    metadata: PubSubFrameMetadata,
    destination_peers: &[PeerId],
    payload: &[u8],
) -> Option<(crate::typed::PooledPayload, Option<[u8; 16]>, usize)> {
    if destination_peers.len() > MAX_FAST_FRAME_DESTINATIONS {
        return None;
    }
    let payload_len = fast_frame_len(destination_peers, payload);
    let pooled = crate::typed::PooledPayload::try_from_pooled_bytes(payload_len, |out| {
        write_fast_frame(
            out,
            topic_key,
            type_hash,
            msg_id,
            origin_peer_id,
            source_peer_id,
            hops_remaining,
            mode,
            metadata,
            destination_peers,
            payload,
        );
    })?;
    Some((pooled, None, payload_len))
}

#[cfg(test)]
fn encode_fast_pubsub_datagram_pooled(
    topic_key: u64,
    type_hash: u64,
    msg_id: u128,
    origin_peer_id: &PeerId,
    source_peer_id: &PeerId,
    hops_remaining: u8,
    mode: PubSubDeliveryMode,
    metadata: PubSubFrameMetadata,
    destination_peers: &[PeerId],
    payload: &[u8],
) -> Option<crate::typed::PooledPayload> {
    if destination_peers.len() > MAX_FAST_FRAME_DESTINATIONS {
        return None;
    }
    let payload_len = fast_frame_len(destination_peers, payload);
    let header = crate::framing::try_write_pubsub_frame_prefix(payload_len).ok()?;
    let datagram_len = header.len().saturating_add(payload_len);
    if datagram_len > UDP_MAX_DATAGRAM_SIZE {
        return None;
    }
    crate::typed::PooledPayload::try_from_pooled_bytes(datagram_len, |out| {
        out.extend_from_slice(&header);
        write_fast_frame(
            out,
            topic_key,
            type_hash,
            msg_id,
            origin_peer_id,
            source_peer_id,
            hops_remaining,
            mode,
            metadata,
            destination_peers,
            payload,
        );
    })
}

fn fast_frame_len(destination_peers: &[PeerId], payload: &[u8]) -> usize {
    debug_assert!(destination_peers.len() <= MAX_FAST_FRAME_DESTINATIONS);
    FAST_FRAME_HEADER_LEN
        .saturating_add(
            destination_peers
                .len()
                .saturating_mul(FAST_FRAME_DEST_PEER_LEN),
        )
        .saturating_add(payload.len())
}

#[allow(clippy::too_many_arguments)]
fn write_fast_frame(
    out: &mut Vec<u8>,
    topic_key: u64,
    type_hash: u64,
    msg_id: u128,
    origin_peer_id: &PeerId,
    source_peer_id: &PeerId,
    hops_remaining: u8,
    mode: PubSubDeliveryMode,
    metadata: PubSubFrameMetadata,
    destination_peers: &[PeerId],
    payload: &[u8],
) {
    debug_assert!(destination_peers.len() <= MAX_FAST_FRAME_DESTINATIONS);
    out.extend_from_slice(FAST_FRAME_MAGIC);
    out.push(1);
    out.push(encode_delivery_mode(mode));
    out.push(hops_remaining);
    out.push(0);
    out.extend_from_slice(&topic_key.to_be_bytes());
    out.extend_from_slice(&type_hash.to_be_bytes());
    out.extend_from_slice(&msg_id.to_be_bytes());
    out.extend_from_slice(origin_peer_id.as_bytes());
    out.extend_from_slice(source_peer_id.as_bytes());
    let dest_count = destination_peers.len().min(u16::MAX as usize);
    out.extend_from_slice(&(dest_count as u16).to_be_bytes());
    out.extend_from_slice(&[0u8; 6]);
    out.extend_from_slice(&metadata.publisher_enqueued_ns.to_be_bytes());
    for peer in &destination_peers[..dest_count] {
        out.extend_from_slice(peer.as_bytes());
    }
    out.extend_from_slice(payload);
}

pub fn topic_key(topic: &str) -> u64 {
    crate::typed::fnv1a_hash(topic)
}

pub(crate) fn interest_name(topic_key: u64, peer: &PeerId) -> String {
    format!("{INTEREST_PREFIX}/{topic_key:016x}/{}", peer.to_hex())
}

pub(crate) fn is_interest_actor_name(name: &str) -> bool {
    name.strip_prefix(INTEREST_PREFIX)
        .is_some_and(|suffix| suffix.starts_with('/'))
}

fn parse_interest_name(name: &str) -> Option<(u64, PeerId)> {
    let rest = name.strip_prefix(INTEREST_PREFIX)?.strip_prefix('/')?;
    let (topic, peer) = rest.split_once('/')?;
    let topic = u64::from_str_radix(topic, 16).ok()?;
    let peer = PeerId::from_hex(peer).ok()?;
    Some((topic, peer))
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Buf;
    use std::future::Future;

    /// Runtime standing in for the install runtime when a synchronous test
    /// builds a `RoutedPubSub` without a tokio context.
    fn shared_test_runtime() -> &'static tokio::runtime::Runtime {
        static RT: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();
        RT.get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap()
        })
    }

    fn test_pubsub(registry_peer_seed: &str) -> Arc<RoutedPubSub> {
        crate::typed::prewarm_pooled_byte_buffers(
            FAST_FRAME_POOL_BUFFERS,
            FAST_FRAME_POOL_BUFFER_CAPACITY,
        );
        let mut config = crate::GossipConfig::default();
        config.key_pair = Some(crate::KeyPair::new_for_testing(registry_peer_seed));
        let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
            "127.0.0.1:0".parse().unwrap(),
            config,
        ));
        let msg_id_epoch = new_msg_id_epoch();
        let runtime = tokio::runtime::Handle::try_current()
            .unwrap_or_else(|_| shared_test_runtime().handle().clone());
        Arc::new_cyclic(|weak_self| RoutedPubSub {
            weak_self: Weak::clone(weak_self),
            runtime,
            local_peer_id: registry.peer_id.clone(),
            registry,
            subscribers: ArcSwap::from_pointee(HashMap::new()),
            borrowed_subscribers: ArcSwap::from_pointee(HashMap::new()),
            hot_borrowed_subscriber: ArcSwapOption::empty(),
            type_subscribers: ArcSwap::from_pointee(HashMap::new()),
            subscriber_write_lock: Mutex::new(()),
            interest_state: Arc::new(Mutex::new(InterestState::default())),
            route_groups: ArcSwap::from_pointee(HashMap::new()),
            hot_route_groups: ArcSwapOption::empty(),
            conns: ArcSwap::from_pointee(HashMap::new()),
            seen_messages: new_seen_messages(),
            counters: PubSubIngressCounters::default(),
            next_sub_id: AtomicU64::new(1),
            msg_id_epoch,
            next_msg_id: AtomicU64::new(1),
            route_provider: ArcSwap::from_pointee(None),
            route_provider_revision: Arc::new(AtomicU64::new(0)),
            route_provider_change_notify: Arc::new(tokio::sync::Notify::new()),
            control_plane_refresh_lock: AsyncMutex::new(()),
            last_actor_routing_revision: AtomicU64::new(u64::MAX),
            last_connection_routing_revision: AtomicU64::new(u64::MAX),
            last_route_provider_revision: AtomicU64::new(u64::MAX),
            control_plane_refreshes: AtomicU64::new(0),
            control_plane_wait_hook_enabled: AtomicBool::new(false),
            control_plane_wait_hook_entered: Arc::new(tokio::sync::Notify::new()),
            control_plane_wait_hook_release: Arc::new(tokio::sync::Notify::new()),
        })
    }

    fn add_test_subscriber<F>(pubsub: &RoutedPubSub, topic: u64, type_hash: u64, deliver: F)
    where
        F: Fn(Bytes) + Send + Sync + 'static,
    {
        let mut next = (*pubsub.subscribers.load_full()).clone();
        next.insert(
            (topic, type_hash),
            Arc::from(vec![SubscriberEntry::new(1, &pubsub.runtime, deliver)].into_boxed_slice()),
        );
        pubsub.subscribers.store(Arc::new(next));
    }

    fn test_pool_connection(
        addr: std::net::SocketAddr,
        schema_hash: Option<u64>,
    ) -> (
        Arc<crate::connection_pool::LockFreeConnection>,
        Arc<crate::connection_pool::LockFreeStreamHandle>,
    ) {
        let (io, _peer_io) = tokio::io::duplex(1024);
        let (stream_handle, _writer_task, _reader_task) =
            crate::connection_pool::LockFreeStreamHandle::new(
                io,
                addr,
                crate::connection_pool::ChannelId::Global,
                crate::connection_pool::BufferConfig::default(),
                schema_hash,
                None,
            );
        let stream_handle = Arc::new(stream_handle);
        let mut conn = crate::connection_pool::LockFreeConnection::new(
            addr,
            crate::connection_pool::ConnectionDirection::Outbound,
        );
        conn.stream_handle = Some(Arc::clone(&stream_handle));
        conn.set_state(crate::connection_pool::ConnectionState::Connected);
        (Arc::new(conn), stream_handle)
    }

    #[tokio::test]
    async fn lookup_next_hop_conn_replaces_closed_cached_connection() {
        let pubsub = test_pubsub("pubsub-next-hop-closed-cache");
        let next_hop = crate::KeyPair::new_for_testing("pubsub-next-hop-closed-peer").peer_id();
        let schema_hash = pubsub.registry.config.schema_hash;

        let stale_addr: std::net::SocketAddr = "127.0.0.1:42001".parse().unwrap();
        let (stale_conn, stale_stream) = test_pool_connection(stale_addr, schema_hash);
        assert!(pubsub.registry.connection_pool.add_connection_by_peer_id(
            next_hop.clone(),
            stale_addr,
            stale_conn,
        ));
        let stale_slot = pubsub
            .registry
            .connection_pool
            .peer_live_connection_slot(&next_hop);
        assert!(
            stale_slot
                .load()
                .as_ref()
                .is_some_and(|conn| !conn.is_closed()),
            "stale connection is published in the peer live slot"
        );
        let mut cached = HashMap::new();
        cached.insert(next_hop.clone(), Arc::clone(&stale_slot));
        pubsub.conns.store(Arc::new(cached));

        // Simulate a closed cached slot replaced by a fresh live pool connection.
        let closed_slot = Arc::new(ArcSwapOption::from(stale_slot.load_full()));
        let mut stale_cached = HashMap::new();
        stale_cached.insert(next_hop.clone(), Arc::clone(&closed_slot));
        pubsub.conns.store(Arc::new(stale_cached));

        let live_addr: std::net::SocketAddr = "127.0.0.1:42002".parse().unwrap();
        let (live_conn, _live_stream) = test_pool_connection(live_addr, schema_hash);
        assert!(pubsub.registry.connection_pool.add_connection_by_peer_id(
            next_hop.clone(),
            live_addr,
            live_conn,
        ));
        stale_stream.force_exit_signal_for_test();
        assert!(
            pubsub
                .conns
                .load()
                .get(&next_hop)
                .unwrap()
                .load()
                .as_ref()
                .unwrap()
                .is_closed()
        );
        // Shared PeerSession slot already points to the live replacement.
        assert!(
            stale_slot
                .load()
                .as_ref()
                .is_some_and(|conn| !conn.is_closed() && conn.addr == live_addr)
        );

        let resolved = pubsub
            .lookup_next_hop_conn(&next_hop)
            .expect("a live pool connection exists for the next hop");
        assert!(
            !resolved.is_closed(),
            "a closed cached connection must be bypassed"
        );
        assert!(
            pubsub
                .conns
                .load()
                .get(&next_hop)
                .unwrap()
                .load()
                .as_ref()
                .is_some_and(|conn| !conn.is_closed()),
            "the closed cache entry must be replaced by the live slot"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deliver_local_borrowed_copies_payload_once_across_subscriber_kinds() {
        let pubsub = test_pubsub("pubsub-deliver-local-shared-payload");
        let (owned_tx, owned_rx) = std::sync::mpsc::channel::<Bytes>();
        let (type_tx, type_rx) = std::sync::mpsc::channel::<Bytes>();
        let owned_tx = Mutex::new(owned_tx);
        add_test_subscriber(&pubsub, 7, 9, move |bytes| {
            owned_tx.lock().unwrap().send(bytes).unwrap();
        });
        let type_tx = Mutex::new(type_tx);
        let mut type_map = (*pubsub.type_subscribers.load_full()).clone();
        type_map.insert(
            9,
            Arc::from(
                vec![TypeSubscriberEntry::new(
                    2,
                    &pubsub.runtime,
                    move |_topic, bytes| {
                        type_tx.lock().unwrap().send(bytes).unwrap();
                    },
                )]
                .into_boxed_slice(),
            ),
        );
        pubsub.type_subscribers.store(Arc::new(type_map));

        let payload = b"shared-payload".to_vec();
        let delivered =
            pubsub.deliver_local_borrowed(7, 9, &payload, PubSubFrameMetadata::default());
        assert_eq!(delivered, 2);
        let timeout = Duration::from_secs(2);
        let owned = owned_rx.recv_timeout(timeout).unwrap();
        let typed = type_rx.recv_timeout(timeout).unwrap();
        assert_eq!(owned.as_ref(), payload.as_slice());
        assert_eq!(typed.as_ref(), payload.as_slice());
        assert_eq!(
            owned.as_ptr(),
            typed.as_ptr(),
            "payload must be copied at most once per local publish"
        );
    }

    #[tokio::test]
    async fn unchanged_control_plane_tick_reuses_published_routes() {
        let pubsub = test_pubsub("pubsub-idle-control-plane");

        pubsub.refresh_control_plane().await;
        let first = pubsub.route_groups.load_full();
        pubsub.refresh_control_plane().await;
        let second = pubsub.route_groups.load_full();

        assert!(
            Arc::ptr_eq(&first, &second),
            "an unchanged 25 ms control-plane tick must not rebuild and republish route state"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn idle_control_plane_parks_instead_of_ticking_every_25_ms() {
        let pubsub = test_pubsub("pubsub-idle-control-plane-parks");
        RoutedPubSub::spawn_control_plane(&pubsub);

        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(150)).await;
        tokio::task::yield_now().await;

        let refreshes = pubsub.control_plane_refreshes.load(Ordering::Relaxed);
        assert!(
            refreshes <= 1,
            "idle control plane refreshed {refreshes} times in 150 ms"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn interest_actor_change_wakes_parked_control_plane_without_waiting_for_fallback() {
        let pubsub = test_pubsub("pubsub-control-plane-notify");
        RoutedPubSub::spawn_control_plane(&pubsub);
        tokio::task::yield_now().await;
        let before = pubsub.control_plane_refreshes.load(Ordering::Relaxed);

        let interested_peer =
            crate::KeyPair::new_for_testing("pubsub-control-plane-notify-peer").peer_id();
        pubsub
            .registry
            .register_actor(
                interest_name(topic_key("control-plane-notify-probe"), &interested_peer),
                RemoteActorLocation::new_with_peer(
                    "127.0.0.1:19002".parse().unwrap(),
                    pubsub.local_peer_id.clone(),
                ),
            )
            .await
            .unwrap();
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        assert_eq!(
            pubsub.control_plane_refreshes.load(Ordering::Relaxed),
            before + 1,
            "actor mutation must wake route refresh immediately without advancing time"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn unrelated_actor_change_does_not_wake_pubsub_control_plane() {
        let pubsub = test_pubsub("pubsub-control-plane-unrelated-actor");
        RoutedPubSub::spawn_control_plane(&pubsub);
        tokio::task::yield_now().await;
        let before = pubsub.control_plane_refreshes.load(Ordering::Relaxed);

        pubsub
            .registry
            .register_actor(
                "unrelated-service".to_owned(),
                RemoteActorLocation::new_with_peer(
                    "127.0.0.1:19003".parse().unwrap(),
                    pubsub.local_peer_id.clone(),
                ),
            )
            .await
            .unwrap();
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        assert_eq!(
            pubsub.control_plane_refreshes.load(Ordering::Relaxed),
            before,
            "unrelated actor churn must not rebuild pubsub routes"
        );
    }

    struct CountingRouteProvider {
        calls: AtomicU64,
    }

    impl PubSubRouteProvider for CountingRouteProvider {
        fn group_destinations(
            &self,
            _topic_key: u64,
            destinations: &[PeerId],
        ) -> HashMap<PeerId, Arc<[PeerId]>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            destinations
                .iter()
                .cloned()
                .map(|peer| (peer.clone(), Arc::from(vec![peer].into_boxed_slice())))
                .collect()
        }
    }

    struct NotifyingRouteProvider {
        calls: AtomicU64,
        called: Arc<tokio::sync::Notify>,
    }

    impl PubSubRouteProvider for NotifyingRouteProvider {
        fn group_destinations(
            &self,
            _topic_key: u64,
            destinations: &[PeerId],
        ) -> HashMap<PeerId, Arc<[PeerId]>> {
            self.calls.fetch_add(1, Ordering::AcqRel);
            self.called.notify_one();
            destinations
                .iter()
                .cloned()
                .map(|peer| (peer.clone(), Arc::from(vec![peer].into_boxed_slice())))
                .collect()
        }
    }

    struct BlockingRouteProvider {
        calls: AtomicU64,
        first_call_started: Arc<std::sync::Barrier>,
        first_call_release: Arc<(Mutex<bool>, std::sync::Condvar)>,
    }

    impl PubSubRouteProvider for BlockingRouteProvider {
        fn group_destinations(
            &self,
            _topic_key: u64,
            destinations: &[PeerId],
        ) -> HashMap<PeerId, Arc<[PeerId]>> {
            let call = self.calls.fetch_add(1, Ordering::AcqRel);
            if call == 0 {
                self.first_call_started.wait();
                let (release_lock, release_notify) = &*self.first_call_release;
                let mut released = release_lock.lock().unwrap();
                while !*released {
                    released = release_notify.wait(released).unwrap();
                }
            }
            destinations
                .iter()
                .cloned()
                .map(|peer| (peer.clone(), Arc::from(vec![peer].into_boxed_slice())))
                .collect()
        }
    }

    #[tokio::test]
    async fn explicit_refresh_rechecks_stateful_route_provider() {
        let pubsub = test_pubsub("pubsub-stateful-route-provider");
        let provider = Arc::new(CountingRouteProvider {
            calls: AtomicU64::new(0),
        });
        pubsub.set_route_provider(provider.clone());
        let interested_peer =
            crate::KeyPair::new_for_testing("pubsub-stateful-route-peer").peer_id();
        pubsub
            .registry
            .register_actor(
                interest_name(topic_key("stateful-provider"), &interested_peer),
                RemoteActorLocation::new_with_peer(
                    "127.0.0.1:19004".parse().unwrap(),
                    interested_peer,
                ),
            )
            .await
            .unwrap();

        pubsub.refresh_control_plane().await;
        pubsub.refresh_control_plane().await;

        assert_eq!(
            provider.calls.load(Ordering::Relaxed),
            2,
            "explicit/fallback refresh must re-evaluate provider interior state"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn fallback_refresh_rechecks_stateful_route_provider() {
        let pubsub = test_pubsub("pubsub-stateful-route-provider-fallback");
        let provider = Arc::new(CountingRouteProvider {
            calls: AtomicU64::new(0),
        });
        pubsub.set_route_provider(provider.clone());
        let interested_peer =
            crate::KeyPair::new_for_testing("pubsub-stateful-fallback-peer").peer_id();
        pubsub
            .registry
            .register_actor(
                interest_name(topic_key("stateful-fallback"), &interested_peer),
                RemoteActorLocation::new_with_peer(
                    "127.0.0.1:19008".parse().unwrap(),
                    interested_peer,
                ),
            )
            .await
            .unwrap();

        RoutedPubSub::spawn_control_plane(&pubsub);
        tokio::task::yield_now().await;
        let before_fallback = provider.calls.load(Ordering::Acquire);
        tokio::time::advance(CONTROL_PLANE_FALLBACK_INTERVAL).await;
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;

        assert!(
            provider.calls.load(Ordering::Acquire) > before_fallback,
            "the fallback tick must re-evaluate an installed provider whose interior state has no revision"
        );
    }

    #[tokio::test]
    async fn control_plane_provider_revision_recheck_survives_consumed_notification() {
        let pubsub = test_pubsub("pubsub-provider-revision-wait");
        let initial_provider = Arc::new(CountingRouteProvider {
            calls: AtomicU64::new(0),
        });
        pubsub.set_route_provider(initial_provider.clone());
        let interested_peer =
            crate::KeyPair::new_for_testing("pubsub-provider-revision-peer").peer_id();
        pubsub
            .registry
            .register_actor(
                interest_name(topic_key("provider-revision"), &interested_peer),
                RemoteActorLocation::new_with_peer(
                    "127.0.0.1:19009".parse().unwrap(),
                    interested_peer,
                ),
            )
            .await
            .unwrap();

        // Pause the real control-plane task after its revision pre-check and
        // before it constructs the select. This is the race in which another
        // branch can consume the provider Notify permit.
        pubsub
            .control_plane_wait_hook_enabled
            .store(true, Ordering::Release);
        RoutedPubSub::spawn_control_plane(&pubsub);
        pubsub.control_plane_wait_hook_entered.notified().await;
        assert_eq!(initial_provider.calls.load(Ordering::Acquire), 1);
        let refreshes_before_change = pubsub.control_plane_refreshes.load(Ordering::Acquire);

        let replacement_called = Arc::new(tokio::sync::Notify::new());
        let replacement_provider = Arc::new(NotifyingRouteProvider {
            calls: AtomicU64::new(0),
            called: Arc::clone(&replacement_called),
        });
        pubsub.set_route_provider(replacement_provider.clone());

        // Consume the only notification while the control-plane task is held
        // before select construction. A revision-only implementation would
        // now park until the one-second fallback; the wait future's revision
        // check must still wake this actual control-plane turn.
        pubsub.route_provider_change_notify.notified().await;
        pubsub.control_plane_wait_hook_release.notify_one();

        tokio::time::timeout(Duration::from_millis(100), replacement_called.notified())
            .await
            .expect("provider revision change must rebuild without the fallback timer");
        assert!(replacement_provider.calls.load(Ordering::Acquire) > 0);
        assert!(
            pubsub.control_plane_refreshes.load(Ordering::Acquire) > refreshes_before_change,
            "the provider revision change must drive an actual control-plane refresh"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_control_plane_refreshes_are_serialized() {
        let pubsub = test_pubsub("pubsub-serialized-control-plane-refresh");
        let first_call_started = Arc::new(std::sync::Barrier::new(2));
        let first_call_release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let provider = Arc::new(BlockingRouteProvider {
            calls: AtomicU64::new(0),
            first_call_started: Arc::clone(&first_call_started),
            first_call_release: Arc::clone(&first_call_release),
        });
        pubsub.set_route_provider(provider.clone());
        let interested_peer =
            crate::KeyPair::new_for_testing("pubsub-serialized-refresh-peer").peer_id();
        pubsub
            .registry
            .register_actor(
                interest_name(topic_key("serialized-refresh"), &interested_peer),
                RemoteActorLocation::new_with_peer(
                    "127.0.0.1:19005".parse().unwrap(),
                    interested_peer,
                ),
            )
            .await
            .unwrap();

        let first_pubsub = Arc::clone(&pubsub);
        let first = tokio::spawn(async move { first_pubsub.refresh_control_plane().await });
        first_call_started.wait();

        let second_pubsub = Arc::clone(&pubsub);
        let second = tokio::spawn(async move { second_pubsub.refresh_control_plane().await });
        tokio::time::sleep(Duration::from_millis(10)).await;
        assert_eq!(
            provider.calls.load(Ordering::Acquire),
            1,
            "a second refresh must not evaluate or publish ahead of an in-flight snapshot"
        );

        let (release_lock, release_notify) = &*first_call_release;
        *release_lock.lock().unwrap() = true;
        release_notify.notify_all();
        first.await.unwrap();
        second.await.unwrap();
        assert_eq!(provider.calls.load(Ordering::Acquire), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn refresh_retries_when_actor_revision_changes_during_snapshot() {
        let pubsub = test_pubsub("pubsub-refresh-retries-on-actor-change");
        let first_call_started = Arc::new(std::sync::Barrier::new(2));
        let first_call_release = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let provider = Arc::new(BlockingRouteProvider {
            calls: AtomicU64::new(0),
            first_call_started: Arc::clone(&first_call_started),
            first_call_release: Arc::clone(&first_call_release),
        });
        pubsub.set_route_provider(provider.clone());
        let first_peer = crate::KeyPair::new_for_testing("pubsub-refresh-first-peer").peer_id();
        pubsub
            .registry
            .register_actor(
                interest_name(topic_key("refresh-first"), &first_peer),
                RemoteActorLocation::new_with_peer("127.0.0.1:19006".parse().unwrap(), first_peer),
            )
            .await
            .unwrap();

        let refresh_pubsub = Arc::clone(&pubsub);
        let refresh = tokio::spawn(async move {
            refresh_pubsub.refresh_control_plane().await;
        });
        first_call_started.wait();

        let second_peer = crate::KeyPair::new_for_testing("pubsub-refresh-second-peer").peer_id();
        pubsub
            .registry
            .register_actor(
                // Keep both interests on one topic so the provider is called
                // once per snapshot; the count below then measures the
                // initial build plus exactly one retry.
                interest_name(topic_key("refresh-first"), &second_peer),
                RemoteActorLocation::new_with_peer("127.0.0.1:19007".parse().unwrap(), second_peer),
            )
            .await
            .unwrap();

        let (release_lock, release_notify) = &*first_call_release;
        *release_lock.lock().unwrap() = true;
        release_notify.notify_all();
        refresh.await.unwrap();

        assert_eq!(
            provider.calls.load(Ordering::Acquire),
            2,
            "a routing mutation during snapshot assembly must force a retry"
        );
        assert_eq!(
            pubsub.last_actor_routing_revision.load(Ordering::Acquire),
            pubsub.registry.actor_state.pubsub_routing_revision(),
            "the published route baseline must be the revision actually incorporated"
        );
    }

    #[tokio::test]
    async fn actor_directory_change_invalidates_idle_control_plane_snapshot() {
        let pubsub = test_pubsub("pubsub-control-plane-actor-change");
        pubsub.refresh_control_plane().await;
        let before = pubsub.route_groups.load_full();

        let interested_peer =
            crate::KeyPair::new_for_testing("pubsub-control-plane-interested-peer").peer_id();
        pubsub
            .registry
            .register_actor(
                interest_name(topic_key("control-plane-change"), &interested_peer),
                RemoteActorLocation::new_with_peer(
                    "127.0.0.1:19001".parse().unwrap(),
                    pubsub.local_peer_id.clone(),
                ),
            )
            .await
            .unwrap();

        pubsub.refresh_control_plane().await;
        let after_change = pubsub.route_groups.load_full();
        assert!(!Arc::ptr_eq(&before, &after_change));

        pubsub.refresh_control_plane().await;
        let after_idle_tick = pubsub.route_groups.load_full();
        assert!(Arc::ptr_eq(&after_change, &after_idle_tick));
    }

    #[tokio::test]
    async fn pubsub_msg_ids_do_not_reuse_after_same_peer_restarts() {
        let first = test_pubsub("pubsub-restart-msg-id");
        let second = test_pubsub("pubsub-restart-msg-id");

        assert_eq!(first.local_peer_id, second.local_peer_id);

        let first_msg_id = first.next_msg_id();
        let second_msg_id = second.next_msg_id();

        assert_ne!(
            first_msg_id, second_msg_id,
            "same peer restart must not reuse pubsub message ids while receivers still retain duplicate fingerprints"
        );
        assert_ne!(first_msg_id >> 64, 0);
        assert_ne!(second_msg_id >> 64, 0);
    }

    #[test]
    fn msg_id_epoch_uses_injected_random_entropy() {
        let entropy = 0x9e37_79b9_7f4a_7c15;
        assert_eq!(new_msg_id_epoch_with(|| entropy), entropy);
    }

    #[test]
    fn msg_id_epoch_reserves_zero() {
        assert_eq!(new_msg_id_epoch_with(|| 0), 1);
    }

    #[test]
    fn slot_collision_does_not_make_an_earlier_message_replay_acceptable() {
        let pubsub = test_pubsub("pubsub-exact-dedup");
        let origin = *crate::KeyPair::new_for_testing("pubsub-dedup-origin")
            .peer_id()
            .as_bytes();
        let mut by_slot = HashMap::new();
        let (first, second) = (1_u128..=u128::from(SEEN_MESSAGE_CAPACITY as u64 + 1))
            .find_map(|msg_id| {
                let fingerprint = legacy_seen_fingerprint_bytes(&origin, msg_id);
                let slot = (fingerprint as usize) & (SEEN_MESSAGE_CAPACITY - 1);
                match by_slot.insert(slot, (msg_id, fingerprint)) {
                    Some((previous_id, previous_fingerprint))
                        if previous_fingerprint != fingerprint =>
                    {
                        Some((previous_id, msg_id))
                    }
                    _ => None,
                }
            })
            .expect("pigeonhole principle guarantees a slot collision");

        assert!(pubsub.accept_seen_bytes(&origin, first));
        assert!(pubsub.accept_seen_bytes(&origin, second));
        assert!(
            !pubsub.accept_seen_bytes(&origin, first),
            "a colliding message must not evict a recent exact identity"
        );
    }

    #[test]
    fn exact_dedup_cache_stays_bounded_and_evicts_least_recent_identity() {
        let pubsub = test_pubsub("pubsub-bounded-dedup");
        let origin = *crate::KeyPair::new_for_testing("pubsub-bounded-dedup-origin")
            .peer_id()
            .as_bytes();

        // Deterministically fill the exact shard containing `msg_id = 1` past
        // its LRU capacity (`SEEN_MESSAGE_SHARD_CAPACITY`) regardless of the
        // keyed `RandomState` seed, while verifying global capacity stays bounded.
        let target_shard = pubsub.seen_messages.shard_index(&origin, 1);
        assert!(pubsub.accept_seen_bytes(&origin, 1));
        let mut same_shard_count = 1usize;
        let mut last_same_shard_id = 1u128;
        let mut candidate = 2u128;
        while same_shard_count <= SEEN_MESSAGE_SHARD_CAPACITY {
            assert!(pubsub.accept_seen_bytes(&origin, candidate));
            if pubsub.seen_messages.shard_index(&origin, candidate) == target_shard {
                same_shard_count += 1;
                last_same_shard_id = candidate;
            }
            candidate += 1;
        }
        assert!(pubsub.seen_messages.len() <= SEEN_MESSAGE_CAPACITY);
        assert_eq!(
            pubsub.seen_messages.shards[target_shard]
                .lock()
                .unwrap()
                .len(),
            SEEN_MESSAGE_SHARD_CAPACITY
        );
        assert!(
            pubsub.accept_seen_bytes(&origin, 1),
            "the oldest identity should leave the finite dedup window"
        );
        assert!(
            !pubsub.accept_seen_bytes(&origin, last_same_shard_id),
            "a recent identity must remain deduplicated after LRU eviction"
        );
    }

    /// Payloads above the byte-pool retention bound (1 MiB) must still encode
    /// and send: the pool bound is a pooling decision, not a message bound.
    /// Returning `None` here is what dropped a multi-MiB dashboard keyframe
    /// between a healthy publisher and its subscriber with no error anywhere.
    #[tokio::test]
    async fn oversize_pubsub_payload_encodes_above_pool_retention_bound() {
        let pubsub = test_pubsub("pubsub-oversize-encode");
        let topic = topic_key("oversize-encode");
        let destination = crate::KeyPair::new_for_testing("pubsub-oversize-dest").peer_id();
        let payload = vec![0xABu8; 2 * 1024 * 1024];
        let (frame, _prefix, payload_len) = encode_fast_frame_pooled(
            topic,
            7,
            7,
            &pubsub.local_peer_id,
            &pubsub.local_peer_id,
            2,
            PubSubDeliveryMode::AtMostOnce,
            PubSubFrameMetadata::default(),
            std::slice::from_ref(&destination),
            &payload,
        )
        .expect("oversize pubsub frame must still encode on an unpooled buffer");
        assert_eq!(
            payload_len,
            fast_frame_len(std::slice::from_ref(&destination), &payload)
        );
        assert_eq!(frame.remaining(), payload_len);
    }

    #[tokio::test]
    async fn oversized_pubsub_payload_skips_datagram_but_encodes_stream_frame() {
        let pubsub = test_pubsub("pubsub-oversize-stream-fallback");
        let topic = topic_key("oversize-stream-fallback");
        let type_hash = 77;
        let payload = vec![0u8; UDP_MAX_DATAGRAM_SIZE];
        let destination = crate::KeyPair::new_for_testing("pubsub-oversize-destination").peer_id();

        assert!(
            encode_fast_pubsub_datagram_pooled(
                topic,
                type_hash,
                42,
                &pubsub.local_peer_id,
                &pubsub.local_peer_id,
                2,
                PubSubDeliveryMode::AtMostOnce,
                PubSubFrameMetadata::default(),
                std::slice::from_ref(&destination),
                &payload,
            )
            .is_none()
        );
        let (frame, _prefix, payload_len) = encode_fast_frame_pooled(
            topic,
            type_hash,
            42,
            &pubsub.local_peer_id,
            &pubsub.local_peer_id,
            2,
            PubSubDeliveryMode::AtMostOnce,
            PubSubFrameMetadata::default(),
            std::slice::from_ref(&destination),
            &payload,
        )
        .expect("streamable pubsub frame");
        assert_eq!(
            payload_len,
            fast_frame_len(std::slice::from_ref(&destination), &payload)
        );
        assert_eq!(frame.remaining(), payload_len);
    }

    #[tokio::test]
    async fn pubsub_rejects_source_peer_id_that_does_not_match_authenticated_peer() {
        let pubsub = test_pubsub("pubsub-local-auth-mismatch");
        let victim = crate::KeyPair::new_for_testing("pubsub-victim-auth-mismatch").peer_id();
        let attacker = crate::KeyPair::new_for_testing("pubsub-attacker-auth-mismatch").peer_id();
        let topic = topic_key("auth-mismatch");
        let type_hash = 99;
        let delivered = Arc::new(AtomicU64::new(0));
        let delivered_for_sub = Arc::clone(&delivered);
        add_test_subscriber(&pubsub, topic, type_hash, move |_| {
            delivered_for_sub.fetch_add(1, Ordering::Relaxed);
        });

        let (spoofed, _, _) = encode_fast_frame_pooled(
            topic,
            type_hash,
            42,
            &victim,
            &attacker,
            2,
            PubSubDeliveryMode::AtMostOnce,
            PubSubFrameMetadata::default(),
            std::slice::from_ref(&pubsub.local_peer_id),
            b"spoofed",
        )
        .unwrap();

        pubsub
            .handle_pubsub_frame_borrowed(&victim, spoofed.chunk())
            .unwrap();

        let stats = pubsub.stats();
        assert_eq!(stats.accepted, 0);
        assert_eq!(stats.delivered_local, 0);
        assert_eq!(stats.reflection_drops, 1);
        assert_eq!(delivered.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn rejected_spoofed_pubsub_frame_does_not_poison_seen_entries() {
        let pubsub = test_pubsub("pubsub-local-no-poison");
        let victim = crate::KeyPair::new_for_testing("pubsub-victim-no-poison").peer_id();
        let attacker = crate::KeyPair::new_for_testing("pubsub-attacker-no-poison").peer_id();
        let topic = topic_key("no-poison");
        let type_hash = 101;
        let delivered = Arc::new(Mutex::new(Vec::new()));
        let delivered_for_sub = Arc::clone(&delivered);
        add_test_subscriber(&pubsub, topic, type_hash, move |payload| {
            delivered_for_sub.lock().unwrap().push(payload);
        });

        let (spoofed, _, _) = encode_fast_frame_pooled(
            topic,
            type_hash,
            7,
            &victim,
            &attacker,
            2,
            PubSubDeliveryMode::AtMostOnce,
            PubSubFrameMetadata::default(),
            std::slice::from_ref(&pubsub.local_peer_id),
            b"spoofed",
        )
        .unwrap();
        pubsub
            .handle_pubsub_frame_borrowed(&victim, spoofed.chunk())
            .unwrap();

        let (legitimate, _, _) = encode_fast_frame_pooled(
            topic,
            type_hash,
            7,
            &victim,
            &victim,
            2,
            PubSubDeliveryMode::AtMostOnce,
            PubSubFrameMetadata::default(),
            std::slice::from_ref(&pubsub.local_peer_id),
            b"legitimate",
        )
        .unwrap();
        pubsub
            .handle_pubsub_frame_borrowed(&victim, legitimate.chunk())
            .unwrap();

        let stats = pubsub.stats();
        assert_eq!(stats.accepted, 1);
        assert_eq!(stats.delivered_local, 1);
        assert_eq!(stats.duplicate_drops, 0);
        assert_eq!(stats.reflection_drops, 1);
        tokio::time::timeout(Duration::from_secs(1), async {
            while delivered.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("queued subscriber should receive the legitimate frame");
        let deliveries = delivered.lock().unwrap();
        assert_eq!(deliveries.len(), 1);
        assert_eq!(deliveries[0].as_ref(), b"legitimate");
    }

    #[tokio::test]
    async fn unsubscribe_removes_the_requested_subscription_not_last_in_vector() {
        let pubsub = test_pubsub("pubsub-unsubscribe-by-id");
        let topic = topic_key("unsubscribe-by-id");
        let type_hash = 202;
        let delivered = Arc::new(Mutex::new(Vec::new()));

        let delivered_first = Arc::clone(&delivered);
        let first = pubsub.subscribe_bytes(topic, type_hash, move |_| {
            delivered_first.lock().unwrap().push("first");
        });
        let delivered_second = Arc::clone(&delivered);
        let second = pubsub.subscribe_bytes(topic, type_hash, move |_| {
            delivered_second.lock().unwrap().push("second");
        });

        assert!(pubsub.unsubscribe(first));
        pubsub
            .publish_bytes(
                topic,
                type_hash,
                Bytes::from_static(b"payload"),
                PubSubScope::LocalOnly,
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();

        tokio::time::timeout(Duration::from_secs(1), async {
            while delivered.lock().unwrap().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("queued subscriber should receive the local publication");
        assert_eq!(
            delivered.lock().unwrap().as_slice(),
            &["second"],
            "non-LIFO unsubscribe must remove the subscription identified by id"
        );
        assert!(pubsub.unsubscribe(second));
        assert!(
            !pubsub
                .interest_state
                .lock()
                .unwrap()
                .local_counts
                .contains_key(&topic),
            "interest count must be removed after the final unsubscribe"
        );
    }

    #[tokio::test]
    async fn unsupported_hop_ack_mode_is_rejected_before_local_delivery() {
        let pubsub = test_pubsub("pubsub-hop-ack-rejected");
        let topic = topic_key("hop-ack-rejected");
        let type_hash = 206;
        let delivered = Arc::new(AtomicU64::new(0));
        let delivered_for_subscriber = Arc::clone(&delivered);
        let _subscription = pubsub.subscribe_bytes(topic, type_hash, move |_| {
            delivered_for_subscriber.fetch_add(1, Ordering::Relaxed);
        });
        let policy = PubSubDeliveryPolicy {
            mode: PubSubDeliveryMode::AtLeastOnceHopAck,
            ..PubSubDeliveryPolicy::default()
        };

        let error = pubsub
            .publish_bytes(
                topic,
                type_hash,
                Bytes::from_static(b"must-not-deliver"),
                PubSubScope::LocalOnly,
                policy,
            )
            .expect_err("an unimplemented reliability mode must fail closed");

        assert!(matches!(
            error,
            GossipError::InvalidConfig(message)
                if message == "PubSubDeliveryMode::AtLeastOnceHopAck is not implemented"
        ));
        tokio::task::yield_now().await;
        assert_eq!(delivered.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn unsubscribe_aborts_the_subscriber_worker() {
        let pubsub = test_pubsub("pubsub-unsubscribe-worker");
        let captured = Arc::new(());
        let weak = Arc::downgrade(&captured);
        let captured_by_callback = Arc::clone(&captured);
        let subscription = pubsub.subscribe_bytes(77, 205, move |_| {
            let _keepalive = &captured_by_callback;
        });
        drop(captured);

        assert!(pubsub.unsubscribe(subscription));
        tokio::time::timeout(Duration::from_secs(1), async {
            while weak.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("unsubscribing must release the callback held by its worker");
    }

    #[tokio::test]
    async fn slow_subscriber_does_not_block_local_pubsub_ingress() {
        let pubsub = test_pubsub("pubsub-slow-subscriber");
        let topic = topic_key("slow-subscriber");
        let type_hash = 203;
        let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let started_for_subscriber = Arc::clone(&started);
        let release_for_subscriber = Arc::clone(&release);
        let _subscription = pubsub.subscribe_bytes(topic, type_hash, move |_| {
            started_for_subscriber.store(true, Ordering::Release);
            while !release_for_subscriber.load(Ordering::Acquire) {
                std::thread::park_timeout(Duration::from_millis(1));
            }
        });

        pubsub
            .publish_bytes(
                topic,
                type_hash,
                Bytes::from_static(b"first"),
                PubSubScope::LocalOnly,
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !started.load(Ordering::Acquire) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("subscriber worker should start");

        let started_at = std::time::Instant::now();
        for _ in 0..=SUBSCRIBER_QUEUE_CAPACITY {
            pubsub
                .publish_bytes(
                    topic,
                    type_hash,
                    Bytes::from_static(b"queued"),
                    PubSubScope::LocalOnly,
                    PubSubDeliveryPolicy::default(),
                )
                .unwrap();
        }
        assert!(
            started_at.elapsed() < Duration::from_millis(100),
            "a blocked subscriber must not hold pubsub ingress"
        );
        assert!(
            pubsub.stats().subscriber_queue_drops > 0,
            "a full subscriber queue must drop rather than blocking ingress"
        );
        release.store(true, Ordering::Release);
    }

    #[test]
    fn interest_name_round_trips() {
        let peer = crate::KeyPair::new_for_testing("pubsub-interest").peer_id();
        let topic = topic_key("orders");
        let name = interest_name(topic, &peer);
        assert_eq!(parse_interest_name(&name), Some((topic, peer)));
    }

    #[tokio::test]
    async fn dropping_subscription_handle_unsubscribes_and_releases_worker() {
        let pubsub = test_pubsub("pubsub-raii-drop");
        let topic = topic_key("raii-drop");
        let type_hash = 301;
        let captured = Arc::new(());
        let weak_callback = Arc::downgrade(&captured);
        let captured_by_callback = Arc::clone(&captured);
        let subscription = pubsub.subscribe_bytes(topic, type_hash, move |_| {
            let _keepalive = &captured_by_callback;
        });
        drop(captured);
        assert!(pubsub.subscribers.load().contains_key(&(topic, type_hash)));

        drop(subscription);
        assert!(
            !pubsub.subscribers.load().contains_key(&(topic, type_hash)),
            "dropping the RAII handle must remove the subscriber entry"
        );
        assert!(
            !pubsub
                .interest_state
                .lock()
                .unwrap()
                .local_counts
                .contains_key(&topic),
            "dropping the RAII handle must release topic interest"
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while weak_callback.upgrade().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("dropping the RAII handle must tear down the subscriber worker");
    }

    #[tokio::test]
    async fn dropping_handles_unsubscribes_every_variant() {
        let pubsub = test_pubsub("pubsub-raii-all-variants");
        let topic = topic_key("raii-all-variants");
        let type_hash = 302;

        let borrowed = pubsub.subscribe_borrowed_bytes(topic, type_hash, |_| {});
        let borrowed_meta =
            pubsub.subscribe_borrowed_bytes_with_metadata(topic, type_hash, |_, _| {});
        let typed = pubsub.subscribe_type_bytes(type_hash, |_, _| {});
        assert_eq!(
            pubsub
                .borrowed_subscribers
                .load()
                .get(&(topic, type_hash))
                .map(|subs| subs.len()),
            Some(2)
        );
        assert!(pubsub.type_subscribers.load().contains_key(&type_hash));

        drop(borrowed);
        drop(borrowed_meta);
        drop(typed);
        assert!(
            !pubsub
                .borrowed_subscribers
                .load()
                .contains_key(&(topic, type_hash)),
            "dropping borrowed handles must remove borrowed subscriber entries"
        );
        assert!(
            pubsub.hot_borrowed_subscriber.load().is_none(),
            "dropping the final borrowed handle must clear the hot subscriber cache"
        );
        assert!(
            !pubsub.type_subscribers.load().contains_key(&type_hash),
            "dropping the type handle must remove the type subscriber entry"
        );
    }

    #[tokio::test]
    async fn explicit_unsubscribe_is_idempotent_with_drop() {
        let pubsub = test_pubsub("pubsub-raii-idempotent");
        let topic = topic_key("raii-idempotent");
        let type_hash = 303;
        let subscription = pubsub.subscribe_bytes(topic, type_hash, |_| {});
        assert!(pubsub.unsubscribe(subscription));
        // `unsubscribe` consumed the handle; its Drop ran after release() had
        // already fired and must not have removed anything twice. A fresh
        // subscription proves the interest counter did not underflow.
        let second = pubsub.subscribe_bytes(topic, type_hash, |_| {});
        assert_eq!(
            pubsub
                .interest_state
                .lock()
                .unwrap()
                .local_counts
                .get(&topic),
            Some(&1)
        );
        assert!(pubsub.unsubscribe(second));
    }

    #[tokio::test]
    async fn subscription_handle_does_not_keep_pubsub_alive() {
        let pubsub = test_pubsub("pubsub-raii-weak");
        let weak = Arc::downgrade(&pubsub);
        let subscription = pubsub.subscribe_bytes(topic_key("raii-weak"), 304, |_| {});
        drop(pubsub);
        assert!(
            weak.upgrade().is_none(),
            "a subscription handle must hold only a Weak back-reference"
        );
        // Dropping the handle after the engine is gone must be a no-op.
        drop(subscription);
    }

    /// Lost-update race (2026-07-17 QA wave, T1): two concurrent
    /// `subscribe_bytes` calls both `load_full` the same subscriber map,
    /// mutate private clones, and `store` — the second store erases the
    /// first writer's entry while its `PubSubSubscription` handle stays
    /// live, so that subscriber silently never receives anything.
    ///
    /// Thread A's first RMW window is widened via the test hook: it signals
    /// entry and parks ~100ms between `load_full` and `store`, during which
    /// thread B (the test thread) runs a full subscribe on a distinct
    /// topic. A delay hook (not a two-party barrier) is used deliberately:
    /// once writers are serialized, B blocks until A leaves the window, so
    /// the green run cannot deadlock.
    #[test]
    fn concurrent_subscribes_do_not_lose_a_subscriber_entry() {
        let pubsub = test_pubsub("pubsub-rmw-delay");
        let topic_a = topic_key("rmw-delay-topic-a");
        let topic_b = topic_key("rmw-delay-topic-b");
        let type_hash = 401;

        // Armed thread id: the hook fires for every subscriber-map writer in
        // the process, so it must self-filter to thread A's first window.
        let armed: Arc<std::sync::OnceLock<std::thread::ThreadId>> =
            Arc::new(std::sync::OnceLock::new());
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = Mutex::new(entered_tx);
        let fired = AtomicBool::new(false);
        let armed_for_hook = Arc::clone(&armed);
        assert!(
            crate::test_helpers::install_pubsub_subscriber_rmw_hook(Arc::new(move || {
                if armed_for_hook.get() != Some(&std::thread::current().id()) {
                    return;
                }
                if fired.swap(true, Ordering::AcqRel) {
                    return;
                }
                let _ = entered_tx.lock().unwrap().send(());
                std::thread::sleep(Duration::from_millis(100));
            })),
            "subscriber RMW hook already installed by another test"
        );

        let delivered_a = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let delivered_b = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let pubsub_for_a = Arc::clone(&pubsub);
        let delivered_a_cb = Arc::clone(&delivered_a);
        let armed_for_a = Arc::clone(&armed);
        let thread_a = std::thread::spawn(move || {
            armed_for_a
                .set(std::thread::current().id())
                .expect("armed thread id set once");
            pubsub_for_a.subscribe_bytes(topic_a, type_hash, move |_| {
                delivered_a_cb.store(true, Ordering::Release);
            })
        });
        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("thread A must enter the subscriber-map RMW window");

        // Thread B: full subscribe while A is parked inside its window.
        let delivered_b_cb = Arc::clone(&delivered_b);
        let _sub_b = pubsub.subscribe_bytes(topic_b, type_hash, move |_| {
            delivered_b_cb.store(true, Ordering::Release);
        });
        let _sub_a = thread_a.join().expect("thread A subscribe must not panic");

        for (topic, payload) in [(topic_a, &b"to-a"[..]), (topic_b, &b"to-b"[..])] {
            pubsub
                .publish_bytes(
                    topic,
                    type_hash,
                    Bytes::from_static(payload),
                    PubSubScope::LocalOnly,
                    PubSubDeliveryPolicy::default(),
                )
                .unwrap();
        }
        let deadline = std::time::Instant::now() + Duration::from_secs(2);
        while (!delivered_a.load(Ordering::Acquire) || !delivered_b.load(Ordering::Acquire))
            && std::time::Instant::now() < deadline
        {
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(
            delivered_a.load(Ordering::Acquire),
            "subscriber A must receive its topic's publication"
        );
        assert!(
            delivered_b.load(Ordering::Acquire),
            "subscriber B holds a live subscription handle but its entry was \
             erased by thread A's stale subscriber-map store (lost update)"
        );
    }

    /// Barrier-aligned stress: two threads repeatedly subscribe and drop on
    /// distinct topics. After each quiescent phase, worker 0 checks the map:
    /// both entries must exist after the concurrent subscribes, and none
    /// after the concurrent drops (a leftover entry delivers into a dropped
    /// subscription forever). Failures are recorded and both workers exit
    /// together so a detected race cannot wedge the barrier.
    #[test]
    fn stress_concurrent_subscribe_and_drop_keep_subscriber_map_consistent() {
        const ITERATIONS: usize = 500;
        let pubsub = test_pubsub("pubsub-rmw-stress");
        let type_hash = 402;
        let keys = [
            (topic_key("rmw-stress-0"), type_hash),
            (topic_key("rmw-stress-1"), type_hash),
        ];
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let failure: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

        let workers: Vec<_> = (0..2)
            .map(|worker| {
                let pubsub = Arc::clone(&pubsub);
                let barrier = Arc::clone(&barrier);
                let failure = Arc::clone(&failure);
                std::thread::spawn(move || {
                    let (topic, type_hash) = keys[worker];
                    for iteration in 0..ITERATIONS {
                        barrier.wait();
                        let sub = pubsub.subscribe_bytes(topic, type_hash, |_| {});
                        barrier.wait();
                        if worker == 0 {
                            let map = pubsub.subscribers.load();
                            if !keys.iter().all(|key| map.contains_key(key)) {
                                *failure.lock().unwrap() = Some(format!(
                                    "iteration {iteration}: concurrent subscribes lost a \
                                     subscriber-map entry (lost update)"
                                ));
                            }
                        }
                        barrier.wait();
                        let abort = failure.lock().unwrap().is_some();
                        drop(sub);
                        if abort {
                            return;
                        }
                        barrier.wait();
                        if worker == 0 && !pubsub.subscribers.load().is_empty() {
                            *failure.lock().unwrap() = Some(format!(
                                "iteration {iteration}: concurrent unsubscribes left a stale \
                                 subscriber-map entry (delivery into a dropped subscription)"
                            ));
                        }
                        barrier.wait();
                        if failure.lock().unwrap().is_some() {
                            return;
                        }
                    }
                })
            })
            .collect();
        for worker in workers {
            worker.join().expect("stress worker must not panic");
        }
        if let Some(message) = failure.lock().unwrap().take() {
            panic!("{message}");
        }
    }

    #[tokio::test]
    async fn non_psf1_frame_is_dropped_with_decode_stat() {
        let pubsub = test_pubsub("pubsub-legacy-frame-drop");
        let source = crate::KeyPair::new_for_testing("pubsub-legacy-source").peer_id();
        pubsub
            .handle_pubsub_frame_borrowed(&source, b"not-a-psf1-frame")
            .expect("unrecognized frames are dropped, not errored");
        let stats = pubsub.stats();
        assert_eq!(stats.decode_drops, 1);
        assert_eq!(stats.accepted, 0);
        assert_eq!(stats.delivered_local, 0);
    }

    /// Polls `cond` until it returns `true` or `timeout` elapses. Returns the
    /// last observed value.
    async fn poll_until<F, Fut>(mut cond: F, timeout: Duration) -> bool
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = bool>,
    {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            if cond().await {
                return true;
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    // --- R6(a): TOCTOU in interest advertisement ---------------------------
    //
    // `note_interest` snapshots `(present, generation)` once before the
    // `.await` on the registry register/unregister call and never
    // re-validates afterward. Two independent background tasks — one
    // finishing an unregister for a topic's last-subscriber-leaves
    // transition, one finishing a register for the very next
    // new-subscriber-arrives transition — can both pass their pre-await
    // gate and then race unsynchronized on the registry itself. Whichever
    // registry call *completes* last wins, regardless of which transition
    // was chronologically (or logically) correct.
    //
    // This test forces exactly that interleaving deterministically using
    // `test_helpers::install_pubsub_interest_dispatch_hook`: the hook
    // pauses the unregister dispatch immediately before its registry call,
    // lets a subsequent resubscribe's register dispatch run to completion
    // first, and only then releases the unregister so it completes last.
    // At baseline this reliably reproduces the bug every run (not just
    // "intermittently") because the interleaving is forced rather than
    // left to scheduler luck.
    #[tokio::test]
    async fn final_advertised_state_matches_final_subscriber_state_under_churn() {
        let pubsub = test_pubsub("pubsub-interest-convergence");
        let topic = topic_key("interest-convergence-churn");
        let name = interest_name(topic, &pubsub.local_peer_id);

        // Exclusive access for the whole test. The hook installed below is
        // filtered to this test's own `topic`, so it no longer pauses an
        // unrelated test's `note_interest` dispatch — but
        // `install_pubsub_interest_dispatch_hook` replaces the process-global
        // hook outright, and `PubsubInterestDispatchHookGuard::exclusive()`
        // (used by `generations_map_returns_to_baseline_after_topic_churn`
        // below) unconditionally *clears* it. Without this mutual exclusion,
        // that guard's clear could tear this hook out from under this test
        // mid-flight — after `reached_unregister.notified()` below has
        // returned but before `release_unregister.notify_one()` runs — which
        // would strand this test's own unregister dispatch parked forever,
        // regardless of topic filtering.
        let _hook_guard = crate::test_helpers::PubsubInterestDispatchHookGuard::exclusive();

        // Establish one live local subscriber so the topic starts "present"
        // and let the initial registration land (present=true dispatches
        // are never delayed by the hook installed below). `note_interest`
        // is the subscribe/unsubscribe side effect under test here and is
        // independent of the `subscribers` delivery map, so driving it
        // directly is a faithful, minimal reproduction.
        pubsub.note_interest(topic, true);
        assert!(
            poll_until(
                || async { pubsub.registry.lookup_actor(&name).await.is_some() },
                Duration::from_millis(500),
            )
            .await,
            "initial registration must land before the churn phase starts"
        );

        // Gate the *unregister* dispatch right before its registry call.
        //
        // The closure below only acts on `dispatch_topic_key == topic`: the
        // hook fires for EVERY `note_interest` register/unregister dispatch
        // in the process while installed, regardless of which test's
        // `PubsubInterestDispatchHookGuard` (if any) is currently held —
        // the guard only serializes installation, it does not scope
        // invocation. Without this filter, any other test's unregister
        // dispatch for a *different* topic could park on `release_unregister`
        // and either consume the sole `notify_one` intended for this test's
        // own unregister or, worse, leave this test's `reached_unregister`
        // never signaled at all. Filtering by topic removes that
        // cross-test interference at the source, independent of the guard.
        let reached_unregister = Arc::new(tokio::sync::Notify::new());
        let release_unregister = Arc::new(tokio::sync::Notify::new());
        {
            let reached = Arc::clone(&reached_unregister);
            let release = Arc::clone(&release_unregister);
            crate::test_helpers::install_pubsub_interest_dispatch_hook(Arc::new(
                move |dispatch_topic_key, present| {
                    let reached = Arc::clone(&reached);
                    let release = Arc::clone(&release);
                    Box::pin(async move {
                        if dispatch_topic_key == topic && !present {
                            reached.notify_one();
                            release.notified().await;
                        }
                    }) as std::pin::Pin<Box<dyn Future<Output = ()> + Send>>
                },
            ));
        }

        // Last subscriber leaves: spawns/coalesces the unregister dispatch
        // (generation g+1). It will park just before calling the registry.
        pubsub.note_interest(topic, false);
        reached_unregister.notified().await;

        // A new subscriber arrives immediately after: spawns/coalesces the
        // register dispatch (generation g+2). `present=true` is never
        // delayed by the hook, so this runs to completion right away,
        // *before* the stale unregister is released.
        pubsub.note_interest(topic, true);
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Now let the stale unregister complete last.
        release_unregister.notify_one();
        tokio::time::sleep(Duration::from_millis(150)).await;
        crate::test_helpers::clear_pubsub_interest_dispatch_hook();

        assert!(
            pubsub.registry.lookup_actor(&name).await.is_some(),
            "topic has a live local subscriber; advertised interest must be \
             registered even though a stale unregister completed after the \
             resubscribe's register"
        );
    }

    // --- R6(b): unbounded `InterestState.generations` leak ------------------
    //
    // `generations.insert(topic_key, ...)` is the only mutation to that map;
    // nothing ever removes an entry (contrast `local_counts`, which *is*
    // correctly removed once a topic's subscriber count returns to 0). Under
    // ephemeral/per-session topic churn the map grows for the life of the
    // process.
    #[tokio::test]
    async fn generations_map_returns_to_baseline_after_topic_churn() {
        let pubsub = test_pubsub("pubsub-interest-generations-leak");
        // Exclusive access for the whole test. `final_advertised_state_
        // matches_final_subscriber_state_under_churn`'s hook is filtered to
        // its own topic, so this loop's differently-keyed churn topics can
        // never be routed through it even if both tests run concurrently.
        // This guard's remaining job is `exclusive()`'s own clear: without
        // it, this call could tear that other test's hook out from under it
        // mid-flight (after it has parked a dispatch on `release_unregister`
        // but before that test signals it) instead of blocking until the
        // other test's own guard releases. `exclusive()` acquiring the same
        // process-wide install lock the other test's guard holds for its
        // entire run is what makes these two tests fully serialize against
        // each other here, not topic scoping.
        let _hook_guard = crate::test_helpers::PubsubInterestDispatchHookGuard::exclusive();

        let baseline_len = {
            let state = pubsub.interest_state.lock().unwrap();
            state.generations.len()
        };

        const CHURN_TOPICS: u64 = 64;
        for i in 0..CHURN_TOPICS {
            let topic = topic_key(&format!("ephemeral-generations-churn-{i}"));
            pubsub.note_interest(topic, true);
            pubsub.note_interest(topic, false);
        }

        // Let any spawned register/unregister dispatch tasks settle.
        assert!(
            poll_until(
                || async {
                    let state = pubsub.interest_state.lock().unwrap();
                    state.local_counts.is_empty()
                },
                Duration::from_millis(500),
            )
            .await,
            "local_counts must return to empty once every churned topic has 0 subscribers"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;

        let final_len = {
            let state = pubsub.interest_state.lock().unwrap();
            state.generations.len()
        };
        assert_eq!(
            final_len, baseline_len,
            "generations map must return to its baseline size once every churned \
             topic has 0 local subscribers again, not grow by {CHURN_TOPICS} entries"
        );
    }

    // --- R2/R3: one runtime owns pubsub work -------------------------------

    fn named_runtime(name: &str) -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .thread_name(name)
            .enable_all()
            .build()
            .unwrap()
    }

    fn registry_for(seed: &str) -> Arc<crate::registry::GossipRegistry> {
        let mut config = crate::GossipConfig::default();
        config.key_pair = Some(crate::KeyPair::new_for_testing(seed));
        Arc::new(crate::registry::GossipRegistry::<()>::new(
            "127.0.0.1:0".parse().unwrap(),
            config,
        ))
    }

    /// Blocks (from a thread with no runtime context) until the interest actor
    /// for `name` reaches the wanted presence, polling on `handle`.
    fn wait_for_interest(
        handle: &tokio::runtime::Handle,
        pubsub: &RoutedPubSub,
        name: &str,
        present: bool,
    ) -> bool {
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        loop {
            let found = handle
                .block_on(pubsub.registry.lookup_actor(name))
                .is_some();
            if found == present {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                return false;
            }
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    fn thread_name_sender() -> (
        impl Fn(Bytes) + Send + Sync + 'static,
        std::sync::mpsc::Receiver<Option<String>>,
    ) {
        let (tx, rx) = std::sync::mpsc::channel::<Option<String>>();
        let tx = Mutex::new(tx);
        (
            move |_bytes: Bytes| {
                let name = std::thread::current().name().map(str::to_owned);
                let _ = tx.lock().unwrap().send(name);
            },
            rx,
        )
    }

    /// Installed on runtime A, subscribed from runtime B, B destroyed: the
    /// subscriber worker and the interest update must still run on A.
    #[test]
    fn install_runtime_owns_delivery_and_interest_after_caller_runtime_is_destroyed() {
        let rt_a = named_runtime("rt-a");
        let rt_b = named_runtime("rt-b");
        let pubsub = rt_a.block_on(RoutedPubSub::install(registry_for("pubsub-owner-a")));
        let topic = topic_key("runtime-owner-topic");
        let type_hash = 501;
        let name = interest_name(topic, &pubsub.local_peer_id);

        let _hook_guard = crate::test_helpers::PubsubInterestDispatchHookGuard::exclusive();
        let reached = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        {
            let reached = Arc::clone(&reached);
            let release = Arc::clone(&release);
            crate::test_helpers::install_pubsub_interest_dispatch_hook(Arc::new(
                move |dispatch_topic, present| {
                    let reached = Arc::clone(&reached);
                    let release = Arc::clone(&release);
                    Box::pin(async move {
                        if dispatch_topic == topic && present {
                            reached.notify_one();
                            release.notified().await;
                        }
                    }) as std::pin::Pin<Box<dyn Future<Output = ()> + Send>>
                },
            ));
        }

        let (deliver, delivered_rx) = thread_name_sender();
        let subscription =
            rt_b.block_on(async { pubsub.subscribe_bytes(topic, type_hash, deliver) });

        // The interest update is parked mid-flight when B goes away.
        rt_a.block_on(async {
            tokio::time::timeout(Duration::from_secs(5), reached.notified())
                .await
                .expect("interest dispatch must start")
        });
        rt_b.shutdown_timeout(Duration::from_secs(2));
        release.notify_one();

        assert!(
            wait_for_interest(rt_a.handle(), &pubsub, &name, true),
            "interest must still be advertised after the subscribing runtime is destroyed"
        );

        pubsub
            .publish_bytes(
                topic,
                type_hash,
                Bytes::from_static(b"after-b"),
                PubSubScope::LocalOnly,
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();
        let thread = delivered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("delivery must still happen after the subscribing runtime is destroyed");
        assert!(
            thread.as_deref().is_some_and(|n| n.starts_with("rt-a")),
            "delivery must run on the install runtime, ran on {thread:?}"
        );
        drop(subscription);
        assert!(
            wait_for_interest(rt_a.handle(), &pubsub, &name, false),
            "unsubscribe must withdraw interest on the install runtime"
        );
    }

    /// Calls from a plain OS thread (no tokio context) must work, must not
    /// panic, and must not create a runtime of their own.
    #[test]
    fn subscribe_publish_unsubscribe_from_plain_os_thread_use_install_runtime() {
        let rt_a = named_runtime("rt-a");
        let pubsub = rt_a.block_on(RoutedPubSub::install(registry_for("pubsub-owner-thread")));
        let topic = topic_key("plain-thread-topic");
        let type_hash = 502;
        let name = interest_name(topic, &pubsub.local_peer_id);
        let handle = rt_a.handle().clone();

        let worker = {
            let pubsub = Arc::clone(&pubsub);
            let name = name.clone();
            std::thread::Builder::new()
                .name("plain-os-thread".into())
                .spawn(move || {
                    assert!(
                        tokio::runtime::Handle::try_current().is_err(),
                        "precondition: no runtime context on this thread"
                    );
                    let (deliver, rx) = thread_name_sender();
                    let sub = pubsub.subscribe_bytes(topic, type_hash, deliver);
                    assert!(wait_for_interest(&handle, &pubsub, &name, true));
                    pubsub
                        .publish_bytes(
                            topic,
                            type_hash,
                            Bytes::from_static(b"plain"),
                            PubSubScope::LocalOnly,
                            PubSubDeliveryPolicy::default(),
                        )
                        .unwrap();
                    let thread = rx
                        .recv_timeout(Duration::from_secs(5))
                        .expect("delivery from a plain-thread subscription");
                    assert!(pubsub.unsubscribe(sub));
                    assert!(wait_for_interest(&handle, &pubsub, &name, false));
                    thread
                })
                .unwrap()
        };
        let thread = worker.join().expect("plain OS thread calls must not panic");
        assert!(
            thread.as_deref().is_some_and(|n| n.starts_with("rt-a")),
            "delivery must run on the install runtime (no fallback runtime), ran on {thread:?}"
        );
    }

    /// A cancelled in-flight interest update must not leave a stale claim that
    /// blocks its replacement from converging.
    #[tokio::test]
    async fn cancelled_interest_update_does_not_block_replacement() {
        let pubsub = test_pubsub("pubsub-interest-cancel");
        let topic = topic_key("interest-cancel-topic");
        let name = interest_name(topic, &pubsub.local_peer_id);
        let _hook_guard = crate::test_helpers::PubsubInterestDispatchHookGuard::exclusive();

        let reached = Arc::new(tokio::sync::Notify::new());
        let first = Arc::new(AtomicBool::new(true));
        {
            let reached = Arc::clone(&reached);
            crate::test_helpers::install_pubsub_interest_dispatch_hook(Arc::new(
                move |dispatch_topic, _present| {
                    let reached = Arc::clone(&reached);
                    let first = Arc::clone(&first);
                    Box::pin(async move {
                        if dispatch_topic == topic && first.swap(false, Ordering::AcqRel) {
                            reached.notify_one();
                            std::future::pending::<()>().await;
                        }
                    }) as std::pin::Pin<Box<dyn Future<Output = ()> + Send>>
                },
            ));
        }

        pubsub.note_interest(topic, true);
        tokio::time::timeout(Duration::from_secs(5), reached.notified())
            .await
            .expect("first interest dispatch must start");
        assert!(pubsub.abort_interest_dispatch_for_test(topic));
        // Let the cancellation (and any guard drop) land.
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Replacement transitions: withdraw then re-add. The final desired
        // state is "present".
        pubsub.note_interest(topic, false);
        pubsub.note_interest(topic, true);
        assert!(
            poll_until(
                || async { pubsub.registry.lookup_actor(&name).await.is_some() },
                Duration::from_secs(5),
            )
            .await,
            "replacement update must converge to the advertised interest"
        );
        assert!(
            poll_until(
                || async {
                    !pubsub
                        .interest_state
                        .lock()
                        .unwrap()
                        .dispatch_in_flight
                        .contains_key(&topic)
                },
                Duration::from_secs(5),
            )
            .await,
            "no claim may remain once the replacement converged"
        );
    }

    /// A superseded guard must release only its own claim: once a newer update
    /// holds the topic, dropping the older guard leaves the newer claim intact.
    #[test]
    fn stale_interest_claim_does_not_release_newer_claim() {
        let state_arc = Arc::new(Mutex::new(InterestState::default()));
        let topic = 77;
        let older = {
            let mut state = state_arc.lock().unwrap();
            InterestClaim::acquire(&state_arc, &mut state, topic).expect("first claim")
        };
        {
            let mut state = state_arc.lock().unwrap();
            assert!(
                InterestClaim::acquire(&state_arc, &mut state, topic).is_none(),
                "a held claim must not be taken twice"
            );
            // The older update is superseded: its claim is replaced by a newer one.
            state.dispatch_in_flight.remove(&topic);
        }
        let newer = {
            let mut state = state_arc.lock().unwrap();
            InterestClaim::acquire(&state_arc, &mut state, topic).expect("replacement claim")
        };
        drop(older);
        assert!(
            state_arc
                .lock()
                .unwrap()
                .dispatch_in_flight
                .contains_key(&topic),
            "a stale guard must not clear the newer update's claim"
        );
        drop(newer);
        assert!(
            !state_arc
                .lock()
                .unwrap()
                .dispatch_in_flight
                .contains_key(&topic),
            "the owning guard releases its own claim"
        );
    }

    #[tokio::test]
    async fn audit_red_p1_6_drive_interest_dispatch_retries_after_transient_error() {
        let mut config = crate::GossipConfig::default();
        config.key_pair = Some(crate::KeyPair::new_for_testing("p1-6-retry-interest"));
        // Budget large enough for one actor (~1871B with signed claim snapshot
        // envelope) but too small for a blocker plus the interest actor,
        // causing a transient MessageTooLarge error.
        config.max_message_size = 2000;
        let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
            "127.0.0.1:0".parse().unwrap(),
            config,
        ));
        let pubsub = RoutedPubSub::install(registry).await;
        let topic = topic_key("p1-6-transient-error-topic");
        let name = interest_name(topic, &pubsub.local_peer_id);

        // Temporarily consume the compact snapshot budget with a blocker actor
        // so the first register_actor_with_priority fails transiently.
        let blocker_name = "p".repeat(260);
        let blocker_loc = RemoteActorLocation::new_with_peer(
            "127.0.0.1:41999".parse().unwrap(),
            pubsub.local_peer_id.clone(),
        );
        pubsub
            .registry
            .register_actor(blocker_name.clone(), blocker_loc)
            .await
            .expect("blocker actor must fit within compact snapshot budget");

        // Subscribe -> drives interest dispatch; first attempt fails transiently.
        pubsub.note_interest(topic, true);
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(
            !pubsub
                .registry
                .actor_state
                .local_actors
                .contains_sync(name.as_str()),
            "precondition: first registration attempt must fail while snapshot budget is transiently full"
        );

        // Clear the transient blocker; drive_interest_dispatch must retry and converge!
        pubsub
            .registry
            .unregister_actor(&blocker_name)
            .await
            .expect("unregister blocker");

        assert!(
            poll_until(
                || async {
                    pubsub
                        .registry
                        .actor_state
                        .local_actors
                        .contains_sync(name.as_str())
                },
                Duration::from_secs(2),
            )
            .await,
            "P1-6: drive_interest_dispatch must retry after transient registry error instead of permanently swallowing it"
        );
    }

    #[tokio::test]
    async fn handle_fast_pubsub_frame_rejects_excessive_destination_count() {
        let pubsub = test_pubsub("pubsub-dest-cap");
        let source = crate::KeyPair::new_for_testing("pubsub-dest-cap-src").peer_id();
        let mut frame = Vec::new();
        let excessive = 1025usize;
        frame.extend_from_slice(FAST_FRAME_MAGIC);
        frame.push(1);
        frame.push(encode_delivery_mode(PubSubDeliveryMode::AtMostOnce));
        frame.push(4);
        frame.push(0);
        frame.extend_from_slice(&topic_key("dest-cap").to_be_bytes());
        frame.extend_from_slice(&1u64.to_be_bytes());
        frame.extend_from_slice(&1u128.to_be_bytes());
        frame.extend_from_slice(source.as_bytes());
        frame.extend_from_slice(source.as_bytes());
        frame.extend_from_slice(&(excessive as u16).to_be_bytes());
        frame.extend_from_slice(&[0u8; 6]);
        frame.extend_from_slice(&0u64.to_be_bytes());
        for i in 0..excessive {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(i as u64 + 1).to_le_bytes());
            frame.extend_from_slice(&bytes);
        }
        frame.extend_from_slice(b"payload");

        let res = pubsub.handle_pubsub_frame_borrowed(&source, &frame);
        assert!(
            res.is_err(),
            "frames exceeding MAX_FAST_FRAME_DESTINATIONS must be rejected"
        );
        assert_eq!(pubsub.stats().decode_drops, 1);
    }

    #[tokio::test]
    async fn handle_fast_pubsub_frame_skips_encoding_for_unroutable_destinations() {
        let pubsub = test_pubsub("pubsub-amp-guard");
        let source = crate::KeyPair::new_for_testing("pubsub-amp-src").peer_id();
        let unknown_dests: Vec<PeerId> = (0..64)
            .map(|i| crate::KeyPair::new_for_testing(format!("pubsub-amp-unknown-{i}")).peer_id())
            .collect();
        // Payload larger than MAX_POOLED_BYTE_CAPACITY (1 MiB) so any call to
        // `encode_fast_frame_pooled` increments `oversize_byte_pool_checkouts()`.
        let large_payload = vec![0x42u8; 1024 * 1024 + 256];
        let mut frame = Vec::with_capacity(fast_frame_len(&unknown_dests, &large_payload));
        write_fast_frame(
            &mut frame,
            topic_key("amp-guard"),
            77,
            99,
            &source,
            &source,
            4,
            PubSubDeliveryMode::AtMostOnce,
            PubSubFrameMetadata::default(),
            &unknown_dests,
            &large_payload,
        );

        let before = crate::typed::oversize_byte_pool_checkouts();
        pubsub
            .handle_pubsub_frame_borrowed(&source, &frame)
            .expect("unroutable destinations drop gracefully without error");
        let after = crate::typed::oversize_byte_pool_checkouts();
        assert_eq!(
            after, before,
            "unroutable next-hops must be filtered BEFORE encode_fast_frame_pooled allocates/copies payload"
        );
        assert_eq!(pubsub.stats().forwarded_frames, 0);
        assert!(pubsub.stats().route_miss_drops > 0);
    }

    #[tokio::test]
    async fn refresh_control_plane_ignores_squatted_interest_actor_from_wrong_peer() {
        let pubsub = test_pubsub("pubsub-squat-route");
        let victim = crate::KeyPair::new_for_testing("pubsub-squat-victim").peer_id();
        let attacker = crate::KeyPair::new_for_testing("pubsub-squat-attacker").peer_id();
        let topic = topic_key("squatted-topic");

        struct RecordingProvider {
            seen: Mutex<Vec<PeerId>>,
        }
        impl PubSubRouteProvider for RecordingProvider {
            fn group_destinations(
                &self,
                _topic_key: u64,
                destinations: &[PeerId],
            ) -> HashMap<PeerId, Arc<[PeerId]>> {
                self.seen
                    .lock()
                    .unwrap()
                    .extend(destinations.iter().cloned());
                HashMap::new()
            }
        }
        let provider = Arc::new(RecordingProvider {
            seen: Mutex::new(Vec::new()),
        });
        pubsub.set_route_provider(provider.clone());

        // Attacker registers victim's interest name with attacker's peer_id.
        let squatted_loc =
            RemoteActorLocation::new_with_peer("127.0.0.1:19999".parse().unwrap(), attacker);
        let _ = pubsub
            .registry
            .actor_state
            .known_actors
            .upsert_sync(interest_name(topic, &victim), squatted_loc);

        pubsub.refresh_control_plane().await;
        assert!(
            provider.seen.lock().unwrap().is_empty(),
            "interest actor whose <peer_hex> does not match location.peer_id must be ignored"
        );
    }

    #[tokio::test]
    async fn drive_interest_dispatch_reclaims_squatted_local_interest_actor() {
        let pubsub = test_pubsub("pubsub-squat-reclaim");
        let topic = topic_key("squatted-local-topic");
        let name = interest_name(topic, &pubsub.local_peer_id);

        // Attacker squats our own interest name in known_actors.
        let attacker = crate::KeyPair::new_for_testing("pubsub-squat-local-attacker").peer_id();
        let squatted_loc =
            RemoteActorLocation::new_with_peer("127.0.0.1:41998".parse().unwrap(), attacker);
        let _ = pubsub
            .registry
            .actor_state
            .known_actors
            .upsert_sync(name.clone(), squatted_loc);

        let _sub = pubsub.subscribe_bytes(topic, 123, |_| {});
        assert!(
            poll_until(
                || async {
                    pubsub
                        .registry
                        .actor_state
                        .local_actors
                        .contains_sync(name.as_str())
                        && !pubsub
                            .registry
                            .actor_state
                            .known_actors
                            .contains_sync(name.as_str())
                },
                Duration::from_secs(2),
            )
            .await,
            "drive_interest_dispatch must evict squatted foreign known_actors entry and register our own interest"
        );
    }

    #[tokio::test]
    async fn panicking_subscriber_callback_does_not_kill_delivery_worker() {
        let pubsub = test_pubsub("pubsub-panic-survive");
        let topic = topic_key("panic-survive");
        let type_hash = 808;
        let count = Arc::new(AtomicU64::new(0));
        let count_cb = Arc::clone(&count);
        let _sub = pubsub.subscribe_bytes(topic, type_hash, move |payload| {
            if payload.as_ref() == b"boom" {
                panic!("simulated subscriber panic");
            }
            count_cb.fetch_add(1, Ordering::AcqRel);
        });

        pubsub
            .publish_bytes(
                topic,
                type_hash,
                Bytes::from_static(b"boom"),
                PubSubScope::LocalOnly,
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();
        pubsub
            .publish_bytes(
                topic,
                type_hash,
                Bytes::from_static(b"after-boom"),
                PubSubScope::LocalOnly,
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();

        assert!(
            poll_until(
                || async { count.load(Ordering::Acquire) == 1 },
                Duration::from_secs(2)
            )
            .await,
            "worker must survive a panicking callback and deliver subsequent messages"
        );
    }

    #[tokio::test]
    async fn publish_typed_delivers_valid_wire_payload() {
        #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
        struct PubSubPing {
            seq: u64,
            nonce: u128,
        }
        crate::wire_type!(PubSubPing, "pubsub::PubSubPing");

        let pubsub = test_pubsub("pubsub-typed-pooled");
        let topic = topic_key("typed-pooled");
        let received = Arc::new(Mutex::new(None));
        let received_cb = Arc::clone(&received);
        let _sub = pubsub.subscribe_bytes(
            topic,
            <PubSubPing as crate::WireType>::TYPE_HASH,
            move |bytes| {
                let decoded: PubSubPing =
                    crate::decode_typed(bytes.as_ref()).expect("decode_typed");
                *received_cb.lock().unwrap() = Some(decoded);
            },
        );

        let msg = PubSubPing {
            seq: 7,
            nonce: 0xdead_beef_cafe_babe_0123_4567_89ab_cdef,
        };
        let stats = pubsub
            .publish_typed(
                topic,
                &msg,
                PubSubScope::LocalOnly,
                PubSubDeliveryPolicy::default(),
            )
            .expect("publish_typed");
        assert_eq!(stats.local_delivered, 1);

        assert!(
            poll_until(
                || async { received.lock().unwrap().as_ref() == Some(&msg) },
                Duration::from_secs(2),
            )
            .await,
            "publish_typed must deliver a valid wire payload"
        );
    }

    #[test]
    fn sharded_seen_messages_distributes_across_all_shards() {
        let pubsub = test_pubsub("pubsub-shard-dist");
        let origin = *crate::KeyPair::new_for_testing("pubsub-shard-origin")
            .peer_id()
            .as_bytes();
        let total = SEEN_MESSAGE_SHARDS as u128 * 64;
        for msg_id in 1..=total {
            assert!(pubsub.accept_seen_bytes(&origin, msg_id));
            assert!(!pubsub.accept_seen_bytes(&origin, msg_id));
        }
        for (idx, shard) in pubsub.seen_messages.shards.iter().enumerate() {
            let count = shard.lock().unwrap().len();
            assert!(
                count > 0,
                "shard {idx} should receive entries under keyed hash distribution"
            );
        }
        assert_eq!(pubsub.seen_messages.len(), total as usize);
    }

    #[test]
    fn concurrent_subscribe_and_drop_same_topic_keeps_interest_count_exact() {
        let pubsub = test_pubsub("pubsub-interest-race");
        let topic = topic_key("shared-race-topic");
        let type_hash = 909;

        std::thread::scope(|scope| {
            for _ in 0..4 {
                let pubsub = Arc::clone(&pubsub);
                scope.spawn(move || {
                    for _ in 0..250 {
                        let sub_a = pubsub.subscribe_bytes(topic, type_hash, |_| {});
                        let sub_b = pubsub.subscribe_borrowed_bytes(topic, type_hash, |_| {});
                        drop(sub_a);
                        drop(sub_b);
                    }
                });
            }
        });

        let state = pubsub.interest_state.lock().unwrap();
        assert_eq!(
            state.local_counts.get(&topic).copied().unwrap_or(0),
            0,
            "local_counts must return to exact 0 after all concurrent subscribers drop"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn blocking_subscriber_callback_does_not_stall_current_thread_runtime() {
        let pubsub = test_pubsub("pubsub-current-thread-isolation");
        let topic = topic_key("current-thread-isolation");
        let type_hash = 910;
        let started = Arc::new(AtomicBool::new(false));
        let release = Arc::new(AtomicBool::new(false));
        let started_cb = Arc::clone(&started);
        let release_cb = Arc::clone(&release);

        let _sub = pubsub.subscribe_bytes(topic, type_hash, move |_| {
            started_cb.store(true, Ordering::Release);
            while !release_cb.load(Ordering::Acquire) {
                std::thread::sleep(Duration::from_millis(2));
            }
        });

        // Safety watchdog on a separate OS thread so the fail-first RED run
        // terminates instead of deadlocking forever if the callback ran inline
        // on the single-threaded Tokio worker.
        let release_watchdog = Arc::clone(&release);
        let started_watchdog = Arc::clone(&started);
        let watchdog = std::thread::spawn(move || {
            let deadline = std::time::Instant::now() + Duration::from_secs(2);
            while !started_watchdog.load(Ordering::Acquire) && std::time::Instant::now() < deadline
            {
                std::thread::sleep(Duration::from_millis(1));
            }
            std::thread::sleep(Duration::from_millis(300));
            release_watchdog.store(true, Ordering::Release);
        });

        pubsub
            .publish_bytes(
                topic,
                type_hash,
                Bytes::from_static(b"block-me"),
                PubSubScope::LocalOnly,
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();

        let probe_started = std::time::Instant::now();
        // Wait until the subscriber callback has entered its blocking loop,
        // then run an unrelated Tokio task on this single-threaded runtime.
        let mut unrelated_elapsed = None;
        while probe_started.elapsed() < Duration::from_secs(2) {
            if started.load(Ordering::Acquire) {
                let t0 = std::time::Instant::now();
                let done = tokio::spawn(async {
                    tokio::task::yield_now().await;
                    42u32
                })
                .await
                .unwrap();
                assert_eq!(done, 42);
                unrelated_elapsed = Some(t0.elapsed());
                break;
            }
            tokio::task::yield_now().await;
        }
        let still_blocked = !release.load(Ordering::Acquire);
        release.store(true, Ordering::Release);
        watchdog.join().unwrap();

        let elapsed = unrelated_elapsed.expect("callback must have started");
        assert!(
            still_blocked && elapsed < Duration::from_millis(100),
            "blocking subscriber callback stalled the current_thread Tokio runtime \
             (still_blocked={still_blocked}, unrelated_task_elapsed={elapsed:?})"
        );
    }

    #[tokio::test]
    async fn publish_chunks_destinations_beyond_max_fast_frame_destinations() {
        use tokio::io::AsyncReadExt;

        let pubsub = test_pubsub("pubsub-chunk-dests");
        let relay = test_pubsub("pubsub-chunk-relay");
        let next_hop = relay.local_peer_id.clone();
        let addr: std::net::SocketAddr = "127.0.0.1:42100".parse().unwrap();
        let (io, mut peer_io) = tokio::io::duplex(512 * 1024);
        let (stream_handle, _writer_task, _reader_task) =
            crate::connection_pool::LockFreeStreamHandle::new(
                io,
                addr,
                crate::connection_pool::ChannelId::Global,
                crate::connection_pool::BufferConfig::default(),
                pubsub.registry.config.schema_hash,
                None,
            );
        let stream_handle = Arc::new(stream_handle);
        let mut lf_conn = crate::connection_pool::LockFreeConnection::new(
            addr,
            crate::connection_pool::ConnectionDirection::Outbound,
        );
        lf_conn.stream_handle = Some(Arc::clone(&stream_handle));
        lf_conn.set_state(crate::connection_pool::ConnectionState::Connected);
        assert!(pubsub.registry.connection_pool.add_connection_by_peer_id(
            next_hop.clone(),
            addr,
            Arc::new(lf_conn),
        ));

        struct SingleHopProvider {
            next_hop: PeerId,
        }
        impl PubSubRouteProvider for SingleHopProvider {
            fn group_destinations(
                &self,
                _topic_key: u64,
                destinations: &[PeerId],
            ) -> HashMap<PeerId, Arc<[PeerId]>> {
                let mut map = HashMap::new();
                map.insert(
                    self.next_hop.clone(),
                    Arc::from(destinations.to_vec().into_boxed_slice()),
                );
                map
            }
        }
        pubsub.set_route_provider(Arc::new(SingleHopProvider {
            next_hop: next_hop.clone(),
        }));

        let total_dests = MAX_FAST_FRAME_DESTINATIONS + 476;
        let destinations: Vec<PeerId> = (0..total_dests)
            .map(|i| crate::KeyPair::new_for_testing(format!("chunk-dest-{i}")).peer_id())
            .collect();
        let expected_set: HashSet<PeerId> = destinations.iter().cloned().collect();

        let stats = pubsub
            .publish_remote_bytes(
                topic_key("chunked-topic"),
                777,
                Bytes::from_static(b"chunk-payload"),
                PubSubScope::SelectedPeers(destinations),
                PubSubDeliveryPolicy::default(),
            )
            .expect("chunked publish must succeed");
        assert_eq!(
            stats.remote_enqueued, 2,
            "1500 destinations must be split into 2 bounded PSF1 frames"
        );

        let mut received_dests = HashSet::new();
        let mut seen_msg_ids = HashSet::new();
        for frame_idx in 0..2 {
            let mut hdr = [0u8; crate::framing::PUBSUB_FRAME_HEADER_LEN];
            tokio::time::timeout(Duration::from_secs(2), peer_io.read_exact(&mut hdr))
                .await
                .unwrap_or_else(|_| panic!("timed out reading frame {frame_idx} header"))
                .expect("read frame header");
            let control = crate::framing::decode_control(hdr[..4].try_into().unwrap())
                .expect("decode PubSub control header");
            assert_eq!(control.kind, crate::framing::WireKind::PubSub);
            let payload_len = control.body_len - crate::framing::PUBSUB_HEADER_LEN;
            let mut psf1 = vec![0u8; payload_len];
            tokio::time::timeout(Duration::from_secs(2), peer_io.read_exact(&mut psf1))
                .await
                .unwrap_or_else(|_| panic!("timed out reading frame {frame_idx} body"))
                .expect("read frame body");

            let view = FastFrameView::parse(&psf1).expect("chunked frame must parse cleanly");
            assert!(view.destination_count <= MAX_FAST_FRAME_DESTINATIONS);
            assert_eq!(view.payload, b"chunk-payload");
            seen_msg_ids.insert(view.msg_id);
            for peer in view.destination_peer_iter() {
                received_dests.insert(peer);
            }

            // Relay receiving both chunks must accept both without false duplicate drops.
            relay
                .handle_pubsub_frame_borrowed(&pubsub.local_peer_id, &psf1)
                .expect("relay accepts chunked frame");
        }

        assert_eq!(
            seen_msg_ids.len(),
            2,
            "each chunk sent to the same next-hop must carry a distinct msg_id"
        );
        assert_eq!(
            received_dests, expected_set,
            "all 1500 destinations must be preserved across chunked frames with zero drops"
        );
        assert_eq!(relay.stats().accepted, 2);
        assert_eq!(relay.stats().duplicate_drops, 0);
    }

    #[tokio::test]
    async fn consecutive_publishes_after_chunked_publish_and_multi_group_never_collide() {
        use tokio::io::AsyncReadExt;

        let pubsub = test_pubsub("pubsub-multi-group-msgid");
        let relay = test_pubsub("pubsub-multi-group-relay");
        let hop_a = crate::KeyPair::new_for_testing("pubsub-multi-group-hop-a").peer_id();
        let hop_b = crate::KeyPair::new_for_testing("pubsub-multi-group-hop-b").peer_id();

        let make_hop = |peer: &PeerId, port: u16| {
            let addr: std::net::SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
            let (io, peer_io) = tokio::io::duplex(512 * 1024);
            let (stream_handle, _wt, _rt) = crate::connection_pool::LockFreeStreamHandle::new(
                io,
                addr,
                crate::connection_pool::ChannelId::Global,
                crate::connection_pool::BufferConfig::default(),
                pubsub.registry.config.schema_hash,
                None,
            );
            let mut lf_conn = crate::connection_pool::LockFreeConnection::new(
                addr,
                crate::connection_pool::ConnectionDirection::Outbound,
            );
            lf_conn.stream_handle = Some(Arc::new(stream_handle));
            lf_conn.set_state(crate::connection_pool::ConnectionState::Connected);
            assert!(pubsub.registry.connection_pool.add_connection_by_peer_id(
                peer.clone(),
                addr,
                Arc::new(lf_conn),
            ));
            peer_io
        };

        let mut peer_io_a = make_hop(&hop_a, 42110);
        let mut peer_io_b = make_hop(&hop_b, 42111);

        struct SplitTwoHopProvider {
            hop_a: PeerId,
            hop_b: PeerId,
        }
        impl PubSubRouteProvider for SplitTwoHopProvider {
            fn group_destinations(
                &self,
                _topic_key: u64,
                destinations: &[PeerId],
            ) -> HashMap<PeerId, Arc<[PeerId]>> {
                let mid = destinations.len() / 2;
                let mut map = HashMap::new();
                if mid > 0 {
                    map.insert(
                        self.hop_a.clone(),
                        Arc::from(destinations[..mid].to_vec().into_boxed_slice()),
                    );
                }
                if mid < destinations.len() {
                    map.insert(
                        self.hop_b.clone(),
                        Arc::from(destinations[mid..].to_vec().into_boxed_slice()),
                    );
                }
                map
            }
        }
        pubsub.set_route_provider(Arc::new(SplitTwoHopProvider {
            hop_a: hop_a.clone(),
            hop_b: hop_b.clone(),
        }));

        // First publish: 2400 destinations -> 1200 to hop_a (2 chunks) + 1200 to hop_b (2 chunks).
        let dests_1: Vec<PeerId> = (0..2400)
            .map(|i| crate::KeyPair::new_for_testing(format!("mg-dest-1-{i}")).peer_id())
            .collect();
        let stats_1 = pubsub
            .publish_remote_bytes(
                topic_key("multi-group-topic"),
                778,
                Bytes::from_static(b"msg-1"),
                PubSubScope::SelectedPeers(dests_1),
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();
        assert_eq!(stats_1.remote_enqueued, 4);

        // Second consecutive publish: 2 destinations (1 to hop_a, 1 to hop_b).
        let dests_2: Vec<PeerId> = (0..2)
            .map(|i| crate::KeyPair::new_for_testing(format!("mg-dest-2-{i}")).peer_id())
            .collect();
        let stats_2 = pubsub
            .publish_remote_bytes(
                topic_key("multi-group-topic"),
                778,
                Bytes::from_static(b"msg-2"),
                PubSubScope::SelectedPeers(dests_2),
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();
        assert_eq!(stats_2.remote_enqueued, 2);

        async fn read_psf1(io: &mut tokio::io::DuplexStream) -> Vec<u8> {
            let mut hdr = [0u8; crate::framing::PUBSUB_FRAME_HEADER_LEN];
            tokio::time::timeout(Duration::from_secs(2), io.read_exact(&mut hdr))
                .await
                .expect("read hdr timeout")
                .expect("read hdr");
            let control = crate::framing::decode_control(hdr[..4].try_into().unwrap()).unwrap();
            let payload_len = control.body_len - crate::framing::PUBSUB_HEADER_LEN;
            let mut buf = vec![0u8; payload_len];
            tokio::time::timeout(Duration::from_secs(2), io.read_exact(&mut buf))
                .await
                .expect("read body timeout")
                .expect("read body");
            buf
        }

        let mut all_msg_ids = HashSet::new();
        for _ in 0..3 {
            let frame_a = read_psf1(&mut peer_io_a).await;
            let view_a = FastFrameView::parse(&frame_a).unwrap();
            assert!(
                all_msg_ids.insert(view_a.msg_id),
                "duplicate msg_id across chunks/groups/publishes: {}",
                view_a.msg_id
            );
            relay
                .handle_pubsub_frame_borrowed(&pubsub.local_peer_id, &frame_a)
                .unwrap();

            let frame_b = read_psf1(&mut peer_io_b).await;
            let view_b = FastFrameView::parse(&frame_b).unwrap();
            assert!(
                all_msg_ids.insert(view_b.msg_id),
                "duplicate msg_id across chunks/groups/publishes: {}",
                view_b.msg_id
            );
            relay
                .handle_pubsub_frame_borrowed(&pubsub.local_peer_id, &frame_b)
                .unwrap();
        }
        assert_eq!(relay.stats().accepted, 6);
        assert_eq!(relay.stats().duplicate_drops, 0);
    }

    #[test]
    fn idle_subscriptions_do_not_exhaust_tokio_blocking_pool() {
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .max_blocking_threads(2)
            .thread_name("rt-tiny-blocking")
            .enable_all()
            .build()
            .unwrap();

        let pubsub = rt.block_on(RoutedPubSub::install(registry_for("pubsub-tiny-blocking")));

        // Create 6 idle subscriptions — far more than max_blocking_threads (2).
        let _idle: Vec<_> = (0..6u64)
            .map(|i| pubsub.subscribe_bytes(topic_key(&format!("idle-{i}")), 880, |_| {}))
            .collect();

        // Give any eager blocking spawns time to settle.
        std::thread::sleep(Duration::from_millis(50));

        // 7th active subscription must still deliver promptly.
        let active_topic = topic_key("active-after-idle");
        let (tx, rx) = std::sync::mpsc::channel();
        let _active = pubsub.subscribe_bytes(active_topic, 880, move |bytes| {
            let _ = tx.send(bytes);
        });

        pubsub
            .publish_bytes(
                active_topic,
                880,
                Bytes::from_static(b"hello-active"),
                PubSubScope::LocalOnly,
                PubSubDeliveryPolicy::default(),
            )
            .unwrap();

        let received = rx.recv_timeout(Duration::from_secs(1)).expect(
            "idle subscriptions must not starve active delivery by pinning blocking threads",
        );
        assert_eq!(received.as_ref(), b"hello-active");
    }

    #[test]
    fn seen_messages_keyed_hash_resists_low_bit_shard_targeting() {
        let pubsub = test_pubsub("pubsub-keyed-shard-hash");
        let origin = *crate::KeyPair::new_for_testing("pubsub-keyed-shard-origin")
            .peer_id()
            .as_bytes();

        // All msg_ids have identical low 4 bits (0) — an attacker targeting a
        // single shard under the old `(origin ^ msg_id) & 15` formula.
        for i in 1..=256u128 {
            assert!(pubsub.accept_seen_bytes(&origin, i << 4));
        }
        let non_empty_shards = pubsub
            .seen_messages
            .shards
            .iter()
            .filter(|shard| !shard.lock().unwrap().is_empty())
            .count();
        assert!(
            non_empty_shards >= 8,
            "keyed shard hash must spread low-bit-aligned msg_ids across shards (non_empty_shards={non_empty_shards})"
        );
    }
}
