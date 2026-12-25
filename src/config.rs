use std::time::Duration;

/// Default retry interval for failed peer connections
pub const DEFAULT_PEER_RETRY_SECONDS: u64 = 5;
pub const DEFAULT_PEER_SUPERVISOR_SECONDS: u64 = 1;

/// Default cap on configured-peer dials in flight within one supervisor sweep.
pub const DEFAULT_PEER_SWEEP_DIAL_CONCURRENCY: usize = 16;

/// Default maximum failed connection attempts before marking peer as failed
pub const DEFAULT_MAX_PEER_FAILURES: usize = 2;

/// Default gossip interval in seconds
pub const DEFAULT_GOSSIP_INTERVAL_SECS: u64 = 5;

/// Default cleanup interval in seconds  
pub const DEFAULT_CLEANUP_INTERVAL_SECS: u64 = 60;

/// Default dead peer timeout in seconds (15 minutes)
pub const DEFAULT_DEAD_PEER_TIMEOUT_SECS: u64 = 900;

/// Default max concurrent ask inflight
pub const DEFAULT_ASK_WINDOW: usize = 128;

/// Stable v3 actor/stream frame schema guard. Every default transport writes
/// and requires this value, making layout drift a fail-closed wire reject.
///
/// Bumped to v2 by the wire-protocol batch (ask NACK, unconditional typed
/// type-hash prefix, wire-kind capability gating, stable direct-ask
/// request_id): every one of those changes the bytes on the wire, so a peer
/// running the old code and a peer running this code must never be allowed
/// to interoperate on it. Because this is checked for exact equality during
/// the Hello handshake (`handshake::perform_hello_handshake`), a mixed
/// fleet fails closed at connection time -- old and new peers simply refuse
/// each other with a clean "schema hash mismatch" rejection -- rather than
/// half-speaking two incompatible dialects of the same frame kinds. This is
/// a flag-day cutover: every node in the fleet must upgrade together.
pub const DEFAULT_SCHEMA_HASH: u64 =
    crate::typed::fnv1a_hash("icanact-remote/v3/actor-stream-frame-schema/v3-boot-id");

/// Default cap on simultaneous in-flight (post-accept, pre-identified) inbound
/// handshakes. Bounds half-open inbound tasks.
pub const DEFAULT_MAX_INFLIGHT_INBOUND_HANDSHAKES: usize = 256;

/// Default cooldown after a duplicate-connection tie-break eviction before
/// the losing side (or a timed-out preferred-inbound fallback dialer) may
/// redial the same peer. See `GossipConfig::tie_break_reconnect_cooldown`.
pub const DEFAULT_TIE_BREAK_RECONNECT_COOLDOWN_MS: u64 = 250;

/// Default bound on how long the higher-NodeId (preferred-inbound) side of a
/// duplicate-connection tie-break waits for the peer's inbound dial before
/// falling back to its own outbound dial. See
/// `GossipConfig::preferred_inbound_wait`.
///
/// Deliberately well under the supervisor per-attempt budget
/// (`min(connection_timeout, 900ms)`, see `supervise_configured_peers`) so a
/// single supervisor tick can both wait out this window AND complete the
/// fallback dial — otherwise the higher-NodeId side never reaches the fallback
/// under the supervisor and reconnect stalls for the full `connection_timeout`
/// (the SWIM Dead-verdict reconnect amplifier). Must also stay under a SWIM
/// consumer's disconnect-debounce window so a falsely-`Dead` peer re-establishes
/// before the next teardown.
pub const DEFAULT_PREFERRED_INBOUND_WAIT_MS: u64 = 500;

/// Per-attempt budget the configured-peer supervisor wraps around each reconnect
/// (`supervise_configured_peers`): the effective budget is
/// `min(connection_timeout, SUPERVISOR_PER_ATTEMPT_BUDGET_MS)`, keeping the 1Hz
/// supervisor cadence even when a peer is down. `preferred_inbound_wait` is
/// clamped below this so a single supervisor tick can wait out the
/// preferred-inbound window AND still reach the fallback dial (see
/// `validate_and_normalize`).
pub const SUPERVISOR_PER_ATTEMPT_BUDGET_MS: u64 = 900;

/// Default small cluster threshold - clusters with this many nodes or fewer use full sync
/// Set to 0 to always use delta sync when possible
pub const DEFAULT_SMALL_CLUSTER_THRESHOLD: usize = 5;

/// Default: keep NAT role-based reconnect suppression disabled in production.
pub const DEFAULT_NAT_ROLE_RECONNECT_ENABLED: bool = false;

/// Default TCP keepalive idle time (seconds)
pub const DEFAULT_TCP_KEEPALIVE_IDLE_SECS: u64 = 1;

/// Default TCP keepalive interval (seconds)
pub const DEFAULT_TCP_KEEPALIVE_INTERVAL_SECS: u64 = 1;

/// Default TCP keepalive probe retries
pub const DEFAULT_TCP_KEEPALIVE_RETRIES: u32 = 3;

/// TCP keepalive configuration for fast disconnect detection during idle periods
#[derive(Debug, Clone)]
pub struct TcpKeepaliveConfig {
    /// Idle time before sending keepalive probes
    pub idle: Duration,
    /// Interval between keepalive probes
    pub interval: Duration,
    /// Number of failed probes before declaring the socket dead (platform dependent).
    /// Linux and Android also need a limit for unacknowledged data, which replaces this count:
    /// there a dead peer is noticed after 30 seconds, or after `idle + interval * retries` if longer.
    pub retries: Option<u32>,
}

/// Domain-specific recovery behavior for cached peer connections.
///
/// Defaults are intentionally conservative for general actor traffic: a slow actor handler should
/// not normally cause a transport session to be torn down. Latency-sensitive domains can opt in
/// through their `RegistryTransportBootstrap`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ConnectionRecoveryPolicy {
    /// On actor-ask timeout, evict the cached transport session for the target peer.
    pub evict_peer_on_ask_timeout: bool,
    /// On actor-ask cancellation, evict the cached transport session for the target peer.
    pub evict_peer_on_ask_cancel: bool,
    /// After evicting on timeout, reconnect and retry the actor ask once.
    pub retry_actor_ask_once_after_timeout: bool,
    /// Number of *consecutive* ask outcomes a consumer classifies as
    /// streak-timeouts (via the `note_peer_ask_*` mechanism) before the cached
    /// transport session is evicted. `0` disables the streak mechanism.
    ///
    /// This is the single, generic eviction mechanism: the consumer supplies
    /// the domain classification (which errors count, which RPCs participate)
    /// and icanact-remote owns the per-peer counter, the threshold, the
    /// reset-on-success, and the instance-guarded teardown. It lets
    /// latency-sensitive consumers ride over transient transport blips
    /// instead of evicting on the first timeout.
    pub consecutive_timeout_threshold: u8,
}

impl ConnectionRecoveryPolicy {
    pub const fn aggressive_ask_timeout_recovery() -> Self {
        Self {
            evict_peer_on_ask_timeout: true,
            evict_peer_on_ask_cancel: true,
            retry_actor_ask_once_after_timeout: true,
            consecutive_timeout_threshold: 0,
        }
    }

    /// Streak-based recovery: evict only after `threshold` consecutive
    /// consumer-classified streak-timeouts (hard transport faults still evict
    /// immediately). Rides over transient blips shorter than the streak. Used
    /// by latency-sensitive consumers such as consensus layers.
    pub const fn streak_ask_timeout_recovery(threshold: u8) -> Self {
        Self {
            evict_peer_on_ask_timeout: false,
            evict_peer_on_ask_cancel: false,
            retry_actor_ask_once_after_timeout: false,
            consecutive_timeout_threshold: threshold,
        }
    }
}

/// Configuration for the gossip registry
#[derive(Debug, Clone)]
pub struct GossipConfig {
    /// Node's key pair for identification (must be unique in the cluster)
    pub key_pair: Option<crate::KeyPair>,
    /// Interval between gossip rounds
    pub gossip_interval: Duration,
    /// Maximum number of peers to gossip to in each round
    pub max_gossip_peers: usize,
    /// Time-to-live for actor entries
    pub actor_ttl: Duration,
    /// Cleanup interval for stale entries
    pub cleanup_interval: Duration,
    /// Connection timeout for outbound connections
    pub connection_timeout: Duration,
    /// Response timeout for gossip exchanges
    pub response_timeout: Duration,
    /// Maximum message size in bytes
    pub max_message_size: usize,
    /// Maximum number of remotely learned actors retained globally.
    pub max_known_actors: usize,
    /// Maximum number of remotely learned actors accepted from one peer.
    pub max_known_actors_per_peer: usize,
    /// Optional schema/version hash for protocol guardrails.
    pub schema_hash: Option<u64>,
    /// Maximum number of failed connection attempts before marking peer as failed
    pub max_peer_failures: usize,
    /// Time to wait before retrying failed peers
    pub peer_retry_interval: Duration,
    /// How often the p2p configured-peer supervisor runs: for every
    /// `configure_peer`d (required) peer it ensures a direct point-to-point
    /// connection (dials only when down, no-op when already connected) and
    /// surfaces a liveness signal. Point-to-point only — no gossip, no
    /// broadcast. Defaults to 1s.
    pub peer_supervisor_interval: Duration,
    /// Maximum configured-peer steps (and so TCP/TLS dials) in flight at once
    /// within one supervisor sweep. A sweep over more peers than this runs
    /// them in waves, so a large peer set cannot start a simultaneous
    /// handshake burst. Values below 1 are treated as 1. Defaults to 16.
    pub peer_sweep_dial_concurrency: usize,
    /// How long the higher-NodeId (preferred-inbound) side of a
    /// duplicate-connection tie-break waits for the peer's inbound dial before
    /// falling back to dialing outbound itself. Decoupled from
    /// `connection_timeout` on purpose: bound this to a small value (default
    /// 500ms) so the supervisor's bounded per-attempt budget can still reach
    /// the fallback dial in a single tick. See
    /// `DEFAULT_PREFERRED_INBOUND_WAIT_MS`.
    pub preferred_inbound_wait: Duration,
    /// Maximum number of deltas to keep in history
    pub max_delta_history: usize,
    /// Force full sync after this many delta exchanges
    pub full_sync_interval: u64,
    /// Number of pooled connections above which a new inbound peer is refused
    /// (unless it is configured or allowlisted) and a new outbound dial first
    /// retires a dead or superseded connection. Live sessions are never closed
    /// to make room, so outbound dials can exceed it.
    pub max_pooled_connections: usize,
    /// How often to run vector clock garbage collection
    pub vector_clock_gc_frequency: Duration,
    /// How long to retain node entries in vector clocks after last seen
    pub vector_clock_retention_period: Duration,
    /// Maximum number of entries in a vector clock before compaction
    pub max_vector_clock_size: usize,
    /// Threshold for small clusters
    pub small_cluster_threshold: usize,
    /// Enable immediate propagation for urgent changes
    pub immediate_propagation_enabled: bool,
    /// Gossip fanout multiplier for urgent changes
    pub urgent_gossip_fanout: usize,
    /// Maximum retries for immediate propagation
    pub max_immediate_retries: usize,
    /// Target in-flight ask window per connection (used for queue/pool sizing)
    pub ask_window: usize,
    /// How long to keep disconnected peers before removing them (default: 15 minutes)
    pub dead_peer_timeout: Duration,
    /// Enable peer role-aware NAT reconnect suppression for inbound-only, undialable peers.
    /// This is an internal retry-policy toggle and does not change wire behavior.
    pub nat_role_reconnect_enabled: bool,
    /// TCP keepalive settings for faster idle disconnect detection
    pub tcp_keepalive: Option<TcpKeepaliveConfig>,
    /// Optional domain-specific recovery policy for cached transport sessions.
    pub connection_recovery: ConnectionRecoveryPolicy,
    // =================== Peer Discovery Configuration ===================
    /// NAT-only escape hatch: the address told to peers that cannot reach
    /// this node at its bind address (spec/PEER_ID_REFACTOR.md §1.8).
    ///
    /// Leave `None` for directly routable deployments — the configured mesh
    /// is fully functional without it: peers dial the operator-configured
    /// address, connections are accepted and deduplicated by cryptographic
    /// identity, actors route by owning `peer_id` over those connections,
    /// and receivers repair an owner-sent unusable advertised IP from the
    /// verified source IP (`resolve_remote_actor_addr`). Setting this to
    /// work around address problems on a routable network masks the real
    /// misconfiguration. If None, uses the listening address.
    pub advertise_address: Option<std::net::SocketAddr>,
    /// Enable automatic peer discovery via gossip (default: false for safe rollout)
    pub enable_peer_discovery: bool,
    /// Maximum number of peers to maintain via discovery (soft cap, default: 100)
    pub max_peers: usize,
    /// Interval between peer list gossip (default: 30s)
    pub peer_gossip_interval: Option<Duration>,
    /// Maximum number of peers to send peer list gossip to (default: 3)
    pub max_peer_gossip_targets: usize,
    /// Allow discovery of private IP addresses (default: true)
    pub allow_private_discovery: bool,
    /// Allow discovery of loopback addresses (default: false)
    pub allow_loopback_discovery: bool,
    /// Allow discovery of link-local addresses (default: false)
    pub allow_link_local_discovery: bool,
    /// Time-to-live for failed peers before eviction (default: 6 hours)
    pub fail_ttl: Duration,
    /// Time-to-live for pending peers before eviction (default: 1 hour)
    pub pending_ttl: Duration,
    /// Time-to-live for stale peers before eviction (default: 24 hours)
    pub stale_ttl: Duration,
    /// Maximum capacity for known_peers LRU cache (default: 10_000)
    pub known_peers_capacity: usize,
    /// Number of connected peers required before recording mesh_formation_time_ms
    /// Set to 0 to disable metric tracking.
    pub mesh_formation_target: usize,
    /// DNS name to advertise in gossip (e.g., "data-feeder.default.svc.cluster.local:9000")
    /// When set, this DNS name is included in gossip messages so peers can re-resolve
    /// the address if the underlying IP changes (e.g., Kubernetes pod restarts)
    pub advertise_dns: Option<String>,
    /// Retention horizon used for dynamic peer-liveness side-table entries.
    ///
    /// Kept under its existing public name for configuration compatibility.
    /// Registry gossip does not use this value to decide whether a peer is
    /// alive: periodic gossip is fire-and-forget and therefore has no response
    /// deadline. Transport EOF/socket errors own connection-instance teardown;
    /// the actor framework's SWIM layer owns application-level Ping/Ack/PingReq,
    /// suspicion, and Dead verdicts.
    ///
    /// Default: 10 s.
    pub peer_liveness_window: Duration,
    /// Maximum number of inbound connections allowed to be in the
    /// post-accept/pre-identified handshake stage simultaneously. Caps half-open
    /// inbound tasks so a flood of TCP connects that complete the TLS handshake
    /// but never send a first frame cannot spawn unbounded handshake tasks.
    /// Acquired at accept, released when the handshake task finishes.
    /// Default: 256.
    pub max_inflight_inbound_handshakes: usize,
    /// Minimum time a peer pair must wait before re-attempting an outbound
    /// dial (including the preferred-inbound fallback dial) after either
    /// side's duplicate-connection tie-break evicted a connection for that
    /// peer.
    ///
    /// The tie-break (`should_keep_connection`) is stateless by design: it
    /// re-decides the preferred direction from scratch on every call. Under
    /// restart/reconnect churn this gets re-litigated on every gossip tick
    /// with no memory of the immediately-preceding eviction, so the losing
    /// side (and the preferred-inbound fallback dialer, once its wait times
    /// out) can redial at the tick cadence indefinitely — a self-sustaining
    /// TCP/TLS churn storm with no backoff, distinct from (and not covered
    /// by) `peer_retry_interval`, which only gates redial after an observed
    /// hard socket failure.
    ///
    /// This cooldown is recorded at the moment of every tie-break eviction
    /// (`outbound_tiebreak_evict_wrong_direction`,
    /// `inbound_tiebreak_replace_wrong_direction`,
    /// `inbound_tiebreak_reject_live_duplicate`,
    /// `inbound_tiebreak_reject_non_preferred_inbound`) and gates the next
    /// real TCP dial to that peer, bounding the storm's attempt rate without
    /// changing which side ultimately wins (`should_keep_connection`'s
    /// NodeId ordering is unchanged).
    ///
    /// Default: 250 ms. Set very small (e.g., 20 ms) in tests for
    /// determinism.
    pub tie_break_reconnect_cooldown: Duration,
    /// Opt-in client-only role (default `false`).
    ///
    /// A client-only node only ever makes outbound connections: it never
    /// advertises a dialable address, and it tells every peer (via the Hello
    /// handshake, authenticated by mTLS) that it must never be dialed back.
    /// A peer that learns this refuses to dial, gossip-dial, supervise, or
    /// retry this identity, and never gossips it onward as a dial target.
    /// Messages still flow both ways over the client-initiated session.
    pub client_only: bool,
    /// Opt-in inbound peer allowlist (default `None` = accept any peer that
    /// proves key ownership). When set, a client whose authenticated
    /// [`crate::PeerId`] is not in the set is rejected during the TLS
    /// handshake. Keep a clone to swap the set at runtime.
    pub inbound_peer_allowlist: Option<crate::tls::allowlist::PeerAllowlist>,
}

impl Default for GossipConfig {
    fn default() -> Self {
        // Read gossip interval from environment variable for testing flexibility
        // Example: ICANACT_GOSSIP_INTERVAL_MS=100 for fast testing (100ms)
        //          ICANACT_GOSSIP_INTERVAL_MS=5000 for production (5s default)
        let gossip_interval = if let Ok(ms_str) = std::env::var("ICANACT_GOSSIP_INTERVAL_MS") {
            if let Ok(ms) = ms_str.parse::<u64>() {
                Duration::from_millis(ms)
            } else {
                tracing::warn!(
                    "Invalid ICANACT_GOSSIP_INTERVAL_MS value '{}', using default {}ms",
                    ms_str,
                    DEFAULT_GOSSIP_INTERVAL_SECS * 1000
                );
                Duration::from_secs(DEFAULT_GOSSIP_INTERVAL_SECS)
            }
        } else {
            Duration::from_secs(DEFAULT_GOSSIP_INTERVAL_SECS)
        };

        Self {
            key_pair: None,
            gossip_interval,
            max_gossip_peers: 3,
            // Increase default actor TTL to avoid premature expiry of distributed actor discovery
            // This prevents cases where peers stop discovering actors after a few minutes of idle time.
            // If needed, this can still be overridden by callers providing a custom GossipConfig.
            actor_ttl: Duration::from_secs(86_400),
            cleanup_interval: Duration::from_secs(DEFAULT_CLEANUP_INTERVAL_SECS),
            connection_timeout: Duration::from_secs(10),
            response_timeout: Duration::from_secs(5),
            max_message_size: 10 * 1024 * 1024, // 10MB
            max_known_actors: 100_000,
            max_known_actors_per_peer: 10_000,
            schema_hash: Some(DEFAULT_SCHEMA_HASH),
            max_peer_failures: DEFAULT_MAX_PEER_FAILURES,
            peer_retry_interval: Duration::from_secs(DEFAULT_PEER_RETRY_SECONDS),
            peer_supervisor_interval: Duration::from_secs(DEFAULT_PEER_SUPERVISOR_SECONDS),
            peer_sweep_dial_concurrency: DEFAULT_PEER_SWEEP_DIAL_CONCURRENCY,
            preferred_inbound_wait: Duration::from_millis(DEFAULT_PREFERRED_INBOUND_WAIT_MS),
            max_delta_history: 100,
            full_sync_interval: 50,      // Force full sync every 50 deltas
            max_pooled_connections: 128, // Room for `max_peers` plus some clients
            vector_clock_gc_frequency: Duration::from_secs(300), // 5 minutes
            vector_clock_retention_period: Duration::from_secs(7200), // 2 hours (was 1 hour)
            max_vector_clock_size: 1000, // Compact after 1000 entries
            small_cluster_threshold: DEFAULT_SMALL_CLUSTER_THRESHOLD,
            immediate_propagation_enabled: true,
            urgent_gossip_fanout: 5,
            max_immediate_retries: 3,
            ask_window: DEFAULT_ASK_WINDOW,
            dead_peer_timeout: Duration::from_secs(DEFAULT_DEAD_PEER_TIMEOUT_SECS),
            nat_role_reconnect_enabled: DEFAULT_NAT_ROLE_RECONNECT_ENABLED,
            tcp_keepalive: Some(TcpKeepaliveConfig {
                idle: Duration::from_secs(DEFAULT_TCP_KEEPALIVE_IDLE_SECS),
                interval: Duration::from_secs(DEFAULT_TCP_KEEPALIVE_INTERVAL_SECS),
                retries: Some(DEFAULT_TCP_KEEPALIVE_RETRIES),
            }),
            connection_recovery: ConnectionRecoveryPolicy::default(),
            // Peer discovery defaults
            advertise_address: None,
            enable_peer_discovery: false, // Safe rollout: disabled by default
            max_peers: 100,
            peer_gossip_interval: Some(Duration::from_secs(5)),
            max_peer_gossip_targets: 3,
            allow_private_discovery: true,
            allow_loopback_discovery: false,
            allow_link_local_discovery: false,
            fail_ttl: Duration::from_secs(6 * 60 * 60), // 6 hours
            pending_ttl: Duration::from_secs(60 * 60),  // 1 hour
            stale_ttl: Duration::from_secs(24 * 60 * 60), // 24 hours
            known_peers_capacity: 10_000,
            mesh_formation_target: 2,
            // Read advertise_dns from environment for Kubernetes-style deployments
            // Example: ICANACT_ADVERTISE_DNS=data-feeder.default.svc.cluster.local:9400
            advertise_dns: std::env::var("ICANACT_ADVERTISE_DNS").ok(),
            peer_liveness_window: Duration::from_secs(10),
            max_inflight_inbound_handshakes: DEFAULT_MAX_INFLIGHT_INBOUND_HANDSHAKES,
            tie_break_reconnect_cooldown: Duration::from_millis(
                DEFAULT_TIE_BREAK_RECONNECT_COOLDOWN_MS,
            ),
            client_only: false,
            inbound_peer_allowlist: None,
        }
    }
}

impl GossipConfig {
    /// Enforce runtime invariants on a consumer-supplied config, clamping
    /// unsafe values to safe ones with a warning rather than silently honoring
    /// them. Called once when the config enters the registry; never on the hot
    /// path.
    ///
    /// # Errors
    ///
    /// Returns [`crate::GossipError::InvalidConfig`] when the TLS identity
    /// key is missing.
    pub fn validate_and_normalize(&mut self) -> crate::Result<()> {
        if self.key_pair.is_none() {
            return Err(crate::GossipError::InvalidConfig(
                "GossipConfig.key_pair is required for TLS-only mode".to_owned(),
            ));
        }
        if self.max_message_size > crate::framing::CONTROL_BODY_LEN_MASK as usize {
            return Err(crate::GossipError::InvalidConfig(format!(
                "max_message_size={} exceeds V5 27-bit frame body limit {}",
                self.max_message_size,
                crate::framing::CONTROL_BODY_LEN_MASK,
            )));
        }

        for (name, period) in [
            ("gossip_interval", Some(self.gossip_interval)),
            ("cleanup_interval", Some(self.cleanup_interval)),
            (
                "vector_clock_gc_frequency",
                Some(self.vector_clock_gc_frequency),
            ),
            (
                "peer_supervisor_interval",
                Some(self.peer_supervisor_interval),
            ),
            ("peer_gossip_interval", self.peer_gossip_interval),
        ] {
            if period.is_some_and(|value| value.is_zero()) {
                return Err(crate::GossipError::InvalidConfig(format!(
                    "{name} must be nonzero"
                )));
            }
        }
        self.normalize();
        Ok(())
    }

    /// Clamp timing invariants that do not depend on transport-injected
    /// identity. Builders may call this while assembling a partial config;
    /// registry construction still uses [`Self::validate_and_normalize`].
    pub fn normalize(&mut self) {
        // Keep the preferred-inbound wait strictly under the supervisor's
        // per-attempt budget so a single supervisor tick can wait out the
        // preferred-inbound window AND still complete the fallback dial. If the
        // wait were >= the budget, the supervisor would cancel it every tick and
        // the higher-NodeId side would never reach the fallback dial — the SWIM
        // Dead-verdict reconnect amplifier. Cap at 2/3 of the budget, leaving
        // the remaining third for the fallback TCP+TLS dial within the same
        // tick.
        let supervisor_budget = self
            .connection_timeout
            .min(Duration::from_millis(SUPERVISOR_PER_ATTEMPT_BUDGET_MS));
        let wait_cap = (supervisor_budget * 2) / 3;
        if self.preferred_inbound_wait > wait_cap {
            tracing::warn!(
                preferred_inbound_wait_ms = self.preferred_inbound_wait.as_millis(),
                supervisor_budget_ms = supervisor_budget.as_millis(),
                clamped_to_ms = wait_cap.as_millis(),
                "preferred_inbound_wait >= 2/3 of the supervisor per-attempt \
budget; clamping down so the higher-NodeId side can reach the fallback dial \
within one supervisor tick (avoids the Dead-verdict reconnect stall)"
            );
            self.preferred_inbound_wait = wait_cap;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_config() -> GossipConfig {
        GossipConfig {
            key_pair: Some(crate::KeyPair::new_for_testing("config-validation")),
            ..GossipConfig::default()
        }
    }

    #[test]
    fn validate_and_normalize_rejects_missing_identity_key() {
        let mut config = GossipConfig::default();
        let error = config
            .validate_and_normalize()
            .expect_err("TLS-only gossip requires an identity key");
        assert!(matches!(
            error,
            crate::GossipError::InvalidConfig(message)
                if message.contains("key_pair")
        ));
    }

    #[test]
    fn validate_and_normalize_rejects_a_message_larger_than_v5_control_can_encode() {
        let mut config = GossipConfig::default();
        config.key_pair = Some(crate::KeyPair::generate());
        config.max_message_size = crate::framing::CONTROL_BODY_LEN_MASK as usize + 1;
        assert!(matches!(
            config.validate_and_normalize(),
            Err(crate::GossipError::InvalidConfig(message)) if message.contains("27-bit")
        ));
    }

    #[test]
    fn test_default_config() {
        let config = GossipConfig::default();

        assert_eq!(config.gossip_interval, Duration::from_secs(5));
        assert_eq!(config.max_gossip_peers, 3);
        assert_eq!(config.actor_ttl, Duration::from_secs(86_400)); // 24 hours
        assert_eq!(config.cleanup_interval, Duration::from_secs(60));
        assert_eq!(config.connection_timeout, Duration::from_secs(10));
        assert_eq!(config.response_timeout, Duration::from_secs(5));
        assert_eq!(config.max_message_size, 10 * 1024 * 1024);
        assert_eq!(config.max_known_actors, 100_000);
        assert_eq!(config.max_known_actors_per_peer, 10_000);
        assert_eq!(config.schema_hash, Some(DEFAULT_SCHEMA_HASH));
        assert_eq!(config.max_peer_failures, 2);
        assert_eq!(
            config.peer_retry_interval,
            Duration::from_secs(DEFAULT_PEER_RETRY_SECONDS)
        );
        assert_eq!(config.max_delta_history, 100);
        assert_eq!(config.full_sync_interval, 50);
        assert!(
            config.max_pooled_connections > config.max_peers,
            "a full mesh of `max_peers` must leave room for inbound peers"
        );
        assert_eq!(config.vector_clock_gc_frequency, Duration::from_secs(300));
        assert_eq!(
            config.vector_clock_retention_period,
            Duration::from_secs(7200)
        );
        assert_eq!(config.small_cluster_threshold, 5);
        assert!(config.immediate_propagation_enabled);
        assert_eq!(config.urgent_gossip_fanout, 5);
        assert_eq!(config.max_immediate_retries, 3);
        assert_eq!(config.ask_window, DEFAULT_ASK_WINDOW);
        assert_eq!(config.dead_peer_timeout, Duration::from_secs(900));
        assert!(!config.nat_role_reconnect_enabled);
        assert_eq!(
            config.tcp_keepalive.as_ref().and_then(|ka| ka.retries),
            Some(DEFAULT_TCP_KEEPALIVE_RETRIES)
        );
        assert_eq!(
            config.connection_recovery,
            ConnectionRecoveryPolicy::default()
        );
        // Peer discovery defaults
        assert!(config.advertise_address.is_none());
        assert!(!config.enable_peer_discovery); // Disabled by default for safe rollout
        assert_eq!(config.max_peers, 100);
        assert_eq!(config.peer_gossip_interval, Some(Duration::from_secs(5)));
        assert_eq!(config.max_peer_gossip_targets, 3);
        assert!(config.allow_private_discovery);
        assert!(!config.allow_loopback_discovery);
        assert!(!config.allow_link_local_discovery);
        assert_eq!(config.peer_liveness_window, Duration::from_secs(10));
        assert_eq!(config.fail_ttl, Duration::from_secs(6 * 60 * 60));
        assert_eq!(config.pending_ttl, Duration::from_secs(60 * 60));
        assert_eq!(config.stale_ttl, Duration::from_secs(24 * 60 * 60));
        assert_eq!(config.known_peers_capacity, 10_000);
        assert_eq!(config.mesh_formation_target, 2);
    }

    #[test]
    fn validate_and_normalize_preserves_peer_liveness_retention_horizon() {
        let mut config = valid_config();
        config.gossip_interval = Duration::from_secs(30);
        config.peer_gossip_interval = None;
        config.peer_liveness_window = Duration::from_millis(250);

        config.validate_and_normalize().expect("valid config");

        assert_eq!(
            config.peer_liveness_window,
            Duration::from_millis(250),
            "registry gossip has no response deadline to normalize against; this \
             value is only a side-table retention horizon"
        );
    }

    #[test]
    fn default_preferred_inbound_wait_is_under_supervisor_budget() {
        // The invariant that defuses the SWIM Dead-verdict reconnect amplifier:
        // a single supervisor tick (budget = min(connection_timeout, 900ms))
        // must be able to wait out the preferred-inbound window AND still reach
        // the fallback dial. If this ever fails, the higher-NodeId side stalls
        // for the full connection_timeout on every supervisor-driven reconnect.
        let config = GossipConfig::default();
        let supervisor_budget = config
            .connection_timeout
            .min(Duration::from_millis(SUPERVISOR_PER_ATTEMPT_BUDGET_MS));
        assert!(
            config.preferred_inbound_wait < supervisor_budget,
            "default preferred_inbound_wait {}ms must stay under the supervisor \
             per-attempt budget {}ms",
            config.preferred_inbound_wait.as_millis(),
            supervisor_budget.as_millis(),
        );
    }

    #[test]
    fn validate_and_normalize_clamps_oversized_preferred_inbound_wait() {
        let mut config = valid_config();
        // A consumer sets the wait above the supervisor budget — this would
        // re-introduce the amplifier.
        config.preferred_inbound_wait = Duration::from_secs(10);

        config.validate_and_normalize().expect("valid config");

        let supervisor_budget = config
            .connection_timeout
            .min(Duration::from_millis(SUPERVISOR_PER_ATTEMPT_BUDGET_MS));
        assert!(
            config.preferred_inbound_wait < supervisor_budget,
            "oversized preferred_inbound_wait must be clamped under the \
             supervisor budget, got {}ms vs budget {}ms",
            config.preferred_inbound_wait.as_millis(),
            supervisor_budget.as_millis(),
        );
    }

    #[test]
    fn validate_and_normalize_tightens_wait_when_connection_timeout_is_small() {
        let mut config = valid_config();
        // Small connection_timeout shrinks the supervisor budget below the
        // default wait; the wait must follow it down.
        config.connection_timeout = Duration::from_millis(300);

        config.validate_and_normalize().expect("valid config");

        assert!(
            config.preferred_inbound_wait < config.connection_timeout,
            "with a 300ms connection_timeout the wait ({}ms) must be clamped \
             under it",
            config.preferred_inbound_wait.as_millis(),
        );
    }

    #[test]
    fn test_config_clone() {
        let config = GossipConfig::default();
        let cloned = config.clone();

        assert_eq!(config.gossip_interval, cloned.gossip_interval);
        assert_eq!(config.max_gossip_peers, cloned.max_gossip_peers);
        assert_eq!(config.dead_peer_timeout, cloned.dead_peer_timeout);
    }

    #[test]
    fn test_aggressive_connection_recovery_policy() {
        let policy = ConnectionRecoveryPolicy::aggressive_ask_timeout_recovery();

        assert!(policy.evict_peer_on_ask_timeout);
        assert!(policy.evict_peer_on_ask_cancel);
        assert!(policy.retry_actor_ask_once_after_timeout);
    }

    #[test]
    fn test_config_debug() {
        let config = GossipConfig::default();
        let debug_str = format!("{:?}", config);

        assert!(debug_str.contains("GossipConfig"));
        assert!(debug_str.contains("gossip_interval"));
        assert!(debug_str.contains("max_gossip_peers"));
    }

    #[test]
    fn test_custom_config() {
        let config = GossipConfig {
            gossip_interval: Duration::from_secs(10),
            max_gossip_peers: 5,
            peer_retry_interval: Duration::from_secs(2),
            ..Default::default()
        };

        assert_eq!(config.gossip_interval, Duration::from_secs(10));
        assert_eq!(config.max_gossip_peers, 5);
        assert_eq!(config.peer_retry_interval, Duration::from_secs(2));
        // Other fields should have default values
        assert_eq!(config.actor_ttl, Duration::from_secs(86_400)); // 24 hours
    }

    #[test]
    fn test_peer_retry_constant() {
        assert_eq!(DEFAULT_PEER_RETRY_SECONDS, 5);
    }
}
