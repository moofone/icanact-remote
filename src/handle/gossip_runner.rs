#[cfg(test)]
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::{sync::Arc, time::Duration};

use tokio::time::{Instant, interval};
use tracing::{debug, error, info, instrument, warn};

use super::next_gossip_deadline;
use crate::{
    Result,
    registry::{GossipRegistry, GossipResult, GossipTask},
};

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
pub(super) fn request_gossip(registry: &Arc<GossipRegistry>, kind: u8) {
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
pub(super) static TIMER_TEST_HOOKS: std::sync::LazyLock<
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

pub(super) async fn start_gossip_timer(registry: Arc<GossipRegistry>) {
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
pub(super) fn gossip_send_outcome_to_result(
    outcome: Result<()>,
) -> Result<Option<crate::registry::RegistryMessage>> {
    outcome.map(|_| None)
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
