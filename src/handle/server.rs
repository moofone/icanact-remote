use std::sync::atomic::{AtomicBool, Ordering};
use std::{net::SocketAddr, sync::Arc, time::Duration};

use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
};
use tracing::{debug, error, info, instrument, warn};

use crate::{GossipError, Result, registry::GossipRegistry};

/// Lifecycle of the inbound accept loop and the setup tasks it owns.
///
/// Phases only advance. `Draining` stops accepting but leaves accepted
/// connections running so the registry's orderly close can finish them;
/// `Closing` cancels and joins whatever is still owned.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum ServerPhase {
    Accepting,
    Draining,
    Closing,
}

/// Owner side of the accept-loop lifecycle, held only by `GossipRegistryHandle`.
///
/// The handle is the sole owner of the phase sender: the accept loop gets only
/// the receiver and the task gauge, so if the handle is gone the loop observes
/// the closed channel and treats it as `Closing`.
pub(super) struct ServerControl {
    phase: watch::Sender<ServerPhase>,
    /// Accepted-connection tasks currently owned by the accept loop
    /// (running or finished-but-unreaped). Written by the loop, read by tests.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) tracked_setup_tasks: Arc<std::sync::atomic::AtomicUsize>,
}

/// Accept-loop side of [`ServerControl`].
pub(super) struct AcceptLoopControl {
    phase: watch::Receiver<ServerPhase>,
    tracked_setup_tasks: Arc<std::sync::atomic::AtomicUsize>,
}

impl ServerControl {
    pub(super) fn new() -> (Self, AcceptLoopControl) {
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
    pub(super) fn advance(&self, to: ServerPhase) {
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
pub(super) fn bind_with_backoff_impl(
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
pub(super) async fn start_gossip_server_with_listener<S, Fut>(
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
                            phase = ServerPhase::Closing;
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
