/// Maximum streaming bytes offered before the connection owner returns to its
/// read side. Ordinary tell/ask commands never use this slice machinery.
const STREAM_WRITE_SLICE_BYTES: usize = 64 * 1024;

/// Every resumable source is admitted through one of the bounded owners below:
/// reply slots cap leased responses and the local response queue caps queued
/// response commands. Shared queue commands do not yield at frame boundaries.
/// The sum is therefore the maximum number of commands that can be retained
/// in the resumed rotation; a yielded command must never fall back to
/// `pending_stream_cmd`, whose fast path would bypass rotation.
const RESUMABLE_STREAM_COMMAND_CAP: usize =
    crate::connection_pool::reply_slots::REPLY_SLOT_CAP + STREAMING_RESPONSE_QUEUE_COMMAND_CAP;

/// Invariant: a connection must never end up with both directions unable to
/// read because both are unable to write.
///
/// The IO task owns one socket's read and write sides sequentially on one
/// task: each turn writes at most one bounded slice, then reads. A slice
/// write is a single `poll_write` -- per the `AsyncWrite` contract it either
/// completes having written some bytes, or returns `Pending` having written
/// none -- so it is always safe to bound and retry from the same offset. If
/// it were left as a plain, unbounded `.await` instead, a peer that has
/// stopped draining its receive window parks this task inside that await
/// with no way to return to its own read loop. Both peers running the same
/// logic then deadlock symmetrically: neither drains its socket, so neither
/// peer's advertised TCP window ever reopens, so neither blocked write can
/// ever complete -- a purely application-level circular wait despite both
/// sockets being perfectly healthy at the transport level.
///
/// `STREAM_WRITE_SLICE_TIMEOUT` bounds each attempt so this task always
/// returns to its read loop on a fixed cadence regardless of how long the
/// peer takes to drain. That alone breaks the deadlock: draining our own
/// socket reopens our advertised window, which is exactly the progress the
/// peer's own blocked write is waiting on, and vice versa -- ordinary TCP
/// flow control does the rest. `STREAM_WRITE_STUCK_TEARDOWN` is the backstop
/// for when draining never lets it through anyway (the peer is truly gone,
/// not merely slow): once a slice has made zero progress for that long, the
/// IO task gives up on the connection instead of retrying forever.
///
/// Both constants are reused by `write_ask_nack_header_bounded` for the same
/// "how long before we give up on this one write attempt" question, applied
/// to a queued ask-backpressure NACK instead of a streaming response slice:
/// a NACK write that parks indefinitely on a peer that has stopped draining
/// would park this task's read side right along with it, the same shape of
/// deadlock this constant exists to close for the streaming slice writer.
/// `STREAM_WRITE_STUCK_TEARDOWN` there is only reached once the NACK write
/// has already committed some bytes to the wire (so it can no longer be
/// abandoned without corrupting every later frame on the connection) and
/// then stalls; a NACK that has not yet written anything is simply
/// abandoned instead -- best-effort, not a delivery guarantee, unlike a
/// streaming response frame.
///
/// A bounded write alone is not sufficient: the read loop below also used to
/// refuse to attempt a read at all once `local_streaming_queue.is_full()`
/// (more than ~`MAX_STREAM_SIZE` retained), regardless of whether the next
/// frame needed streaming-queue capacity. Two peers that each independently
/// accumulate that much retained backlog -- a bidirectional large-ask storm,
/// exactly the scenario this constant exists for -- would stop reading each
/// other entirely, and a write that keeps retrying into a socket nobody is
/// draining never resolves either. That pre-check is removed: reading (and
/// so draining the peer) no longer depends on `is_full` at all. See the
/// comment at the read loop's `while` condition in `io_task`.
///
/// Reading is not the same as dispatching. An `ActorAsk`'s handler runs
/// before its response size -- and so whether it will need streaming
/// admission -- is known, so unconditional dispatch would compute a response
/// this connection cannot currently retain and then discard it
/// (`can_admit_response` -> `WouldBlock`, the drop documented at
/// `queue_streaming_response_bytes`/`_pooled`). `actor_ask_correlation_id`
/// combined with the same `is_full` check gates dispatch specifically (not
/// the read) at each of `io_task`'s three call sites: an ask's frame is still
/// read off the wire either way, but once the queue has no room its handler
/// never runs -- the peer gets an immediate `AskNackReason::Backpressure`
/// NACK instead, rather than being left to time out or having a computed
/// answer discarded after the fact. Tells, control frames, and every other
/// message keep dispatching unconditionally -- that is what actually lets
/// the queue drain.
///
/// Inline response batches have their own ~8MB budget (`RESPONSE_BATCH_BYTE_CAP`).
/// Parking a batch into `PendingOrdinaryWrite` keeps that charge; ask dispatch
/// is NACKed (`AskNackReason::Backpressure`) once parked bytes plus the batch
/// reach the cap, including while an ordinary frame owns the wire. Tells and
/// control frames keep being read. A partial *streaming* frame together with
/// batches already at cap still stops the read loop, because those batches
/// cannot be flushed mid-frame without corrupting wire framing. If the peer is
/// truly not draining, write retries continue until `STREAM_WRITE_STUCK_TEARDOWN`
/// tears the connection down. That is a bounded resolution (<= 30s).
///
/// **Every `.await` that can block on this transport needs one of the two
/// bounds above (or an equivalent), not just the streaming-slice write this
/// invariant was first written for.** `bounded_stream_flush` closes the same
/// hole for the automatic, non-`StreamingCommand::Flush` flushes below (an
/// ask-latency fast path, a throughput-threshold checkpoint, an
/// immediate-payload flush, an idle-branch drain): each used to be a plain
/// `stream.flush().await`, unbounded, reachable after any ordinary write --
/// the same deadlock shape this invariant closes for a stuck write, just
/// through a caller `write_streaming_command_slice`'s own bounded flush
/// never covered. It shares `STREAM_WRITE_SLICE_TIMEOUT` and
/// `STREAM_FLUSH_STUCK_TEARDOWN` (not `STREAM_WRITE_STUCK_TEARDOWN` --
/// `poll_flush`'s `Pending` carries none of `poll_write`'s "zero bytes"
/// guarantee, see that constant's own doc comment) with the explicit
/// `StreamingCommand::Flush` path, since only one flush-shaped attempt on
/// this transport is ever outstanding at a time.
///
/// Ordinary response batches use resumable pending writes. Keep those writes
/// ahead of later frames and preserve offsets across bounded attempts;
/// cancellation of a write-all loop would corrupt subsequent framing.
const STREAM_WRITE_SLICE_TIMEOUT: Duration = Duration::from_millis(250);

/// Log the end of the read side. A peer close between frames (TLS
/// `close_notify`) is expected and marks the exit orderly; everything else
/// (truncation, TLS errors, protocol violations) stays a warning.
fn log_read_exit(error: &GossipError, orderly_exit: &AtomicBool, peer: SocketAddr) {
    if is_orderly_peer_close(error) {
        orderly_exit.store(true, Ordering::Release);
        debug!(%peer, "peer closed the connection cleanly between frames");
    } else {
        warn!(%peer, error = %error, "IO task read error");
    }
}

/// A started streaming frame or any parked ordinary write may be partially on
/// the wire; the stream must then be dropped abruptly, never closed cleanly.
fn partial_frame_possible(
    pending_ordinary_write: &Option<PendingOrdinaryWrite>,
    pending_stream_cmd: &Option<PendingStreamingCommand>,
) -> bool {
    pending_ordinary_write.is_some()
        || pending_stream_cmd
            .as_ref()
            .is_some_and(|pending| pending.offset > 0)
}

/// Handle the end of the read side. After the peer's `close_notify` between
/// frames, reply with our own bounded `close_notify` (TLS half-close
/// reciprocity) unless a frame may be partially written; any other read error
/// is only logged and the stream is dropped abruptly.
async fn finish_after_read_exit<S>(
    stream: &mut S,
    error: &GossipError,
    orderly_exit: &AtomicBool,
    peer: SocketAddr,
    partial_frame_possible: bool,
) where
    S: AsyncWrite + Unpin,
{
    log_read_exit(error, orderly_exit, peer);
    if is_orderly_peer_close(error) && !partial_frame_possible {
        close_stream_gracefully(stream).await;
    }
}

/// Upper bound on the graceful TLS close performed when the IO task is asked to
/// shut down at a frame boundary: it covers flushing already-written bytes and
/// emitting the `close_notify` alert. The peer's reciprocal alert is never
/// awaited, so a non-reading or half-open peer costs at most this long.
pub(crate) const GRACEFUL_CLOSE_TIMEOUT: Duration = Duration::from_millis(1000);

/// Flush and shut down the write half (for TLS: emit `close_notify`), bounded
/// by [`GRACEFUL_CLOSE_TIMEOUT`]. Returns whether the close completed.
///
/// Only call this when no frame is partially written: the bound can cancel the
/// shutdown mid-flight, after which the stream must be dropped, never reused.
pub(crate) async fn close_stream_gracefully<S>(stream: &mut S) -> bool
where
    S: AsyncWrite + Unpin,
{
    match tokio::time::timeout(GRACEFUL_CLOSE_TIMEOUT, stream.shutdown()).await {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            debug!(%error, "graceful close failed; dropping the stream");
            false
        }
        Err(_elapsed) => {
            warn!(
                timeout = ?GRACEFUL_CLOSE_TIMEOUT,
                "graceful close timed out (peer not reading?); dropping the stream"
            );
            false
        }
    }
}

/// See `STREAM_WRITE_SLICE_TIMEOUT`.
const STREAM_WRITE_STUCK_TEARDOWN: Duration = Duration::from_secs(30);

/// `StreamingCommand::Flush`'s own stuck-teardown budget, tracked on its own
/// wedge clock independently of `STREAM_WRITE_STUCK_TEARDOWN` (see
/// `record_slice_attempt`). Sharing a clock and a budget with the other
/// `StreamingCommand` variants is wrong for `Flush`, not just imprecise:
///
/// - `AsyncWrite::poll_write` guarantees a `Pending` result wrote zero bytes,
///   which is exactly what lets a `STREAM_WRITE_SLICE_TIMEOUT` miss stand in
///   for "this attempt made zero progress" for every other variant (see
///   `write_vectored_once`). `AsyncWrite::poll_flush` carries no equivalent
///   guarantee: a real implementation (buffered writers, TLS) commonly drains
///   part of its internal buffer through the underlying transport and *then*
///   returns `Pending` because more is still queued. Folding that into the
///   same "zero progress" bucket as a genuinely wedged `poll_write` is simply
///   the wrong reading of the contract, not a conservative one.
/// - Buffered/TLS `poll_write` calls typically return `Ready` as soon as the
///   bytes are copied into the writer's own buffer, well before they have
///   necessarily reached the peer. The real "wait for a slow socket to
///   actually drain" time `STREAM_WRITE_STUCK_TEARDOWN` is calibrated to
///   bound is therefore, for a large buffered backlog, mostly *not* spent
///   inside any single write slice at all -- it lands on the `Flush` that
///   follows once every write has already reported `complete`. A `Flush`
///   finishing a large backlog over a slow-but-healthy link is
///   disproportionately likely to need longer than any one write ever does,
///   purely because it is left holding that concentrated wait, not because
///   anything is actually wrong with the connection.
///
/// Set well above `STREAM_WRITE_STUCK_TEARDOWN` accordingly, trading a slower
/// worst-case detection of a `Flush` stuck on a genuinely dead peer for not
/// tearing down a connection that is still visibly draining, just slowly.
const STREAM_FLUSH_STUCK_TEARDOWN: Duration = Duration::from_secs(120);

/// Outcome of one bounded streaming slice attempt (write or flush) that did
/// not complete within `STREAM_WRITE_SLICE_TIMEOUT`, or that did.
#[derive(Debug, PartialEq, Eq)]
enum SliceAttemptOutcome {
    /// Retry next turn: either the attempt completed/made progress, or it
    /// timed out but has not yet been wedged long enough to give up.
    Continue,
    /// Timed out with zero confirmed progress for at least the applicable
    /// teardown budget; the caller should tear the connection down.
    TearDown { stuck_for: Duration },
}

/// Update the write/flush wedge clocks for one slice attempt's result and
/// decide whether the applicable kind-specific teardown budget has now
/// elapsed. `Flush` and every other `StreamingCommand` variant are tracked on
/// independent clocks against independent budgets (`STREAM_FLUSH_STUCK_TEARDOWN`
/// vs. `STREAM_WRITE_STUCK_TEARDOWN`) -- see the doc comment on the former for
/// why conflating them is a correctness bug, not just imprecise accounting.
///
/// Takes `now` as an explicit parameter (never calls `Instant::now()` itself)
/// so this is unit-testable against fabricated instants instead of requiring
/// callers to wait out the real multi-second/minute budgets end to end.
fn record_slice_attempt(
    command_is_flush: bool,
    attempt_completed: bool,
    now: Instant,
    write_wedged_since: &mut Option<Instant>,
    flush_wedged_since: &mut Option<Instant>,
) -> SliceAttemptOutcome {
    let (wedged_since, teardown_budget) = if command_is_flush {
        (flush_wedged_since, STREAM_FLUSH_STUCK_TEARDOWN)
    } else {
        (write_wedged_since, STREAM_WRITE_STUCK_TEARDOWN)
    };
    if attempt_completed {
        *wedged_since = None;
        return SliceAttemptOutcome::Continue;
    }
    let started = *wedged_since.get_or_insert(now);
    let stuck_for = now.saturating_duration_since(started);
    if stuck_for >= teardown_budget {
        SliceAttemptOutcome::TearDown { stuck_for }
    } else {
        SliceAttemptOutcome::Continue
    }
}

/// Outcome of one bounded automatic-flush attempt (see `bounded_stream_flush`).
enum AutoFlushOutcome {
    /// The flush completed: the caller's own "bytes since flush" tracking
    /// can be reset to zero.
    Completed,
    /// The attempt timed out but has not yet been wedged long enough to
    /// give up. The caller must **not** reset its "bytes since flush"
    /// tracking here -- doing so would forget that data is still
    /// unflushed, and nothing would ever retry it.
    StillPending,
    /// Timed out and wedged long enough to give up, or the transport returned
    /// a fatal I/O error; the error has already been logged. The caller must
    /// tear the connection down.
    TearDown,
}

/// Bounded counterpart to a plain `stream.flush().await`, for the automatic
/// flush call sites below that are not part of a `StreamingCommand::Flush`
/// (an ask-latency fast path, a throughput-threshold checkpoint, an
/// idle-branch drain -- see each call site). Those cannot route through
/// `write_streaming_command_slice`'s own bounded call directly, since there
/// is no `PendingStreamingCommand` to attach the flush to, but they share
/// the exact hazard `STREAM_FLUSH_STUCK_TEARDOWN` exists for: on a
/// buffered/TLS transport `poll_flush` can stay `Pending` while still
/// draining the socket, and that `Pending` carries none of `poll_write`'s
/// "zero bytes" guarantee (see the doc comment on `STREAM_FLUSH_STUCK_TEARDOWN`).
/// A plain, unbounded `.await` here parks this task -- and so its own read
/// side -- exactly the shape of deadlock this file's invariant exists to
/// prevent; closing it only for the `StreamingCommand`-queue write/flush
/// path left every other flush call site exposed.
///
/// Shares `stream_flush_wedged_since` (and so `STREAM_FLUSH_STUCK_TEARDOWN`)
/// with the explicit `StreamingCommand::Flush` path rather than tracking a
/// separate clock: only one flush-shaped attempt on this transport is ever
/// outstanding at a time (every call site below runs only while
/// `pending_stream_cmd.is_none()`, the same condition that gates an
/// in-flight `StreamingCommand::Flush`), so one shared clock is exactly
/// "how long has flushing this transport been stuck", regardless of which
/// call site is nominally driving the retry from turn to turn.
///
/// A flush I/O error is fatal (`AutoFlushOutcome::TearDown`): resetting the
/// wedge clock or marking bytes flushed after a broken socket would mask a
/// dead transport.
async fn bounded_stream_flush<S>(
    stream: &mut S,
    stream_write_wedged_since: &mut Option<Instant>,
    stream_flush_wedged_since: &mut Option<Instant>,
) -> AutoFlushOutcome
where
    S: AsyncWrite + Unpin,
{
    match tokio::time::timeout(STREAM_WRITE_SLICE_TIMEOUT, stream.flush()).await {
        Ok(Ok(())) => {
            record_slice_attempt(
                true,
                true,
                Instant::now(),
                stream_write_wedged_since,
                stream_flush_wedged_since,
            );
            AutoFlushOutcome::Completed
        }
        Ok(Err(error)) => {
            error!(
                %error,
                "automatic stream flush failed with I/O error; tearing down connection"
            );
            AutoFlushOutcome::TearDown
        }
        Err(_elapsed) => match record_slice_attempt(
            true,
            false,
            Instant::now(),
            stream_write_wedged_since,
            stream_flush_wedged_since,
        ) {
            SliceAttemptOutcome::TearDown { stuck_for } => {
                error!(
                    ?stuck_for,
                    "automatic stream flush made no progress for too long; tearing down connection"
                );
                AutoFlushOutcome::TearDown
            }
            SliceAttemptOutcome::Continue => AutoFlushOutcome::StillPending,
        },
    }
}

/// Perform at most one socket write for a streaming slice. A short write is
/// returned to the caller, which retains the command offset for the next turn;
/// this avoids awaiting the remainder of a large frame while the peer's read
/// side is constrained.
async fn write_vectored_once<S>(
    stream: &mut S,
    slices: &[std::io::IoSlice<'_>],
) -> std::io::Result<usize>
where
    S: AsyncWrite + Unpin,
{
    let Some(first) = slices.iter().find(|slice| !slice.is_empty()) else {
        return Ok(0);
    };
    let result = if stream.is_write_vectored() {
        stream.write_vectored(slices).await
    } else {
        std::future::poll_fn(|cx| Pin::new(&mut *stream).poll_write(cx, first.as_ref())).await
    }?;
    if result == 0 {
        return Err(std::io::Error::new(
            std::io::ErrorKind::WriteZero,
            "streaming write made no progress",
        ));
    }
    Ok(result)
}

enum OrdinaryWriteProgress {
    Complete(usize),
    Partial(usize),
    Failed,
}

enum PendingOrdinaryWrite {
    HeaderInline {
        header: [u8; 16],
        header_len: usize,
        payload: bytes::Bytes,
        header_off: usize,
        payload_off: usize,
    },
    HeaderInlineAligned {
        header: [u8; 16],
        header_len: usize,
        payload: crate::AlignedBytes,
        header_off: usize,
        payload_off: usize,
    },
    Chunks {
        chunks: Vec<bytes::Bytes>,
        offset: usize,
    },
    Buf {
        buf: Box<dyn bytes::Buf + Send>,
    },
    /// A 16-byte ask NACK popped from `pending_ask_nacks`. Offset is retained
    /// across owner turns so a partial header is never restarted or interleaved.
    AskNack {
        header: [u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN],
        offset: usize,
    },
}

fn pending_ask_nack_occupancy(pending: &Option<PendingOrdinaryWrite>) -> usize {
    usize::from(matches!(
        pending,
        Some(PendingOrdinaryWrite::AskNack { .. })
    ))
}

/// Park `batch` as a one-poll `PendingOrdinaryWrite::Chunks` so the IO loop
/// can keep reading while the write makes partial progress. No-ops when the
/// batch is empty or the wire is already owned.
fn park_ask_response_batch(
    pending_ordinary_write: &mut Option<PendingOrdinaryWrite>,
    batch: &mut ResponseBatch,
) -> Result<bool> {
    if batch.is_empty() || pending_ordinary_write.is_some() {
        return Ok(false);
    }
    let chunks = batch.take_wire_chunks()?;
    *pending_ordinary_write = Some(PendingOrdinaryWrite::Chunks { chunks, offset: 0 });
    Ok(true)
}

fn park_ask_response_batch_if_over_byte_cap(
    pending_ordinary_write: &mut Option<PendingOrdinaryWrite>,
    batch: &mut ResponseBatch,
) -> Result<bool> {
    if batch.total_bytes() < RESPONSE_BATCH_BYTE_CAP {
        return Ok(false);
    }
    park_ask_response_batch(pending_ordinary_write, batch)
}

fn pending_ordinary_write_retained_bytes(pending: &Option<PendingOrdinaryWrite>) -> usize {
    match pending {
        None => 0,
        Some(PendingOrdinaryWrite::HeaderInline {
            header_len,
            payload,
            header_off,
            payload_off,
            ..
        }) => header_len
            .saturating_sub(*header_off)
            .saturating_add(payload.len().saturating_sub(*payload_off)),
        Some(PendingOrdinaryWrite::HeaderInlineAligned {
            header_len,
            payload,
            header_off,
            payload_off,
            ..
        }) => header_len
            .saturating_sub(*header_off)
            .saturating_add(payload.len().saturating_sub(*payload_off)),
        Some(PendingOrdinaryWrite::Chunks { chunks, offset }) => chunks
            .iter()
            .map(|chunk| chunk.len())
            .sum::<usize>()
            .saturating_sub(*offset),
        Some(PendingOrdinaryWrite::Buf { buf }) => buf.remaining(),
        Some(PendingOrdinaryWrite::AskNack { header, offset }) => {
            header.len().saturating_sub(*offset)
        }
    }
}

fn inline_response_retained_bytes(
    pending_ordinary_write: &Option<PendingOrdinaryWrite>,
    response_batch: &ResponseBatch,
) -> usize {
    pending_ordinary_write_retained_bytes(pending_ordinary_write)
        .saturating_add(response_batch.total_bytes())
}

/// True when parked ordinary frames plus the response batch already occupy
/// the inline response budget. Ask dispatch must not run another handler:
/// parking a batch into `PendingOrdinaryWrite` zeros the batch counters, and
/// without this sum a non-reading peer can keep filling a fresh batch while
/// the previous one still owns the wire. Callers NACK only after a parked
/// write has already had a turn with no progress; a healthy peer is deferred
/// so the write path can free budget.
fn inline_response_budget_exhausted(
    pending_ordinary_write: &Option<PendingOrdinaryWrite>,
    response_batch: &ResponseBatch,
) -> bool {
    inline_response_retained_bytes(pending_ordinary_write, response_batch)
        >= RESPONSE_BATCH_BYTE_CAP
}

fn advance_header_payload_offset(
    header_len: usize,
    header_off: &mut usize,
    payload_off: &mut usize,
    n: usize,
) {
    if *header_off < header_len {
        let remain = header_len - *header_off;
        if n < remain {
            *header_off += n;
        } else {
            *header_off = header_len;
            *payload_off += n - remain;
        }
    } else {
        *payload_off += n;
    }
}

async fn write_header_payload_once<S>(
    stream: &mut S,
    header: &[u8],
    header_off: &mut usize,
    payload: &[u8],
    payload_off: &mut usize,
    stream_write_wedged_since: &mut Option<Instant>,
    stream_flush_wedged_since: &mut Option<Instant>,
) -> OrdinaryWriteProgress
where
    S: AsyncWrite + Unpin,
{
    let header_len = header.len();
    if *header_off >= header_len && *payload_off >= payload.len() {
        return OrdinaryWriteProgress::Complete(0);
    }
    let h = if *header_off < header_len {
        &header[*header_off..]
    } else {
        &[]
    };
    let p = if *payload_off < payload.len() {
        &payload[*payload_off..]
    } else {
        &[]
    };
    let mut slices = [std::io::IoSlice::new(h), std::io::IoSlice::new(p)];
    let slice_count = if h.is_empty() {
        slices[0] = std::io::IoSlice::new(p);
        1
    } else if p.is_empty() {
        1
    } else {
        2
    };
    match tokio::time::timeout(
        STREAM_WRITE_SLICE_TIMEOUT,
        write_vectored_once(stream, &slices[..slice_count]),
    )
    .await
    {
        Ok(Ok(n)) => {
            record_slice_attempt(
                false,
                true,
                Instant::now(),
                stream_write_wedged_since,
                stream_flush_wedged_since,
            );
            advance_header_payload_offset(header_len, header_off, payload_off, n);
            if *header_off >= header_len && *payload_off >= payload.len() {
                OrdinaryWriteProgress::Complete(n)
            } else {
                OrdinaryWriteProgress::Partial(n)
            }
        }
        Ok(Err(_)) => OrdinaryWriteProgress::Failed,
        Err(_elapsed) => match record_slice_attempt(
            false,
            false,
            Instant::now(),
            stream_write_wedged_since,
            stream_flush_wedged_since,
        ) {
            SliceAttemptOutcome::TearDown { .. } => OrdinaryWriteProgress::Failed,
            SliceAttemptOutcome::Continue => OrdinaryWriteProgress::Partial(0),
        },
    }
}

const CHUNK_WRITE_MAX_IOV: usize = 64;

fn fill_chunk_io_slices<'a>(
    chunks: &'a [bytes::Bytes],
    start_index: usize,
    start_offset: usize,
    storage: &mut [std::io::IoSlice<'a>; CHUNK_WRITE_MAX_IOV],
) -> usize {
    let mut count = 0usize;
    let mut idx = start_index;
    let mut off = start_offset;
    while idx < chunks.len() && count < CHUNK_WRITE_MAX_IOV {
        let slice = &chunks[idx][off..];
        off = 0;
        idx += 1;
        if slice.is_empty() {
            continue;
        }
        storage[count] = std::io::IoSlice::new(slice);
        count += 1;
    }
    count
}

fn skip_written_chunks(chunks: &[bytes::Bytes], mut offset: usize) -> (usize, usize) {
    let mut index = 0usize;
    while index < chunks.len() && offset >= chunks[index].len() {
        offset -= chunks[index].len();
        index += 1;
    }
    (index, offset)
}

async fn write_chunks_once<S>(
    stream: &mut S,
    chunks: &[bytes::Bytes],
    offset: &mut usize,
    stream_write_wedged_since: &mut Option<Instant>,
    stream_flush_wedged_since: &mut Option<Instant>,
) -> OrdinaryWriteProgress
where
    S: AsyncWrite + Unpin,
{
    let total: usize = chunks.iter().map(|chunk| chunk.len()).sum();
    if *offset >= total {
        return OrdinaryWriteProgress::Complete(0);
    }
    let (index, chunk_off) = skip_written_chunks(chunks, *offset);
    if index >= chunks.len() {
        return OrdinaryWriteProgress::Complete(0);
    }
    let mut storage = [std::io::IoSlice::new(&[]); CHUNK_WRITE_MAX_IOV];
    let count = fill_chunk_io_slices(chunks, index, chunk_off, &mut storage);
    if count == 0 {
        return OrdinaryWriteProgress::Complete(0);
    }
    match tokio::time::timeout(
        STREAM_WRITE_SLICE_TIMEOUT,
        write_vectored_once(stream, &storage[..count]),
    )
    .await
    {
        Ok(Ok(n)) => {
            record_slice_attempt(
                false,
                true,
                Instant::now(),
                stream_write_wedged_since,
                stream_flush_wedged_since,
            );
            *offset += n;
            if *offset >= total {
                OrdinaryWriteProgress::Complete(n)
            } else {
                OrdinaryWriteProgress::Partial(n)
            }
        }
        Ok(Err(_)) => OrdinaryWriteProgress::Failed,
        Err(_elapsed) => match record_slice_attempt(
            false,
            false,
            Instant::now(),
            stream_write_wedged_since,
            stream_flush_wedged_since,
        ) {
            SliceAttemptOutcome::TearDown { .. } => OrdinaryWriteProgress::Failed,
            SliceAttemptOutcome::Continue => OrdinaryWriteProgress::Partial(0),
        },
    }
}

/// One `poll_write`/`poll_write_vectored`. `Pending` keeps the task waker
/// registered so the owner can park instead of spinning.
fn poll_vectored<S>(
    stream: &mut S,
    slices: &[std::io::IoSlice<'_>],
    cx: &mut Context<'_>,
) -> Poll<OrdinaryWriteProgress>
where
    S: AsyncWrite + Unpin,
{
    let Some(first) = slices.iter().find(|slice| !slice.is_empty()) else {
        return Poll::Ready(OrdinaryWriteProgress::Complete(0));
    };
    let poll = if stream.is_write_vectored() {
        Pin::new(&mut *stream).poll_write_vectored(cx, slices)
    } else {
        Pin::new(&mut *stream).poll_write(cx, first.as_ref())
    };
    match poll {
        Poll::Ready(Ok(0)) => Poll::Ready(OrdinaryWriteProgress::Failed),
        Poll::Ready(Ok(n)) => Poll::Ready(OrdinaryWriteProgress::Partial(n)),
        Poll::Ready(Err(_)) => Poll::Ready(OrdinaryWriteProgress::Failed),
        Poll::Pending => Poll::Pending,
    }
}

/// One `poll_write`/`poll_write_vectored` with no wait. `Pending` becomes
/// `Partial(0)` so the IO loop can NACK readable asks instead of sitting in
/// `STREAM_WRITE_SLICE_TIMEOUT` while a non-reading peer's duplex is full.
async fn poll_pending_ordinary_nowait<S>(
    stream: &mut S,
    pending: &mut PendingOrdinaryWrite,
) -> OrdinaryWriteProgress
where
    S: AsyncWrite + Unpin,
{
    std::future::poll_fn(|cx| match poll_pending_ordinary(stream, pending, cx) {
        Poll::Pending => Poll::Ready(OrdinaryWriteProgress::Partial(0)),
        ready => ready,
    })
    .await
}

fn poll_header_payload<S>(
    stream: &mut S,
    header: &[u8],
    header_off: &mut usize,
    payload: &[u8],
    payload_off: &mut usize,
    cx: &mut Context<'_>,
) -> Poll<OrdinaryWriteProgress>
where
    S: AsyncWrite + Unpin,
{
    let header_len = header.len();
    if *header_off >= header_len && *payload_off >= payload.len() {
        return Poll::Ready(OrdinaryWriteProgress::Complete(0));
    }
    let h = if *header_off < header_len {
        &header[*header_off..]
    } else {
        &[]
    };
    let p = if *payload_off < payload.len() {
        &payload[*payload_off..]
    } else {
        &[]
    };
    let mut slices = [std::io::IoSlice::new(h), std::io::IoSlice::new(p)];
    let slice_count = if h.is_empty() {
        slices[0] = std::io::IoSlice::new(p);
        1
    } else if p.is_empty() {
        1
    } else {
        2
    };
    match poll_vectored(stream, &slices[..slice_count], cx) {
        Poll::Pending => Poll::Pending,
        Poll::Ready(OrdinaryWriteProgress::Partial(0)) => {
            Poll::Ready(OrdinaryWriteProgress::Partial(0))
        }
        Poll::Ready(OrdinaryWriteProgress::Partial(n) | OrdinaryWriteProgress::Complete(n)) => {
            advance_header_payload_offset(header_len, header_off, payload_off, n);
            if *header_off >= header_len && *payload_off >= payload.len() {
                Poll::Ready(OrdinaryWriteProgress::Complete(n))
            } else {
                Poll::Ready(OrdinaryWriteProgress::Partial(n))
            }
        }
        Poll::Ready(OrdinaryWriteProgress::Failed) => Poll::Ready(OrdinaryWriteProgress::Failed),
    }
}

fn poll_pending_ordinary<S>(
    stream: &mut S,
    pending: &mut PendingOrdinaryWrite,
    cx: &mut Context<'_>,
) -> Poll<OrdinaryWriteProgress>
where
    S: AsyncWrite + Unpin,
{
    match pending {
        PendingOrdinaryWrite::HeaderInline {
            header,
            header_len,
            payload,
            header_off,
            payload_off,
        } => poll_header_payload(
            stream,
            &header[..*header_len],
            header_off,
            payload.as_ref(),
            payload_off,
            cx,
        ),
        PendingOrdinaryWrite::HeaderInlineAligned {
            header,
            header_len,
            payload,
            header_off,
            payload_off,
        } => poll_header_payload(
            stream,
            &header[..*header_len],
            header_off,
            payload.as_ref(),
            payload_off,
            cx,
        ),
        PendingOrdinaryWrite::Chunks { chunks, offset } => {
            let total: usize = chunks.iter().map(|chunk| chunk.len()).sum();
            if *offset >= total {
                return Poll::Ready(OrdinaryWriteProgress::Complete(0));
            }
            let (index, chunk_off) = skip_written_chunks(chunks, *offset);
            if index >= chunks.len() {
                return Poll::Ready(OrdinaryWriteProgress::Complete(0));
            }
            let mut storage = [std::io::IoSlice::new(&[]); CHUNK_WRITE_MAX_IOV];
            let count = fill_chunk_io_slices(chunks, index, chunk_off, &mut storage);
            if count == 0 {
                return Poll::Ready(OrdinaryWriteProgress::Complete(0));
            }
            match poll_vectored(stream, &storage[..count], cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(OrdinaryWriteProgress::Partial(0)) => {
                    Poll::Ready(OrdinaryWriteProgress::Partial(0))
                }
                Poll::Ready(
                    OrdinaryWriteProgress::Partial(n) | OrdinaryWriteProgress::Complete(n),
                ) => {
                    *offset += n;
                    if *offset >= total {
                        Poll::Ready(OrdinaryWriteProgress::Complete(n))
                    } else {
                        Poll::Ready(OrdinaryWriteProgress::Partial(n))
                    }
                }
                Poll::Ready(OrdinaryWriteProgress::Failed) => {
                    Poll::Ready(OrdinaryWriteProgress::Failed)
                }
            }
        }
        PendingOrdinaryWrite::Buf { buf } => {
            if !buf.has_remaining() {
                return Poll::Ready(OrdinaryWriteProgress::Complete(0));
            }
            let n = {
                let chunk = buf.chunk();
                match poll_vectored(stream, &[std::io::IoSlice::new(chunk)], cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(OrdinaryWriteProgress::Partial(0)) => {
                        return Poll::Ready(OrdinaryWriteProgress::Partial(0));
                    }
                    Poll::Ready(
                        OrdinaryWriteProgress::Partial(n) | OrdinaryWriteProgress::Complete(n),
                    ) => n,
                    Poll::Ready(OrdinaryWriteProgress::Failed) => {
                        return Poll::Ready(OrdinaryWriteProgress::Failed);
                    }
                }
            };
            buf.advance(n);
            if buf.has_remaining() {
                Poll::Ready(OrdinaryWriteProgress::Partial(n))
            } else {
                Poll::Ready(OrdinaryWriteProgress::Complete(n))
            }
        }
        PendingOrdinaryWrite::AskNack { header, offset } => {
            if *offset >= header.len() {
                return Poll::Ready(OrdinaryWriteProgress::Complete(0));
            }
            match poll_vectored(stream, &[std::io::IoSlice::new(&header[*offset..])], cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(OrdinaryWriteProgress::Partial(0)) => {
                    Poll::Ready(OrdinaryWriteProgress::Partial(0))
                }
                Poll::Ready(
                    OrdinaryWriteProgress::Partial(n) | OrdinaryWriteProgress::Complete(n),
                ) => {
                    *offset += n;
                    if *offset >= header.len() {
                        Poll::Ready(OrdinaryWriteProgress::Complete(n))
                    } else {
                        Poll::Ready(OrdinaryWriteProgress::Partial(n))
                    }
                }
                Poll::Ready(OrdinaryWriteProgress::Failed) => {
                    Poll::Ready(OrdinaryWriteProgress::Failed)
                }
            }
        }
    }
}

#[cfg(test)]
async fn wait_pending_ordinary<S>(
    stream: &mut S,
    pending: &mut PendingOrdinaryWrite,
) -> OrdinaryWriteProgress
where
    S: AsyncWrite + Unpin,
{
    std::future::poll_fn(|cx| poll_pending_ordinary(stream, pending, cx)).await
}

enum StalledOrdinaryIo {
    Write(OrdinaryWriteProgress),
    Read(Result<ReadPollResult>),
}

async fn wait_pending_ordinary_or_read<S>(
    stream: &mut S,
    pending: &mut PendingOrdinaryWrite,
    mut read_side: Option<(
        &mut ReadState,
        &ReadContext,
        &mut crate::protocol::StreamingState,
    )>,
) -> StalledOrdinaryIo
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    std::future::poll_fn(|cx| {
        if let Poll::Ready(progress) = poll_pending_ordinary(stream, pending, cx) {
            return Poll::Ready(StalledOrdinaryIo::Write(progress));
        }
        if let Some((state, ctx, streaming_state)) = read_side.as_mut()
            && let Poll::Ready(read_res) =
                poll_read_message_step(stream, state, ctx, streaming_state, true, cx)
        {
            return Poll::Ready(StalledOrdinaryIo::Read(read_res));
        }
        Poll::Pending
    })
    .await
}

fn append_fixed_header_payloads<const N: usize>(
    chunks: &mut Vec<bytes::Bytes>,
    headers: &mut Vec<[u8; N]>,
    payloads: &mut Vec<bytes::Bytes>,
) {
    let count = headers.len().min(payloads.len());
    for idx in 0..count {
        chunks.push(bytes::Bytes::copy_from_slice(&headers[idx]));
        chunks.push(std::mem::take(&mut payloads[idx]));
    }
    headers.clear();
    payloads.clear();
}

fn take_ordinary_kind_switch_chunks(
    write_chunks: &mut Vec<bytes::Bytes>,
    inline32_headers: &mut Vec<[u8; 32]>,
    inline32_payloads: &mut Vec<bytes::Bytes>,
    direct_ask_headers: &mut Vec<[u8; 16]>,
    direct_ask_payloads: &mut Vec<bytes::Bytes>,
) -> Vec<bytes::Bytes> {
    let mut flush = Vec::with_capacity(
        write_chunks.len()
            + inline32_headers.len().saturating_mul(2)
            + direct_ask_headers.len().saturating_mul(2),
    );
    // Ordinary write_chunks were accumulated from earlier Single/HeaderPayload
    // frames. Emitting the later inline32/DirectAsk batches first lets a newer
    // fixed-header frame overtake that pending ordinary frame on the byte stream.
    flush.append(write_chunks);
    append_fixed_header_payloads(&mut flush, inline32_headers, inline32_payloads);
    append_fixed_header_payloads(&mut flush, direct_ask_headers, direct_ask_payloads);
    flush
}

fn chunks_for_header_pooled(
    header: bytes::Bytes,
    prefix: Option<bytes::Bytes>,
    payload: crate::typed::PooledPayload,
) -> Vec<bytes::Bytes> {
    let mut chunks = Vec::with_capacity(3);
    if !header.is_empty() {
        chunks.push(header);
    }
    if let Some(prefix) = prefix {
        if !prefix.is_empty() {
            chunks.push(prefix);
        }
    }
    let payload = payload.into_remaining_bytes();
    if !payload.is_empty() {
        chunks.push(payload);
    }
    chunks
}

fn chunks_for_header_inline_pooled(
    header: [u8; 16],
    header_len: usize,
    prefix: Option<[u8; 16]>,
    prefix_len: usize,
    payload: crate::typed::PooledPayload,
) -> Vec<bytes::Bytes> {
    let mut chunks = Vec::with_capacity(3);
    if header_len > 0 {
        chunks.push(bytes::Bytes::copy_from_slice(&header[..header_len]));
    }
    if let Some(prefix) = prefix {
        if prefix_len > 0 {
            chunks.push(bytes::Bytes::copy_from_slice(&prefix[..prefix_len]));
        }
    }
    let payload = payload.into_remaining_bytes();
    if !payload.is_empty() {
        chunks.push(payload);
    }
    chunks
}

async fn write_generic_buf_once<S>(
    stream: &mut S,
    buf: &mut Box<dyn bytes::Buf + Send>,
    stream_write_wedged_since: &mut Option<Instant>,
    stream_flush_wedged_since: &mut Option<Instant>,
) -> OrdinaryWriteProgress
where
    S: AsyncWrite + Unpin,
{
    if !buf.has_remaining() {
        return OrdinaryWriteProgress::Complete(0);
    }
    let n = {
        let chunk = buf.chunk();
        match tokio::time::timeout(
            STREAM_WRITE_SLICE_TIMEOUT,
            write_vectored_once(stream, &[std::io::IoSlice::new(chunk)]),
        )
        .await
        {
            Ok(Ok(n)) => n,
            Ok(Err(_)) => return OrdinaryWriteProgress::Failed,
            Err(_elapsed) => {
                return match record_slice_attempt(
                    false,
                    false,
                    Instant::now(),
                    stream_write_wedged_since,
                    stream_flush_wedged_since,
                ) {
                    SliceAttemptOutcome::TearDown { .. } => OrdinaryWriteProgress::Failed,
                    SliceAttemptOutcome::Continue => OrdinaryWriteProgress::Partial(0),
                };
            }
        }
    };
    record_slice_attempt(
        false,
        true,
        Instant::now(),
        stream_write_wedged_since,
        stream_flush_wedged_since,
    );
    buf.advance(n);
    if buf.has_remaining() {
        OrdinaryWriteProgress::Partial(n)
    } else {
        OrdinaryWriteProgress::Complete(n)
    }
}

fn requeue_write_command(
    is_immediate_payload: bool,
    is_ask_payload: bool,
    payload: WritePayload,
) -> WriteCommand {
    if is_immediate_payload {
        WriteCommand::ImmediatePayload(payload)
    } else if is_ask_payload {
        WriteCommand::AskPayload(payload)
    } else {
        WriteCommand::Payload(payload)
    }
}

/// Write one already-built ask-NACK header without risking parking the
/// caller's read loop on a peer that has stopped draining. A plain
/// `write_all` is the wrong shape for this: it loops over as many
/// `poll_write` calls as it takes and is therefore unsafe to cancel -- a
/// timeout firing between two of those internal polls would abandon a
/// *partially written* frame, corrupting wire framing for every later frame
/// on this connection (this is exactly the mistake the read path's earlier,
/// now-deleted `write_ask_nack_direct` made -- see the review history on
/// `icanact-remote#186`). `write_vectored_once` instead performs
/// exactly one `poll_write` cycle per call, so each attempt here is
/// individually safe to bound with `STREAM_WRITE_SLICE_TIMEOUT` -- per the
/// `AsyncWrite` contract, a `Pending` result never writes a partial byte, so
/// a timeout before any byte of the header has gone out (`offset == 0`) can
/// always be abandoned cleanly: nothing was committed to the wire, and the
/// peer simply times out on this ask instead of getting a fast NACK. Once
/// any byte of the header *has* gone out, the frame is underway and can no
/// longer be abandoned safely, so from that point this retries with the same
/// per-attempt bound until either it completes or `STREAM_WRITE_STUCK_TEARDOWN`
/// elapses with zero further progress, at which point the caller tears the
/// connection down rather than leaving it wedged mid-frame forever.
///
/// Does **not** decide *when* it is safe to call: that is
/// `drain_pending_ask_nacks`'s job (only ever called while
/// `pending_stream_cmd.is_none()`, so no partial streaming frame owns the
/// wire). Writing here unconditionally would let this NACK's bytes splice
/// into an in-progress frame's payload and desynchronize every frame after
/// it -- the same class of bug #183 fixed for `WritePayload::Buf`.
///
/// Returns `Ok(true)` if the NACK was written in this single attempt,
/// `Ok(false)` if the transport returned `Pending` before any byte was
/// committed, or `Err` on `WriteZero` / fatal write errors. The IO owner
/// must not call this in a retry loop: partial NACKs live in
/// `PendingOrdinaryWrite::AskNack` so shutdown/read can run between polls.
#[cfg(test)]
async fn write_ask_nack_header_bounded<S>(
    stream: &mut S,
    bytes_written_counter: &Arc<AtomicUsize>,
    bytes_since_flush: &mut usize,
    header: [u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN],
) -> std::io::Result<bool>
where
    S: AsyncWrite + Unpin,
{
    match write_vectored_once(stream, &[std::io::IoSlice::new(&header)]).await {
        Ok(0) => Err(std::io::Error::new(
            std::io::ErrorKind::WriteZero,
            "ask NACK write made no progress",
        )),
        Ok(n) => {
            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
            *bytes_since_flush += n;
            if n >= header.len() {
                Ok(true)
            } else {
                Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "ask NACK write committed a partial header without pending state",
                ))
            }
        }
        Err(e) => Err(e),
    }
}

/// Drain queued ask NACKs onto the wire as I/O-owned pending state.
/// **Callers must only invoke this while `pending_stream_cmd.is_none()`**.
/// Each NACK is popped once into `PendingOrdinaryWrite::AskNack` and never
/// requeued from offset zero. A turn performs at most `MAX_PER_TURN`
/// completed headers, or stops at the first partial/`Pending` write so the
/// owner can return to read/shutdown selection.
///
/// Returns `Ok(true)` when an active or queued NACK still remains.
async fn drain_pending_ask_nacks<S>(
    stream: &mut S,
    bytes_written_counter: &Arc<AtomicUsize>,
    bytes_since_flush: &mut usize,
    local_streaming_queue: &mut LocalStreamingQueue,
    pending_ordinary_write: &mut Option<PendingOrdinaryWrite>,
) -> std::io::Result<bool>
where
    S: AsyncWrite + Unpin,
{
    const MAX_PER_TURN: usize = 8;
    for _ in 0..MAX_PER_TURN {
        if !matches!(
            pending_ordinary_write,
            Some(PendingOrdinaryWrite::AskNack { .. }) | None
        ) {
            return Ok(local_streaming_queue.has_pending_ask_nacks());
        }
        if pending_ordinary_write.is_none() {
            let Some(header) = local_streaming_queue.pop_ask_nack() else {
                return Ok(false);
            };
            *pending_ordinary_write = Some(PendingOrdinaryWrite::AskNack { header, offset: 0 });
        }
        let Some(pending) = pending_ordinary_write.as_mut() else {
            return Ok(false);
        };
        match poll_pending_ordinary_nowait(stream, pending).await {
            OrdinaryWriteProgress::Complete(n) => {
                bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                *bytes_since_flush += n;
                *pending_ordinary_write = None;
            }
            OrdinaryWriteProgress::Partial(n) => {
                bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                *bytes_since_flush += n;
                return Ok(true);
            }
            OrdinaryWriteProgress::Failed => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "ask NACK write failed",
                ));
            }
        }
    }
    Ok(pending_ordinary_write.is_some() || local_streaming_queue.has_pending_ask_nacks())
}

/// Cap on already-read asks waiting for inline budget or NACK-queue room.
/// Overflow NACKs only when `LocalStreamingQueue` still has room; otherwise
/// the ask is retained rather than growing `pending_ask_nacks` past
/// `PENDING_ASK_NACK_CAP`.
const DEFERRED_ASK_CAP: usize = 64;
/// One extra already-read ask may sit behind a full NACK queue until a drain
/// turn frees a slot. The read loop must stop admitting before this grows.
const DEFERRED_ASK_HOLD_CAP: usize = DEFERRED_ASK_CAP + 1;
/// Aggregate payload byte budget for `deferred_asks` (`REMOTE-5`). Bounding
/// only by count (`DEFERRED_ASK_HOLD_CAP = 65`) allows retaining up to 65
/// max-size streaming asks (~4.16 GiB). Once exceeded, additional asks are
/// NACKed rather than buffered.
const MAX_DEFERRED_ASK_BYTES: usize = 32 * 1024 * 1024;

fn message_read_result_bytes(result: &crate::handle::MessageReadResult) -> usize {
    match result {
        crate::handle::MessageReadResult::Actor { payload, .. }
        | crate::handle::MessageReadResult::DirectAsk { payload, .. }
        | crate::handle::MessageReadResult::DirectResponse { payload, .. }
        | crate::handle::MessageReadResult::Response { payload, .. }
        | crate::handle::MessageReadResult::AskRaw { payload, .. }
        | crate::handle::MessageReadResult::PubSub { payload } => payload.len(),
        crate::handle::MessageReadResult::Raw(payload) => payload.len(),
        crate::handle::MessageReadResult::Streaming { chunk_data, .. } => chunk_data.len(),
        crate::handle::MessageReadResult::Gossip(_, _)
        | crate::handle::MessageReadResult::AskNack { .. }
        | crate::handle::MessageReadResult::StreamAbort { .. }
        | crate::handle::MessageReadResult::RouteBound => 0,
    }
}

fn deferred_asks_total_bytes(
    slot: &std::collections::VecDeque<crate::handle::MessageReadResult>,
) -> usize {
    if slot.is_empty() {
        return 0;
    }
    slot.iter().map(message_read_result_bytes).sum()
}

fn actor_ask_correlation_id(result: &crate::handle::MessageReadResult) -> Option<u32> {
    match result {
        crate::handle::MessageReadResult::Actor {
            msg_type,
            correlation_id,
            ..
        } if *msg_type == crate::MessageType::ActorAsk as u8 => Some(*correlation_id),
        _ => None,
    }
}

fn queue_ask_backpressure_nack(
    local_streaming_queue: &mut LocalStreamingQueue,
    result: &crate::handle::MessageReadResult,
) -> Result<bool> {
    let Some(correlation_id) = actor_ask_correlation_id(result) else {
        return Ok(false);
    };
    local_streaming_queue.queue_ask_nack(crate::framing::write_ask_nack_header(
        correlation_id,
        crate::framing::AskNackReason::Backpressure,
    ))?;
    Ok(true)
}

/// Park an already-read ask until budget or NACK-queue room exists.
/// Overwriting a single slot would silently drop the previous ask; a bounded
/// deque keeps those frames out of the duplex. Overflow (either frame count
/// `DEFERRED_ASK_CAP` or byte budget `MAX_DEFERRED_ASK_BYTES`) becomes a NACK
/// when `has_room_for_ask_nack` is true so this path cannot bypass the read
/// loop's `PENDING_ASK_NACK_CAP` gate. If both caps are full, at most one
/// extra already-read ask is held (`DEFERRED_ASK_HOLD_CAP`) provided it still
/// fits within `MAX_DEFERRED_ASK_BYTES`; otherwise this fails closed so the
/// connection retires instead of buffering past the aggregate byte bound.
fn park_deferred_ask(
    slot: &mut std::collections::VecDeque<crate::handle::MessageReadResult>,
    result: crate::handle::MessageReadResult,
    local_streaming_queue: &mut LocalStreamingQueue,
    nack_extra: usize,
) -> Result<()> {
    let current_bytes = deferred_asks_total_bytes(slot);
    let incoming_bytes = message_read_result_bytes(&result);
    if slot.len() < DEFERRED_ASK_CAP
        && current_bytes.saturating_add(incoming_bytes) <= MAX_DEFERRED_ASK_BYTES
    {
        slot.push_back(result);
        return Ok(());
    }
    if local_streaming_queue.has_room_for_ask_nack_occupying(nack_extra)
        && queue_ask_backpressure_nack(local_streaming_queue, &result)?
    {
        return Ok(());
    }
    if slot.len() < DEFERRED_ASK_HOLD_CAP
        && current_bytes.saturating_add(incoming_bytes) <= MAX_DEFERRED_ASK_BYTES
    {
        slot.push_back(result);
        return Ok(());
    }
    Err(ask_capacity_violation("deferred ask"))
}

/// Write one bounded slice of a lazily framed `Bytes` response. Returning a
/// frame-boundary yield lets the scheduler interleave another streaming source
/// without materializing the remaining response into per-frame commands.
async fn write_bytes_streaming_command_slice<S>(
    stream: &mut S,
    pending_offset: &mut usize,
    response: &mut BytesStreamingResponse,
) -> std::io::Result<(usize, bool, bool)>
where
    S: AsyncWrite + Unpin,
{
    while response.frame_index < response.chunk_count {
        let header = response.frame_header(response.frame_index);
        let header_bytes = header.as_slice();
        let frame_payload_len = response.frame_payload_len(response.frame_index);
        let frame_total_len = header_bytes.len() + frame_payload_len;

        if response.frame_offset >= frame_total_len {
            response.frame_index += 1;
            response.frame_offset = 0;
            continue;
        }

        let budget = STREAM_WRITE_SLICE_BYTES.min(frame_total_len - response.frame_offset);
        let header_bytes_offered = if response.frame_offset < header_bytes.len() {
            (header_bytes.len() - response.frame_offset).min(budget)
        } else {
            0
        };
        let data_budget = budget - header_bytes_offered;
        let mut slices = [std::io::IoSlice::new(&[]); 2];
        let mut slice_count = 0usize;

        if header_bytes_offered > 0 {
            let header_start = response.frame_offset;
            slices[slice_count] = std::io::IoSlice::new(
                &header_bytes[header_start..header_start + header_bytes_offered],
            );
            slice_count += 1;
        }
        if data_budget > 0 {
            let frame_payload_start = if response.frame_index == 0 {
                0
            } else {
                response.chunk_size.saturating_add(
                    response
                        .frame_index
                        .saturating_sub(1)
                        .saturating_mul(response.chunk_size),
                )
            };
            let payload_offset = frame_payload_start
                .saturating_add(response.frame_offset.saturating_sub(header_bytes.len()));
            slices[slice_count] = std::io::IoSlice::new(
                &response.payload[payload_offset..payload_offset + data_budget],
            );
            slice_count += 1;
        }

        let written = write_vectored_once(stream, &slices[..slice_count]).await?;
        response.frame_offset += written;
        *pending_offset += written;
        let frame_complete = response.frame_offset >= frame_total_len;
        if frame_complete {
            response.frame_index += 1;
            response.frame_offset = 0;
        }
        let complete = response.frame_index >= response.chunk_count;
        // Keep each frame contiguous on the wire, then hand the remaining
        // Bytes response back to the source alternator. This lets normal
        // writes and inbound response batches make progress between frames
        // without materializing the remaining response into queue commands.
        return Ok((written, complete, frame_complete && !complete));
    }

    Ok((0, true, false))
}

/// Write one bounded slice of a pooled response without converting its
/// payload into `Bytes`. The pooled allocation remains owned by the pending
/// command until the terminal frame has been written.
async fn write_pooled_streaming_command_slice<S>(
    stream: &mut S,
    pending_offset: &mut usize,
    response: &mut PooledStreamingResponse,
) -> std::io::Result<(usize, bool, bool)>
where
    S: AsyncWrite + Unpin,
{
    while response.frame_index < response.chunk_count {
        let header = response.frame_header(response.frame_index);
        let header_bytes = header.as_slice();
        let frame_payload_len = response.frame_payload_len(response.frame_index);
        let frame_total_len = header_bytes.len() + frame_payload_len;

        if response.frame_offset >= frame_total_len {
            response.frame_index += 1;
            response.frame_offset = 0;
            continue;
        }

        let budget = STREAM_WRITE_SLICE_BYTES.min(frame_total_len - response.frame_offset);
        let header_bytes_offered = if response.frame_offset < header_bytes.len() {
            (header_bytes.len() - response.frame_offset).min(budget)
        } else {
            0
        };
        let data_budget = budget - header_bytes_offered;
        let mut slices = [std::io::IoSlice::new(&[]); 3];
        let mut slice_count = 0usize;

        if header_bytes_offered > 0 {
            let header_start = response.frame_offset;
            slices[slice_count] = std::io::IoSlice::new(
                &header_bytes[header_start..header_start + header_bytes_offered],
            );
            slice_count += 1;
        }

        if data_budget > 0 {
            let mut remaining = data_budget;

            if response.prefix_sent < response.prefix_len {
                let prefix = response.prefix.as_ref().ok_or_else(|| {
                    std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "pooled response prefix state is inconsistent",
                    )
                })?;
                let prefix_start = response.prefix_sent;
                let prefix_available = response.prefix_len.saturating_sub(prefix_start);
                let take = remaining.min(prefix_available);
                if take > 0 {
                    slices[slice_count] =
                        std::io::IoSlice::new(&prefix[prefix_start..prefix_start + take]);
                    slice_count += 1;
                    remaining -= take;
                }
            }

            if remaining > 0 {
                if response.payload_remaining == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "pooled response payload ended before the advertised length",
                    ));
                }
                let chunk = response.payload.chunk();
                let take = remaining.min(response.payload_remaining).min(chunk.len());
                if take == 0 {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "pooled response returned an empty chunk while bytes remain",
                    ));
                }
                slices[slice_count] = std::io::IoSlice::new(&chunk[..take]);
                slice_count += 1;
            }
        }

        let written = write_vectored_once(stream, &slices[..slice_count]).await?;
        let data_written = written.saturating_sub(header_bytes_offered);
        let prefix_written =
            data_written.min(response.prefix_len.saturating_sub(response.prefix_sent));
        response.prefix_sent = response.prefix_sent.saturating_add(prefix_written);
        let payload_written = data_written.saturating_sub(prefix_written);
        if payload_written > response.payload_remaining {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "pooled response wrote past its advertised payload length",
            ));
        }
        if payload_written > 0 {
            response.payload.advance(payload_written);
            response.payload_remaining -= payload_written;
        }

        response.frame_offset += written;
        *pending_offset += written;
        let frame_complete = response.frame_offset >= frame_total_len;
        if frame_complete {
            response.frame_index += 1;
            response.frame_offset = 0;
        }
        let complete = response.frame_index >= response.chunk_count;
        if complete
            && (response.prefix_sent != response.prefix_len || response.payload_remaining != 0)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "pooled response stream completed before all payload bytes were written",
            ));
        }
        return Ok((written, complete, frame_complete && !complete));
    }

    Ok((0, true, false))
}

fn lease_stream_chunk_size(max_message_size: usize) -> Result<usize> {
    let max_chunk = max_message_size.saturating_sub(framing::STREAM_REQUEST_START_HEADER_LEN);
    if max_chunk == 0 {
        return Err(GossipError::InvalidConfig(format!(
            "max_message_size={} too small for leased streaming",
            max_message_size
        )));
    }
    Ok(STREAM_CHUNK_SIZE.min(max_chunk))
}

fn allocate_lease_stream_id(next_stream_id: &AtomicU32) -> Result<u32> {
    loop {
        let current = next_stream_id.load(Ordering::Acquire);
        if current == u32::MAX {
            return Err(GossipError::Shutdown);
        }
        let next = current.checked_add(2).ok_or(GossipError::Shutdown)?;
        if next_stream_id
            .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            return Ok(current);
        }
    }
}

async fn write_inline_lease_slice<S>(
    stream: &mut S,
    pending_offset: &mut usize,
    header: &[u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN],
    payload: &[u8],
) -> std::io::Result<(usize, bool)>
where
    S: AsyncWrite + Unpin,
{
    let total_len = header.len().saturating_add(payload.len());
    if *pending_offset >= total_len {
        return Ok((0, true));
    }
    let budget = STREAM_WRITE_SLICE_BYTES.min(total_len - *pending_offset);
    let mut slices = [std::io::IoSlice::new(&[]); 2];
    let slice_count = if *pending_offset < header.len() {
        let header_end = (*pending_offset + budget).min(header.len());
        slices[0] = std::io::IoSlice::new(&header[*pending_offset..header_end]);
        let header_bytes = header_end - *pending_offset;
        if header_bytes < budget {
            slices[1] = std::io::IoSlice::new(&payload[..budget - header_bytes]);
            2
        } else {
            1
        }
    } else {
        let payload_offset = *pending_offset - header.len();
        slices[0] = std::io::IoSlice::new(&payload[payload_offset..payload_offset + budget]);
        1
    };
    let written = write_vectored_once(stream, &slices[..slice_count]).await?;
    *pending_offset += written;
    Ok((written, *pending_offset >= total_len))
}

/// Build the terminal lease stage, streaming via V5 `StreamResponseStart` /
/// `StreamResponseData` whenever `ASK_RESPONSE_HEADER_LEN + terminal_payload.len() > max_message_size`
/// so we never emit an illegal oversized inline frame that tears down the peer's
/// reader (`REMOTE-5`), while keeping valid inline terminal fallbacks
/// stream-id-free (even when `next_stream_id` is exhausted).
fn terminal_stage_for_lease(
    record: &crate::connection_pool::reply_slots::ReplySlotRecord,
    _streaming_threshold: usize,
    max_message_size: usize,
    next_stream_id: &AtomicU32,
) -> std::io::Result<LeasedResponseStage> {
    let payload = record.terminal_payload();
    let payload_len = payload.len();
    let inline_limit = max_message_size.saturating_sub(framing::ASK_RESPONSE_HEADER_LEN);
    if payload_len > inline_limit {
        if payload_len > crate::MAX_STREAM_SIZE {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "leased terminal payload ({payload_len} bytes) exceeds MAX_STREAM_SIZE ({})",
                    crate::MAX_STREAM_SIZE
                ),
            ));
        }
        let chunk_size = lease_stream_chunk_size(max_message_size)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err.to_string()))?;
        let stream_id = allocate_lease_stream_id(next_stream_id)
            .map_err(|err| std::io::Error::new(std::io::ErrorKind::BrokenPipe, err.to_string()))?;
        return Ok(LeasedResponseStage::WritingTerminalStream(Box::new(
            BytesStreamingResponse::new(
                stream_id,
                record.correlation_id(),
                payload.as_bytes().clone(),
                payload_len,
                chunk_size,
            ),
        )));
    }
    Ok(LeasedResponseStage::WritingTerminal {
        header: crate::framing::write_ask_response_header(
            crate::MessageType::Response,
            record.correlation_id(),
            payload_len,
        ),
        payload,
    })
}

async fn write_leased_response_command_slice<S>(
    stream: &mut S,
    pending_offset: &mut usize,
    response: &mut LeasedResponse,
    streaming_threshold: usize,
    max_message_size: usize,
    next_stream_id: &AtomicU32,
) -> std::io::Result<(usize, bool, bool)>
where
    S: AsyncWrite + Unpin,
{
    // Keep the stage in `response` while an async write is pending. Moving it
    // to a temporary before the await loses the frame state when the slice
    // timeout drops this future.
    match &mut response.stage {
        LeasedResponseStage::Reserved => {
            *pending_offset = 0;
            let next = if response.record.is_cancelled() {
                terminal_stage_for_lease(
                    &response.record,
                    streaming_threshold,
                    max_message_size,
                    next_stream_id,
                )?
            } else if let Some(payload) = response.record.normal_payload() {
                if payload.len() > streaming_threshold
                    || payload.len()
                        > max_message_size.saturating_sub(framing::ASK_RESPONSE_HEADER_LEN)
                {
                    match (
                        lease_stream_chunk_size(max_message_size),
                        allocate_lease_stream_id(next_stream_id),
                    ) {
                        (Ok(chunk_size), Ok(stream_id)) => LeasedResponseStage::WritingNormal(
                            Box::new(BytesStreamingResponse::new(
                                stream_id,
                                response.record.correlation_id(),
                                payload.as_bytes().clone(),
                                payload.len(),
                                chunk_size,
                            )),
                        ),
                        _ => terminal_stage_for_lease(
                            &response.record,
                            streaming_threshold,
                            max_message_size,
                            next_stream_id,
                        )?,
                    }
                } else {
                    LeasedResponseStage::WritingInline {
                        header: crate::framing::write_ask_response_header(
                            crate::MessageType::Response,
                            response.record.correlation_id(),
                            payload.len(),
                        ),
                        payload,
                    }
                }
            } else {
                terminal_stage_for_lease(
                    &response.record,
                    streaming_threshold,
                    max_message_size,
                    next_stream_id,
                )?
            };
            response.stage = next;
            Ok((0, false, false))
        }
        LeasedResponseStage::WritingInline { header, payload } => {
            if response.record.is_cancelled() && *pending_offset == 0 {
                *pending_offset = 0;
                response.stage = terminal_stage_for_lease(
                    &response.record,
                    streaming_threshold,
                    max_message_size,
                    next_stream_id,
                )?;
                return Ok((0, false, false));
            }
            let (written, complete) =
                write_inline_lease_slice(stream, pending_offset, header, payload.as_ref()).await?;
            response.record.note_frame_progress(written);
            if written > 0 || complete {
                response.record.note_normal_outcome();
            }
            if complete {
                response.stage = LeasedResponseStage::Flushing;
            }
            Ok((written, false, false))
        }
        LeasedResponseStage::WritingNormal(normal) => {
            // `frame_offset` is the commit state for the current frame.
            // `frame_index != 0` only says that an earlier frame completed.
            let frame_started = normal.frame_offset != 0;
            let final_frame = normal.frame_index.saturating_add(1) >= normal.chunk_count;
            if response.record.is_cancelled() && !frame_started {
                *pending_offset = 0;
                response.stage = if normal.frame_index == 0 {
                    terminal_stage_for_lease(
                        &response.record,
                        streaming_threshold,
                        max_message_size,
                        next_stream_id,
                    )?
                } else {
                    LeasedResponseStage::WritingAbort {
                        header: crate::framing::write_stream_abort_header(normal.stream_id, 0),
                    }
                };
                return Ok((0, false, false));
            }
            let (written, complete, frame_boundary) =
                write_bytes_streaming_command_slice(stream, pending_offset, normal).await?;
            response.record.note_frame_progress(written);
            // The final frame wins as soon as its first byte is committed.
            // Cancellation can race the remainder of that frame, so waiting
            // until the whole response is written would miss the writer's
            // already-linearized normal outcome.
            if written > 0 && final_frame {
                response.record.note_normal_outcome();
            }
            if complete {
                if written == 0 {
                    response.record.note_normal_outcome();
                }
                response.stage = LeasedResponseStage::Flushing;
                return Ok((written, false, false));
            }
            if response.record.is_cancelled() && frame_boundary && !final_frame {
                let stream_id = normal.stream_id;
                response.stage = LeasedResponseStage::WritingAbort {
                    header: crate::framing::write_stream_abort_header(stream_id, 0),
                };
                *pending_offset = 0;
                return Ok((written, false, false));
            }
            Ok((written, false, frame_boundary))
        }
        LeasedResponseStage::WritingAbort { header } => {
            let (written, complete) =
                write_fixed_lease_slice(stream, pending_offset, header).await?;
            response.record.note_frame_progress(written);
            if complete {
                response.record.note_abort();
                *pending_offset = 0;
                response.stage = terminal_stage_for_lease(
                    &response.record,
                    streaming_threshold,
                    max_message_size,
                    next_stream_id,
                )?;
            }
            Ok((written, false, false))
        }
        LeasedResponseStage::WritingTerminal { header, payload } => {
            let (written, complete) = write_inline_lease_slice(
                stream,
                pending_offset,
                header,
                payload.as_bytes().as_ref(),
            )
            .await?;
            response.record.note_frame_progress(written);
            if complete {
                response.record.note_terminal_outcome();
                response.stage = LeasedResponseStage::Flushing;
            }
            Ok((written, false, false))
        }
        LeasedResponseStage::WritingTerminalStream(terminal) => {
            let (written, complete, frame_boundary) =
                write_bytes_streaming_command_slice(stream, pending_offset, terminal).await?;
            response.record.note_frame_progress(written);
            if complete {
                response.record.note_terminal_outcome();
                response.stage = LeasedResponseStage::Flushing;
                return Ok((written, false, false));
            }
            Ok((written, false, frame_boundary))
        }
        LeasedResponseStage::Flushing => {
            stream.flush().await?;
            response.record.note_flush_progress();
            response.record.finish();
            response.stage = LeasedResponseStage::Complete;
            Ok((0, true, false))
        }
        LeasedResponseStage::Complete => {
            response.record.finish();
            Ok((0, true, false))
        }
    }
}

async fn write_fixed_lease_slice<S, const N: usize>(
    stream: &mut S,
    pending_offset: &mut usize,
    bytes: &[u8; N],
) -> std::io::Result<(usize, bool)>
where
    S: AsyncWrite + Unpin,
{
    if *pending_offset >= bytes.len() {
        return Ok((0, true));
    }
    let end = (*pending_offset + STREAM_WRITE_SLICE_BYTES).min(bytes.len());
    let written = write_vectored_once(
        stream,
        &[std::io::IoSlice::new(&bytes[*pending_offset..end])],
    )
    .await?;
    *pending_offset += written;
    Ok((written, *pending_offset >= bytes.len()))
}

#[cfg(test)]
async fn write_streaming_command_slice<S>(
    stream: &mut S,
    pending: &mut PendingStreamingCommand,
) -> std::io::Result<(usize, bool)>
where
    S: AsyncWrite + Unpin,
{
    static TEST_NEXT_STREAM_ID: AtomicU32 = AtomicU32::new(1);
    write_streaming_command_slice_with_context(
        stream,
        pending,
        STREAMING_THRESHOLD,
        MASTER_BUFFER_SIZE,
        &TEST_NEXT_STREAM_ID,
    )
    .await
}

async fn write_streaming_command_slice_with_context<S>(
    stream: &mut S,
    pending: &mut PendingStreamingCommand,
    streaming_threshold: usize,
    max_message_size: usize,
    next_stream_id: &AtomicU32,
) -> std::io::Result<(usize, bool)>
where
    S: AsyncWrite + Unpin,
{
    pending.yield_after_frame = false;
    if let StreamingCommand::LeasedResponse(response) = &mut pending.command {
        let (written, complete, yield_after_frame) = write_leased_response_command_slice(
            stream,
            &mut pending.offset,
            response,
            streaming_threshold,
            max_message_size,
            next_stream_id,
        )
        .await?;
        pending.yield_after_frame = yield_after_frame;
        return Ok((written, complete));
    }
    if let StreamingCommand::BytesResponse(response) = &mut pending.command {
        let (written, complete, yield_after_frame) =
            write_bytes_streaming_command_slice(stream, &mut pending.offset, response).await?;
        pending.yield_after_frame = yield_after_frame;
        return Ok((written, complete));
    }
    if let StreamingCommand::PooledResponse(response) = &mut pending.command {
        let (written, complete, yield_after_frame) =
            write_pooled_streaming_command_slice(stream, &mut pending.offset, response).await?;
        pending.yield_after_frame = yield_after_frame;
        return Ok((written, complete));
    }

    let offset = pending.offset;
    let (written, total_len) = match &pending.command {
        StreamingCommand::WriteBytes(data) => {
            if offset >= data.len() {
                return Ok((0, true));
            }
            let end = (offset + STREAM_WRITE_SLICE_BYTES).min(data.len());
            let written =
                write_vectored_once(stream, &[std::io::IoSlice::new(&data[offset..end])]).await?;
            (written, data.len())
        }
        StreamingCommand::Flush => {
            stream.flush().await?;
            return Ok((0, true));
        }
        StreamingCommand::Abort { stream_id, reason } => {
            let header = crate::framing::write_stream_abort_header(*stream_id, *reason);
            if offset >= header.len() {
                return Ok((0, true));
            }
            let end = (offset + STREAM_WRITE_SLICE_BYTES).min(header.len());
            let written =
                write_vectored_once(stream, &[std::io::IoSlice::new(&header[offset..end])]).await?;
            (written, header.len())
        }
        StreamingCommand::VectoredWrite(command) => {
            let header = command.header.as_slice();
            let total_len = header.len() + command.payload.len();
            if offset >= total_len {
                return Ok((0, true));
            }
            let budget = STREAM_WRITE_SLICE_BYTES.min(total_len - offset);
            let mut slices = [std::io::IoSlice::new(&[]), std::io::IoSlice::new(&[])];
            let slice_count;
            if offset < header.len() {
                let header_end = (offset + budget).min(header.len());
                slices[0] = std::io::IoSlice::new(&header[offset..header_end]);
                let header_bytes = header_end - offset;
                if header_bytes < budget {
                    slices[1] = std::io::IoSlice::new(&command.payload[..budget - header_bytes]);
                    slice_count = 2;
                } else {
                    slice_count = 1;
                }
            } else {
                let payload_offset = offset - header.len();
                slices[0] = std::io::IoSlice::new(
                    &command.payload[payload_offset..payload_offset + budget],
                );
                slice_count = 1;
            }
            (
                write_vectored_once(stream, &slices[..slice_count]).await?,
                total_len,
            )
        }
        StreamingCommand::OwnedChunks(chunks) => {
            let total_len = *pending
                .cached_total_len
                .get_or_insert_with(|| chunks.iter().map(|chunk| chunk.len()).sum());
            if offset >= total_len {
                return Ok((0, true));
            }
            let mut remaining = STREAM_WRITE_SLICE_BYTES.min(total_len - offset);
            let mut storage = [std::io::IoSlice::new(&[]); CHUNK_WRITE_MAX_IOV];
            let mut count = 0usize;
            let mut idx = pending.chunk_index;
            let mut start = pending.chunk_offset;
            while idx < chunks.len() && remaining > 0 && count < CHUNK_WRITE_MAX_IOV {
                let chunk = &chunks[idx];
                if start >= chunk.len() {
                    idx += 1;
                    start = 0;
                    continue;
                }
                let take = remaining.min(chunk.len() - start);
                storage[count] = std::io::IoSlice::new(&chunk[start..start + take]);
                count += 1;
                remaining -= take;
                idx += 1;
                start = 0;
            }
            let written = write_vectored_once(stream, &storage[..count]).await?;
            let mut advance = written;
            while pending.chunk_index < chunks.len() {
                let avail = chunks[pending.chunk_index]
                    .len()
                    .saturating_sub(pending.chunk_offset);
                if advance < avail {
                    pending.chunk_offset += advance;
                    break;
                }
                advance -= avail;
                pending.chunk_index += 1;
                pending.chunk_offset = 0;
            }
            (written, total_len)
        }
        StreamingCommand::PooledResponse(_) => {
            unreachable!("pooled responses are handled by write_pooled_streaming_command_slice")
        }
        StreamingCommand::BytesResponse(_) => {
            unreachable!("bytes responses are handled by write_bytes_streaming_command_slice")
        }
        StreamingCommand::LeasedResponse(_) => {
            unreachable!("leased responses are handled by write_leased_response_command_slice")
        }
    };
    pending.offset += written;
    Ok((written, pending.offset == total_len))
}

#[cfg(test)]
#[inline]
fn finish_streaming_command_slice(
    pending: PendingStreamingCommand,
    complete: bool,
    streaming_queue: &StreamingQueue,
    yielded_slot: &mut Option<PendingStreamingCommand>,
    pending_slot: &mut Option<PendingStreamingCommand>,
) {
    if complete {
        if pending.from_shared_queue {
            streaming_queue.notify_space();
        }
    } else if pending.yield_after_frame && !pending.from_shared_queue {
        *yielded_slot = Some(pending);
    } else {
        *pending_slot = Some(pending);
    }
}

#[inline]
fn finish_streaming_command_slice_owned(
    pending: PendingStreamingCommand,
    complete: bool,
    streaming_queue: &StreamingQueue,
    yielded_slot: &mut std::collections::VecDeque<PendingStreamingCommand>,
    pending_slot: &mut Option<PendingStreamingCommand>,
) {
    if complete {
        if pending.from_shared_queue {
            streaming_queue.notify_space();
        }
    } else if pending.yield_after_frame && !pending.from_shared_queue {
        // A yielded command retains its payload and progress state. The
        // admission gates on reply slots and LocalStreamingQueue bound the
        // number of such commands to RESUMABLE_STREAM_COMMAND_CAP. Never put
        // a yielded command in pending_slot: the next loop treats that slot as
        // an in-flight owner and would run every remaining frame without
        // returning to source rotation.
        yielded_slot.push_back(pending);
    } else {
        *pending_slot = Some(pending);
    }
}

#[cfg(test)]
#[inline]
fn should_flush_stream_output(
    bytes_since_flush: usize,
    pending_stream_cmd: Option<&PendingStreamingCommand>,
    yielded_stream_cmd: Option<&PendingStreamingCommand>,
) -> bool {
    bytes_since_flush > 0 && pending_stream_cmd.is_none() && yielded_stream_cmd.is_none()
}

#[inline]
fn should_flush_stream_output_owned(
    bytes_since_flush: usize,
    pending_stream_cmd: Option<&PendingStreamingCommand>,
    yielded_stream_cmd: &std::collections::VecDeque<PendingStreamingCommand>,
) -> bool {
    bytes_since_flush > 0 && pending_stream_cmd.is_none() && yielded_stream_cmd.is_empty()
}

#[inline]
fn is_streaming_admission_backpressure(error: &crate::GossipError) -> bool {
    matches!(
        error,
        crate::GossipError::Network(error)
            if error.kind() == std::io::ErrorKind::WouldBlock
    )
}

/// Lifecycle cleanup guard constructed synchronously inside
/// `LockFreeStreamHandle::new_with_instance_id` *before* `tokio::spawn` and
/// moved into the spawned IO task's closure capture (`REMOTE-P0-4`).
///
/// Because closure captures are dropped even when `AbortHandle::abort()`
/// cancels a task prior to its first poll, `Verified` address-ownership claims,
/// writer queues, and `ReplySlots` are always reclaimed deterministically.
struct StreamIoExitGuard {
    flag: Arc<AtomicBool>,
    notify: Arc<Notify>,
    write_queue: Arc<WriteQueue>,
    immediate_write_queue: Arc<WriteQueue>,
    streaming_queue: Arc<StreamingQueue>,
    aborted_streams: Arc<AbortedStreams>,
    reply_slots: Arc<crate::connection_pool::reply_slots::ReplySlots>,
    response_correlation: Option<Arc<CorrelationTracker>>,
    registry_weak: Option<std::sync::Weak<GossipRegistry>>,
    peer_addr: Option<SocketAddr>,
    peer_id: Option<crate::PeerId>,
    session_source: Option<SocketAddr>,
    instance_id: u64,
    known_superseded: Arc<AtomicBool>,
    orderly_exit: Arc<AtomicBool>,
    failure_lifecycle: Arc<crate::registry::FailureLifecycleOwner>,
}

impl Drop for StreamIoExitGuard {
    fn drop(&mut self) {
        self.flag.store(true, Ordering::Release);
        self.notify.notify_waiters();
        // Wake parked `push()` callers so they observe `closed` and
        // return `ConnectionClosed` rather than hanging on a full queue.
        self.reply_slots.close_and_reclaim();
        self.write_queue.close_and_reclaim();
        self.immediate_write_queue.close_and_reclaim();
        self.streaming_queue.close_and_reclaim();
        self.aborted_streams.clear();
        let mut superseded = self.known_superseded.load(Ordering::Acquire);
        let mut should_cancel_pending = !superseded;
        if let (Some(registry_weak), Some(peer_addr)) =
            (self.registry_weak.as_ref(), self.peer_addr)
            && let Some(registry) = registry_weak.upgrade()
        {
            let expected_instance = self.instance_id;
            let peer_id_hint = self.peer_id.clone();
            let pool = &registry.connection_pool;
            let peer_id = peer_id_hint.or_else(|| pool.get_peer_id_by_addr(&peer_addr));

            if let (Some(peer_id), Some(session_source)) = (peer_id.as_ref(), self.session_source)
                && let Ok(rt) = tokio::runtime::Handle::try_current()
            {
                let registry = registry.clone();
                let peer_id = peer_id.clone();
                rt.spawn(async move {
                    registry
                        .release_connection_scoped_claims_with_instance(
                            &peer_id,
                            session_source,
                            Some(expected_instance),
                        )
                        .await;
                });
            }

            if !superseded
                && let Some(peer_id) = peer_id.as_ref()
                && let Some(current) = pool.get_connection_by_peer_id_for_failure_handling(peer_id)
                && let Some(handle) = current.stream_handle.as_ref()
                && handle.instance_id() != expected_instance
            {
                superseded = true;
                debug!(
                    peer = %peer_addr,
                    peer_id = %peer_id,
                    exiting_instance = expected_instance,
                    current_instance = handle.instance_id(),
                    "IO task exited for stale connection; skipping pending cancel/failure handling"
                );
            } else if !superseded
                && peer_id.is_none()
                && let Some(current) = pool.get_lock_free_connection(peer_addr)
                && let Some(handle) = current.stream_handle.as_ref()
                && handle.instance_id() != expected_instance
            {
                superseded = true;
                debug!(
                    peer = %peer_addr,
                    exiting_instance = expected_instance,
                    current_instance = handle.instance_id(),
                    "IO task exited for stale addr-mapped connection; skipping pending cancel/failure handling"
                );
            }

            if superseded {
                should_cancel_pending = false;
                let retired = pool.remove_connection_instance_by_id(peer_addr, expected_instance);
                let already_cancelled = retired.as_ref().is_some_and(|conn| {
                    matches!(
                        (conn.correlation.as_ref(), self.response_correlation.as_ref()),
                        (Some(a), Some(b)) if Arc::ptr_eq(a, b)
                    )
                });
                if !already_cancelled
                    && let Some(correlation) = self.response_correlation.as_ref()
                {
                    correlation.cancel_instance(expected_instance);
                }
                if retired.is_none() {
                    pool.release_displaced_connection_count(expected_instance);
                }
            }

            if should_cancel_pending {
                if self.orderly_exit.load(Ordering::Acquire) {
                    info!(
                        peer = %peer_addr,
                        peer_id = ?peer_id,
                        stream_instance_id = expected_instance,
                        "transport_io_task_exit_orderly_close"
                    );
                } else {
                    warn!(
                        peer = %peer_addr,
                        peer_id = ?peer_id,
                        stream_instance_id = expected_instance,
                        "transport_io_task_exit_current_connection"
                    );
                }
                if let Some(correlation) = self.response_correlation.as_ref() {
                    correlation.cancel_all();
                }
                if let Ok(rt) = tokio::runtime::Handle::try_current() {
                    let failure_lifecycle = self.failure_lifecycle.clone();
                    rt.spawn(async move {
                        if let Err(e) = registry
                            .handle_peer_connection_failure_with_owner(
                                peer_addr,
                                expected_instance,
                                failure_lifecycle,
                            )
                            .await
                        {
                            warn!(
                                peer = %peer_addr,
                                error = %e,
                                "IO task failure handling failed"
                            );
                        }
                    });
                }
            }
            return;
        }

        if superseded {
            if let Some(correlation) = self.response_correlation.as_ref() {
                correlation.cancel_instance(self.instance_id);
            }
            return;
        }
        warn!(
            peer = ?self.peer_addr,
            peer_id = ?self.peer_id,
            stream_instance_id = self.instance_id,
            "transport_io_task_exit_without_registry"
        );
        if let Some(correlation) = self.response_correlation.as_ref() {
            correlation.cancel_all();
        }
    }
}

/// Atomically increments `counter` when below `limit`. Shared by per-connection
/// and fallback streaming-reply admission guards.
pub(crate) fn try_acquire_bounded_slot(counter: &AtomicUsize, limit: usize) -> bool {
    let mut current = counter.load(Ordering::Acquire);
    loop {
        if current >= limit {
            return false;
        }
        match counter.compare_exchange_weak(
            current,
            current + 1,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => return true,
            Err(actual) => current = actual,
        }
    }
}

/// RAII slot guarding one detached streaming-reply task dispatched off
/// `io_task`. Decrements `LockFreeStreamHandle::inflight_streaming_replies` on
/// drop (including panics/cancellations).
pub(crate) struct InflightStreamingReplyGuard(Arc<AtomicUsize>);

impl Drop for InflightStreamingReplyGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
