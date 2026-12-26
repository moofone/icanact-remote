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

#[cfg(test)]
mod qa_queue_retention_review {
    use super::*;

    #[tokio::test(flavor = "current_thread")]
    async fn admission_preserves_lane_order_and_rejection_accounting() {
        // No yield between submissions: only this task can drain the two queues.
        let (client, _peer) = tokio::io::duplex(64);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9988".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let frame = || {
            WritePayload::Single(bytes::Bytes::copy_from_slice(
                &crate::framing::encode_control(crate::framing::WireKind::RawTell, 0),
            ))
        };
        let before = writer.sequence_counter.load(Ordering::Relaxed);
        writer.enqueue_write(frame()).await.unwrap();
        writer.enqueue_immediate_write_nonblocking(frame()).unwrap();
        writer.enqueue_ask_write(frame()).await.unwrap();
        writer.enqueue_immediate_write(frame()).await.unwrap();
        writer.enqueue_write_nonblocking(frame()).unwrap();
        assert!(matches!(
            writer.write_queue.pop(),
            Some(WriteCommand::Payload(_))
        ));
        assert!(matches!(
            writer.write_queue.pop(),
            Some(WriteCommand::AskPayload(_))
        ));
        assert!(matches!(
            writer.write_queue.pop(),
            Some(WriteCommand::Payload(_))
        ));
        for _ in 0..2 {
            assert!(matches!(
                writer.immediate_write_queue.pop(),
                Some(WriteCommand::ImmediatePayload(_))
            ));
        }
        writer.shutdown_signal.store(true, Ordering::Release);
        for result in [
            writer.enqueue_write(frame()).await,
            writer.enqueue_ask_write(frame()).await,
            writer.enqueue_immediate_write(frame()).await,
            writer.enqueue_write_nonblocking(frame()),
            writer.enqueue_immediate_write_nonblocking(frame()),
        ] {
            assert!(matches!(result, Err(GossipError::Shutdown)));
        }
        assert_eq!(writer.sequence_counter.load(Ordering::Relaxed), before + 5);
        task.abort();
        let _ = task.await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn qa_mixed_ordinary_batch_observes_shutdown_when_peer_stops_reading() {
        use tokio::io::AsyncReadExt;
        let (client, mut peer) = tokio::io::duplex(64);
        let (writer, mut task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9989".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let payload = bytes::Bytes::from(vec![0; 8192]);
        let header = crate::framing::try_write_ask_response_header(
            crate::MessageType::Response,
            1,
            payload.len(),
        )
        .unwrap();
        let mut frame = Vec::from(&header[..16]);
        frame.extend_from_slice(&payload);
        writer
            .enqueue_write_nonblocking(WritePayload::Single(frame.into()))
            .unwrap();
        writer
            .enqueue_write_nonblocking(WritePayload::HeaderInline {
                header,
                header_len: 16,
                payload,
            })
            .unwrap();
        let mut prefix = [0; 1];
        tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut prefix))
            .await
            .unwrap()
            .unwrap();
        writer.shutdown();
        let exited = tokio::time::timeout(Duration::from_secs(2), &mut task)
            .await
            .is_ok();
        if !exited {
            task.abort();
            let _ = task.await;
        }
        assert!(
            exited,
            "mixed ordinary write is stuck inside an unbounded write and cannot observe shutdown"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn qa_header_inline32_then_direct_ask_keeps_enqueue_order() {
        use tokio::io::AsyncReadExt;
        let (client, mut peer) = tokio::io::duplex(4096);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:39923".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let actor_payload = bytes::Bytes::from_static(b"first-inline32");
        let actor_header = crate::framing::try_write_actor_ask_header_with_request_id(
            1,
            7,
            9,
            actor_payload.len(),
            None,
        )
        .unwrap();
        let direct_payload = bytes::Bytes::from_static(b"second-direct");
        let direct_header =
            crate::framing::try_write_direct_ask_header(2, 11, direct_payload.len()).unwrap();
        writer
            .enqueue_write_nonblocking(WritePayload::HeaderInline32 {
                header: actor_header,
                payload: actor_payload.clone(),
            })
            .unwrap();
        writer
            .enqueue_write_nonblocking(WritePayload::DirectAskInline {
                header: direct_header,
                payload: direct_payload.clone(),
            })
            .unwrap();
        let mut buf = Vec::new();
        let expected =
            actor_header.len() + actor_payload.len() + direct_header.len() + direct_payload.len();
        tokio::time::timeout(Duration::from_secs(2), async {
            while buf.len() < expected {
                let mut tmp = [0u8; 256];
                let n = peer.read(&mut tmp).await.unwrap();
                assert!(n > 0, "peer closed before both frames arrived");
                buf.extend_from_slice(&tmp[..n]);
            }
        })
        .await
        .expect("both frames must be written");
        writer.shutdown();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        let first = crate::framing::decode_control(buf[..4].try_into().unwrap()).unwrap();
        let second_off = 4 + first.body_len;
        let second =
            crate::framing::decode_control(buf[second_off..second_off + 4].try_into().unwrap())
                .unwrap();
        assert_eq!(
            (first.kind, second.kind),
            (
                crate::framing::WireKind::ActorAsk,
                crate::framing::WireKind::DirectAsk
            ),
            "HeaderInline32 must leave the wire before a later DirectAskInline"
        );
    }

    #[test]
    fn take_ordinary_kind_switch_chunks_keeps_ordinary_frames_first() {
        let mut write_chunks = vec![bytes::Bytes::from_static(b"ordinary-first")];
        let mut inline32_headers = vec![[7u8; 32]];
        let mut inline32_payloads = vec![bytes::Bytes::from_static(b"inline32-second")];
        let mut direct_ask_headers = vec![[9u8; 16]];
        let mut direct_ask_payloads = vec![bytes::Bytes::from_static(b"direct-third")];
        let flush = super::take_ordinary_kind_switch_chunks(
            &mut write_chunks,
            &mut inline32_headers,
            &mut inline32_payloads,
            &mut direct_ask_headers,
            &mut direct_ask_payloads,
        );
        assert_eq!(
            flush.iter().map(|chunk| chunk.as_ref()).collect::<Vec<_>>(),
            vec![
                b"ordinary-first".as_ref(),
                [7u8; 32].as_ref(),
                b"inline32-second".as_ref(),
                [9u8; 16].as_ref(),
                b"direct-third".as_ref(),
            ],
            "ordinary write_chunks were enqueued before the fixed-header batches"
        );
        assert!(write_chunks.is_empty());
        assert!(inline32_headers.is_empty());
        assert!(direct_ask_headers.is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn qa_ordinary_single_then_inline32_keeps_enqueue_order() {
        use tokio::io::AsyncReadExt;
        let (client, mut peer) = tokio::io::duplex(4096);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:39924".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let gossip_payload = bytes::Bytes::from_static(b"ordinary-single");
        let gossip_header =
            crate::framing::try_write_gossip_frame_prefix(gossip_payload.len()).unwrap();
        let mut gossip_frame = Vec::from(gossip_header.as_slice());
        gossip_frame.extend_from_slice(&gossip_payload);
        let actor_payload = bytes::Bytes::from_static(b"later-inline32");
        let actor_header = crate::framing::try_write_actor_ask_header_with_request_id(
            1,
            7,
            9,
            actor_payload.len(),
            None,
        )
        .unwrap();
        writer
            .enqueue_write_nonblocking(WritePayload::Single(gossip_frame.into()))
            .unwrap();
        writer
            .enqueue_write_nonblocking(WritePayload::HeaderInline32 {
                header: actor_header,
                payload: actor_payload.clone(),
            })
            .unwrap();
        let mut buf = Vec::new();
        let expected =
            gossip_header.len() + gossip_payload.len() + actor_header.len() + actor_payload.len();
        tokio::time::timeout(Duration::from_secs(2), async {
            while buf.len() < expected {
                let mut tmp = [0u8; 256];
                let n = peer.read(&mut tmp).await.unwrap();
                assert!(n > 0, "peer closed before both frames arrived");
                buf.extend_from_slice(&tmp[..n]);
            }
        })
        .await
        .expect("both frames must be written");
        writer.shutdown();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        let first = crate::framing::decode_control(buf[..4].try_into().unwrap()).unwrap();
        let second_off = 4 + first.body_len;
        let second =
            crate::framing::decode_control(buf[second_off..second_off + 4].try_into().unwrap())
                .unwrap();
        assert_eq!(
            (first.kind, second.kind),
            (
                crate::framing::WireKind::Gossip,
                crate::framing::WireKind::ActorAsk
            ),
            "ordinary Single must leave the wire before a later HeaderInline32"
        );
    }

    struct PayloadOwner {
        bytes: Vec<u8>,
        dropped: Arc<AtomicUsize>,
    }
    impl AsRef<[u8]> for PayloadOwner {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    impl Drop for PayloadOwner {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn qa_closed_retained_handle_releases_unsent_payloads() {
        let (client, _peer) = tokio::io::duplex(64);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9988".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let dropped = Arc::new(AtomicUsize::new(0));
        for _ in 0..32 {
            let bytes = bytes::Bytes::from_owner(PayloadOwner {
                bytes: vec![0; 1024],
                dropped: dropped.clone(),
            });
            let header = crate::framing::try_write_ask_response_header(
                crate::MessageType::Response,
                1,
                bytes.len(),
            )
            .unwrap();
            writer
                .enqueue_write_nonblocking(WritePayload::HeaderInline {
                    header,
                    header_len: 16,
                    payload: bytes,
                })
                .unwrap();
        }
        writer.shutdown();
        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .unwrap()
            .unwrap();
        let released_at_exit = dropped.load(Ordering::SeqCst);
        drop(writer);
        assert_eq!(
            released_at_exit, 32,
            "closed cached handles must not retain undeliverable payloads"
        );
    }
}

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

/// Truly lock-free streaming handle with dedicated background writer
#[derive(Clone)]
pub struct LockFreeStreamHandle {
    /// Unique per-handle id used to ignore disconnect callbacks from stale connections.
    instance_id: u64,
    /// Lifecycle ownership for exactly-once failure cleanup. Shared by every
    /// handle clone and the IO task's exit guard, so completed dedup state can
    /// be reclaimed when this physical stream is truly gone.
    failure_lifecycle: Arc<crate::registry::FailureLifecycleOwner>,
    addr: SocketAddr,
    channel_id: ChannelId,
    sequence_counter: Arc<AtomicUsize>,
    /// Direction-local stream IDs. IDs never wrap on a live connection.
    next_stream_id: Arc<AtomicU32>,
    bytes_written: Arc<AtomicUsize>, // This tracks actual TCP bytes written
    /// Dedicated progress notifier for `wait_until_bytes_written`, gated by
    /// `bytes_written_waiters` so steady-state write batches do not lock
    /// `exit_notify` or wake parked `wait_for_exit()` tasks (`REM-POOL-P1-05`).
    bytes_written_notify: Arc<Notify>,
    bytes_written_waiters: Arc<AtomicUsize>,
    shutdown_signal: Arc<AtomicBool>,
    exit_flag: Arc<AtomicBool>,
    exit_notify: Arc<Notify>,
    /// Incremented by the IO task whenever any inbound bytes or frame progress
    /// is read from the peer stream. Used by bounded incumbent liveness probes.
    inbound_activity_counter: Arc<std::sync::atomic::AtomicU64>,
    inbound_activity_notify: Arc<Notify>,
    liveness_probe_waiters: Arc<AtomicUsize>,
    /// Set by a caller that is authoritatively retiring THIS instance while
    /// its `correlation` tracker is still shared with a live sibling
    /// instance for the same peer (see
    /// `LockFreeConnection::abort_tasks_keep_correlation`). The IO task's
    /// `ExitGuard` checks this before its own peer/addr-based supersession
    /// inference, which can otherwise lag the caller's already-published
    /// decision by a check-then-act window.
    known_superseded: Arc<AtomicBool>,
    /// True once the IO task ended for an expected reason (peer close between
    /// frames, or a completed local graceful close).
    orderly_exit: Arc<AtomicBool>,
    flush_pending: Arc<AtomicBool>,
    /// Atomic flag for coordinating streaming mode. Read by the IO task and
    /// `is_streaming_active` as a cheap observability signal; the actual mutual
    /// exclusion is enforced by `stream_gate`. True while a stream's frames
    /// are being queued onto the wire (gate held); an ask that has finished
    /// queueing its frames releases the gate and clears this flag *before*
    /// awaiting its response (T3, 2026-07-17 QA).
    streaming_active: Arc<AtomicBool>,
    /// ACTOR_REM_2 R16e: single-permit gate serializing `stream_large_message` /
    /// `stream_response` on this handle. Losers park on the permit instead of
    /// busy-spinning a failed CAS + `yield_now` for the winner's entire stream
    /// duration (which starved the loser and burned a scheduler slot per poll).
    stream_gate: Arc<tokio::sync::Semaphore>,
    /// Outbound route bindings for this exact transport instance. The gate
    /// keeps a newly enqueued RouteBind immediately ahead of its first ask.
    outbound_routes: Arc<crate::route_interning::OutboundRouteTable>,
    route_bind_gate: Arc<tokio::sync::Mutex<()>>,
    /// Lock-free write queue for payload writes
    write_queue: Arc<WriteQueue>,
    /// Reserved lock-free queue for latency-critical control replies. This is
    /// intentionally independent from `write_queue`: ordinary traffic must
    /// not consume the admission capacity needed for a control-plane reply.
    immediate_write_queue: Arc<WriteQueue>,
    /// Bounded streaming command queue for background task.
    streaming_queue: Arc<StreamingQueue>,
    /// Bounded out-of-band stream-abort table drained by the IO writer task.
    aborted_streams: Arc<AbortedStreams>,
    /// Bounded counter of detached streaming-reply tasks currently in flight on
    /// this connection so `io_task` never blocks on `stream_gate` /
    /// `streaming_queue` and reply floods immediately NACK with backpressure.
    inflight_streaming_replies: Arc<AtomicUsize>,
    /// Bounded lease records whose delivery is owned by this IO task.
    reply_slots: Arc<crate::connection_pool::reply_slots::ReplySlots>,
    /// Buffer configuration that determines sizes and thresholds
    buffer_config: BufferConfig,
    /// Max allowed frame payload size (msg_len, excluding 4-byte length prefix).
    ///
    /// This comes from the registry config and is used to bound streaming chunk sizes so
    /// streaming frames themselves never exceed the reader limit.
    max_message_size: usize,
    /// Optional schema/version hash for protocol guardrails.
    schema_hash: Option<u64>,
    /// Gates `write_routed_actor_ask` (and so `RouteBind`) behind a fresh
    /// outbound connection's own identifying `FullSync` being enqueued
    /// first. `true` (not gated) for every handle by default; only
    /// `finalize_new_outbound_connection` ever arms this via
    /// `begin_identify_gate`, immediately after construction and before
    /// the handle is shared with anything that could enqueue onto it.
    identify_ready: Arc<AtomicBool>,
    /// Test hook. Fired inside [`Self::wait_for_exit`]'s loop after
    /// observing `exit_flag` still clear but before awaiting the
    /// notification, so a test can land a concurrent exit (`exit_flag`
    /// store + `notify_waiters`) deterministically in that exact window
    /// instead of racing for it — same technique as `OutboundDialGate`'s
    /// `race_hook`. `Arc`-wrapped (unlike `OutboundDialGate`'s own,
    /// non-`Clone` field) so every `#[derive(Clone)]` copy of this handle
    /// shares the one hook, matching how `exit_flag`/`exit_notify` are
    /// already shared.
    #[cfg(test)]
    wait_for_exit_race_hook: Arc<std::sync::Mutex<Option<Box<dyn Fn() + Send + Sync>>>>,
}

impl LockFreeStreamHandle {
    fn next_instance_id() -> u64 {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        NEXT_ID.fetch_add(1, Ordering::Relaxed)
    }

    /// Reserve the identity of a physical stream before TLS-side ownership
    /// admission runs. The same id is supplied to `new_with_instance_id`, so
    /// a certificate claim and the eventual IO task share one lifecycle
    /// identity.
    pub(crate) fn allocate_instance_id() -> u64 {
        Self::next_instance_id()
    }

    pub fn instance_id(&self) -> u64 {
        self.instance_id
    }

    pub(crate) fn closed_signal(&self) -> (Arc<AtomicBool>, Arc<Notify>) {
        (Arc::clone(&self.exit_flag), Arc::clone(&self.exit_notify))
    }

    /// Current inbound-activity counter observed by this stream's IO task.
    pub(crate) fn inbound_activity_counter(&self) -> u64 {
        self.inbound_activity_counter.load(Ordering::SeqCst)
    }

    /// Wait up to `timeout` for any inbound wire progress on this stream after
    /// `before_counter`, returning `false` if the stream exits or stays silent.
    pub(crate) async fn wait_for_inbound_activity_since(
        &self,
        before_counter: u64,
        timeout: std::time::Duration,
    ) -> bool {
        if self.exit_flag.load(Ordering::Acquire) {
            return false;
        }
        if self.inbound_activity_counter.load(Ordering::SeqCst) != before_counter {
            return true;
        }

        struct WaiterGuard(Arc<AtomicUsize>);
        impl Drop for WaiterGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        // Dekker store-load ordering with the IO task's `inbound_activity_counter`
        // increment + `liveness_probe_waiters` check requires `SeqCst` on both sides.
        self.liveness_probe_waiters.fetch_add(1, Ordering::SeqCst);
        let _guard = WaiterGuard(Arc::clone(&self.liveness_probe_waiters));

        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let activity_notified = self.inbound_activity_notify.notified();
            tokio::pin!(activity_notified);
            activity_notified.as_mut().enable();

            let exit_notified = self.exit_notify.notified();
            tokio::pin!(exit_notified);
            exit_notified.as_mut().enable();

            if self.exit_flag.load(Ordering::Acquire) {
                return false;
            }
            if self.inbound_activity_counter.load(Ordering::SeqCst) != before_counter {
                return true;
            }

            tokio::select! {
                _ = activity_notified => {
                    if self.inbound_activity_counter.load(Ordering::SeqCst) != before_counter {
                        return true;
                    }
                }
                _ = exit_notified => {
                    if self.exit_flag.load(Ordering::Acquire) {
                        return false;
                    }
                }
                _ = tokio::time::sleep_until(deadline) => {
                    return self.inbound_activity_counter.load(Ordering::SeqCst) != before_counter
                        && !self.exit_flag.load(Ordering::Acquire);
                }
            }
        }
    }

    pub(crate) fn failure_lifecycle_owner(&self) -> Arc<crate::registry::FailureLifecycleOwner> {
        self.failure_lifecycle.clone()
    }

    pub(crate) fn reply_slots(&self) -> Arc<crate::connection_pool::reply_slots::ReplySlots> {
        Arc::clone(&self.reply_slots)
    }

    /// Confirm that the IO owner advanced through an enqueued identifying
    /// frame, or fail if the physical stream exits first. Uses a dedicated
    /// `bytes_written_notify` gated by `bytes_written_waiters` (Dekker `SeqCst`
    /// pairing) so steady-state write turns never wake `exit_notify` waiters.
    pub(crate) async fn wait_until_bytes_written(&self, minimum: usize) -> Result<()> {
        if self.bytes_written.load(Ordering::Acquire) >= minimum {
            return Ok(());
        }
        if self.exit_flag.load(Ordering::Acquire) {
            return Err(GossipError::ConnectionClosed(self.addr));
        }

        struct WaiterGuard(Arc<AtomicUsize>);
        impl Drop for WaiterGuard {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        self.bytes_written_waiters.fetch_add(1, Ordering::SeqCst);
        let _guard = WaiterGuard(Arc::clone(&self.bytes_written_waiters));

        loop {
            let written_notified = self.bytes_written_notify.notified();
            tokio::pin!(written_notified);
            written_notified.as_mut().enable();

            let exit_notified = self.exit_notify.notified();
            tokio::pin!(exit_notified);
            exit_notified.as_mut().enable();

            std::sync::atomic::fence(Ordering::SeqCst);
            if self.bytes_written.load(Ordering::Acquire) >= minimum {
                return Ok(());
            }
            if self.exit_flag.load(Ordering::Acquire) {
                return Err(GossipError::ConnectionClosed(self.addr));
            }

            tokio::select! {
                _ = written_notified => {}
                _ = exit_notified => {}
            }
        }
    }

    /// Arm the identify gate: `write_routed_actor_ask` on this handle will
    /// park in `Self::wait_until_identified` until [`Self::mark_identified`]
    /// is called. Only ever called by `finalize_new_outbound_connection`,
    /// immediately after construction and before this handle is shared with
    /// anything that could enqueue onto it -- so there is no window in
    /// which a caller could observe the default (not gated) state and race
    /// ahead of the arm.
    pub(crate) fn begin_identify_gate(&self) {
        self.identify_ready.store(false, Ordering::Release);
    }

    /// Signal that this connection's identifying frame has been enqueued.
    /// Wakes any `write_routed_actor_ask` parked in
    /// `Self::wait_until_identified` so it can now enqueue behind it.
    pub(crate) fn mark_identified(&self) {
        self.identify_ready.store(true, Ordering::Release);
        self.exit_notify.notify_waiters();
    }

    /// Park until this handle is either identified or dead. A freshly
    /// gated outbound connection's `write_routed_actor_ask` -- and so its
    /// `RouteBind` -- must never reach the write queue ahead of the
    /// identifying frame; this is the wait side of that guarantee, keyed on
    /// the exact same `exit_notify` every teardown path (`abort_tasks`,
    /// the IO task's own `ExitGuard`) already wakes on, so a connection
    /// that fails or tears down before ever being identified wakes any
    /// waiter with an error instead of hanging it forever. Returns
    /// immediately for every handle except one gated by
    /// [`Self::begin_identify_gate`] that has not yet been identified.
    async fn wait_until_identified(&self) -> Result<()> {
        loop {
            // Subscribe before checking: a `notify_waiters()` that lands
            // between the check and a bare `.await` would otherwise be
            // missed. `Notified` created here observes any notification
            // from this point on, even one delivered before it is polled.
            let notified = self.exit_notify.notified();
            if self.identify_ready.load(Ordering::Acquire) {
                return Ok(());
            }
            if self.exit_flag.load(Ordering::Acquire) {
                return Err(GossipError::ConnectionClosed(self.addr));
            }
            notified.await;
        }
    }

    fn allocate_stream_id(&self) -> Result<u32> {
        // R-5: per-handle stream ids take the ODD partition (1, 3, 5, ...) —
        // disjoint from the process-global direct-response allocator's EVEN
        // ids — so a direct streaming response and a handle-initiated stream on
        // the same connection can never collide on `stream_id` (a collision
        // keys two live streams to one id and tears the connection down as a
        // duplicate start).
        //
        // A CAS loop (not fetch_add) so exhaustion shuts the connection down at
        // the u32::MAX sentinel WITHOUT wrapping the counter back to 1 — a wrap
        // would hand out id 1 again on a still-live connection (stream-id
        // reuse). u32::MAX is the odd sentinel (never handed out); the last id
        // returned is u32::MAX - 2. Each odd id is handed out at most once.
        loop {
            let current = self.next_stream_id.load(Ordering::Acquire);
            if current == u32::MAX {
                self.signal_shutdown();
                return Err(GossipError::Shutdown);
            }
            // current is odd and in [1, u32::MAX - 2]; +2 stays odd and <= u32::MAX.
            let next = current + 2;
            if self
                .next_stream_id
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                return Ok(current);
            }
        }
    }

    /// Create a new lock-free streaming handle with background writer task
    ///
    /// Returns the handle, the spawned IO task, and an optional reader task.
    pub fn new<S>(
        stream: S,
        addr: SocketAddr,
        channel_id: ChannelId,
        buffer_config: BufferConfig,
        schema_hash: Option<u64>,
        read_context: Option<ReadContext>,
    ) -> (Self, JoinHandle<()>, Option<JoinHandle<()>>)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        Self::new_with_instance_id(
            stream,
            addr,
            channel_id,
            buffer_config,
            schema_hash,
            read_context,
            Self::next_instance_id(),
            false,
        )
    }

    pub(crate) fn new_with_instance_id<S>(
        stream: S,
        addr: SocketAddr,
        channel_id: ChannelId,
        buffer_config: BufferConfig,
        schema_hash: Option<u64>,
        read_context: Option<ReadContext>,
        instance_id: u64,
        identify_gated: bool,
    ) -> (Self, JoinHandle<()>, Option<JoinHandle<()>>)
    where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let shutdown_signal = Arc::new(AtomicBool::new(false));
        let streaming_active = Arc::new(AtomicBool::new(false));
        let stream_gate = Arc::new(tokio::sync::Semaphore::new(1));
        let inflight_streaming_replies = Arc::new(AtomicUsize::new(0));
        let outbound_routes = Arc::new(crate::route_interning::OutboundRouteTable::new());
        let route_bind_gate = Arc::new(tokio::sync::Mutex::new(()));
        let flush_pending = Arc::new(AtomicBool::new(false));
        let exit_flag = Arc::new(AtomicBool::new(false));
        let exit_notify = Arc::new(Notify::new());
        let inbound_activity_counter = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let inbound_activity_notify = Arc::new(Notify::new());
        let liveness_probe_waiters = Arc::new(AtomicUsize::new(0));
        let known_superseded = Arc::new(AtomicBool::new(false));
        let identify_ready = Arc::new(AtomicBool::new(!identify_gated));
        // Set by the IO task when it ends for an expected reason (the peer
        // closed between frames, or a local graceful shutdown completed), so
        // exit logging can tell it from a fault.
        let orderly_exit = Arc::new(AtomicBool::new(false));

        // Create shared counter for actual TCP bytes written
        let bytes_written = Arc::new(AtomicUsize::new(0));
        let bytes_written_notify = Arc::new(Notify::new());
        let bytes_written_waiters = Arc::new(AtomicUsize::new(0));

        // Keep immediate control replies in a separate bounded queue. Normal
        // traffic can saturate its own queue without rejecting a critical reply.
        let write_queue = WriteQueue::new(buffer_config.write_queue_capacity(), addr);
        let immediate_write_queue = WriteQueue::new(128, addr);
        let streaming_queue = StreamingQueue::new(buffer_config.write_queue_capacity(), addr);
        let aborted_streams = AbortedStreams::new();
        let next_stream_id = Arc::new(AtomicU32::new(1));
        let reply_slots = crate::connection_pool::reply_slots::ReplySlots::new(
            instance_id,
            addr,
            exit_notify.clone(),
        );
        let failure_lifecycle = crate::registry::FailureLifecycleOwner::new(instance_id);

        let max_message_size = read_context
            .as_ref()
            .map(|ctx| ctx.max_message_size)
            .unwrap_or(MASTER_BUFFER_SIZE);

        // REMOTE-P0-4: construct `ExitGuard` synchronously BEFORE `tokio::spawn`
        // and move it into the spawned future's closure capture so aborting the
        // task before its first poll (e.g. during simultaneous-dial tie-break)
        // still runs `ExitGuard::drop` to release Verified address claims and
        // close/reclaim queues and reply slots.
        let exit_guard = StreamIoExitGuard {
            flag: exit_flag.clone(),
            notify: exit_notify.clone(),
            write_queue: write_queue.clone(),
            immediate_write_queue: immediate_write_queue.clone(),
            streaming_queue: streaming_queue.clone(),
            aborted_streams: aborted_streams.clone(),
            reply_slots: reply_slots.clone(),
            response_correlation: read_context
                .as_ref()
                .and_then(|ctx| ctx.response_correlation.clone()),
            registry_weak: read_context.as_ref().map(|ctx| ctx.registry_weak.clone()),
            peer_addr: read_context.as_ref().map(|ctx| ctx.peer_addr),
            peer_id: read_context.as_ref().and_then(|ctx| ctx.peer_id.clone()),
            session_source: read_context.as_ref().map(|ctx| ctx.session_source),
            instance_id,
            known_superseded: known_superseded.clone(),
            orderly_exit: orderly_exit.clone(),
            failure_lifecycle: failure_lifecycle.clone(),
        };

        // Spawn background writer task with exclusive TCP access - NO MUTEX!
        let writer_handle = {
            let shutdown_signal = shutdown_signal.clone();
            let bytes_written_for_task = bytes_written.clone();
            let bytes_written_notify_for_task = bytes_written_notify.clone();
            let bytes_written_waiters_for_task = bytes_written_waiters.clone();
            let streaming_active_for_task = streaming_active.clone();
            let flush_pending_for_task = flush_pending.clone();
            let exit_notify_for_task = exit_notify.clone();
            let inbound_activity_counter_for_task = inbound_activity_counter.clone();
            let inbound_activity_notify_for_task = inbound_activity_notify.clone();
            let liveness_probe_waiters_for_task = liveness_probe_waiters.clone();
            let orderly_exit_for_task = orderly_exit.clone();
            let identify_ready_for_task = identify_ready.clone();
            let writer_addr = addr;
            let writer_channel_id = channel_id;
            let write_queue = write_queue.clone();
            let immediate_write_queue = immediate_write_queue.clone();
            let streaming_queue = streaming_queue.clone();
            let aborted_streams = aborted_streams.clone();
            let reply_slots = reply_slots.clone();
            let next_stream_id = next_stream_id.clone();
            let streaming_threshold = buffer_config.streaming_threshold();

            tokio::spawn(async move {
                let exit_guard = exit_guard;
                info!(
                    addr = %writer_addr,
                    channel_id = ?writer_channel_id,
                    "🚀 Background writer task started"
                );
                Self::io_task(
                    stream,
                    shutdown_signal,
                    bytes_written_for_task,
                    bytes_written_notify_for_task,
                    bytes_written_waiters_for_task,
                    flush_pending_for_task,
                    streaming_active_for_task,
                    write_queue,
                    immediate_write_queue,
                    streaming_queue,
                    aborted_streams,
                    reply_slots,
                    streaming_threshold,
                    next_stream_id,
                    read_context,
                    instance_id,
                    exit_guard.flag.clone(),
                    exit_notify_for_task,
                    inbound_activity_counter_for_task,
                    inbound_activity_notify_for_task,
                    liveness_probe_waiters_for_task,
                    identify_ready_for_task,
                    orderly_exit_for_task.clone(),
                )
                .await;
                drop(exit_guard);
                if orderly_exit_for_task.load(Ordering::Acquire) {
                    debug!(
                        addr = %writer_addr,
                        channel_id = ?writer_channel_id,
                        "background writer task exited after an orderly close"
                    );
                } else {
                    // CRITICAL: Log when writer exits - this helps diagnose silent writer deaths
                    warn!(
                        addr = %writer_addr,
                        channel_id = ?writer_channel_id,
                        "⚠️ Background writer task EXITED - no more writes possible on this connection!"
                    );
                }
            })
        };

        (
            Self {
                instance_id,
                failure_lifecycle,
                addr,
                channel_id,
                sequence_counter: Arc::new(AtomicUsize::new(0)),
                next_stream_id,
                bytes_written, // This now tracks actual TCP bytes written
                bytes_written_notify,
                bytes_written_waiters,
                shutdown_signal,
                flush_pending,
                exit_flag,
                exit_notify,
                inbound_activity_counter,
                inbound_activity_notify,
                liveness_probe_waiters,
                known_superseded,
                orderly_exit,
                streaming_active,
                stream_gate,
                outbound_routes,
                route_bind_gate,
                write_queue,
                immediate_write_queue,
                streaming_queue,
                aborted_streams,
                inflight_streaming_replies,
                reply_slots,
                buffer_config,
                max_message_size,
                schema_hash,
                identify_ready,
                #[cfg(test)]
                wait_for_exit_race_hook: Arc::new(std::sync::Mutex::new(None)),
            },
            writer_handle,
            None,
        )
    }

    /// Single IO task - owns the TLS stream for both read and write.
    /// OPTIMIZED FOR MAXIMUM THROUGHPUT - NO MUTEX NEEDED!
    #[allow(clippy::too_many_arguments)]
    async fn io_task<S>(
        stream: S,
        shutdown_signal: Arc<AtomicBool>,
        bytes_written_counter: Arc<AtomicUsize>, // Track ALL bytes written to TCP
        bytes_written_notify: Arc<Notify>,
        bytes_written_waiters: Arc<AtomicUsize>,
        flush_pending: Arc<AtomicBool>,
        streaming_active: Arc<AtomicBool>,
        write_queue: Arc<WriteQueue>,
        immediate_write_queue: Arc<WriteQueue>,
        streaming_queue: Arc<StreamingQueue>,
        aborted_streams: Arc<AbortedStreams>,
        reply_slots: Arc<crate::connection_pool::reply_slots::ReplySlots>,
        streaming_threshold: usize,
        next_stream_id: Arc<AtomicU32>,
        read_context: Option<ReadContext>,
        instance_id: u64,
        exit_flag: Arc<AtomicBool>,
        exit_notify: Arc<Notify>,
        inbound_activity_counter: Arc<std::sync::atomic::AtomicU64>,
        inbound_activity_notify: Arc<Notify>,
        liveness_probe_waiters: Arc<AtomicUsize>,
        identify_ready: Arc<AtomicBool>,
        orderly_exit: Arc<AtomicBool>,
    ) where
        S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        // CRITICAL_PATH: owner-batched send queue + vectored TLS writes.

        fn read_batch_limit_for(result: &crate::handle::MessageReadResult) -> usize {
            match result {
                crate::handle::MessageReadResult::Actor { msg_type, .. }
                    if *msg_type == crate::MessageType::ActorAsk as u8 =>
                {
                    ASK_READ_BATCH_LIMIT
                }
                crate::handle::MessageReadResult::DirectAsk { .. }
                | crate::handle::MessageReadResult::DirectResponse { .. }
                | crate::handle::MessageReadResult::Response { .. } => ASK_READ_BATCH_LIMIT,
                _ => READ_BATCH_LIMIT,
            }
        }

        /// Inline-budget / streaming-queue admission for an already-read ask.
        ///
        /// Streaming-queue full always NACKs: that work cannot be written until
        /// a different queue drains. Inline-budget exhaustion defers the ask so
        /// a parked write can free budget — a healthy finite burst must complete
        /// rather than be NACKed in the same turn that parked its responses.
        /// Overflow of the deferred-ask deque still NACKs when the NACK queue
        /// has room; otherwise the ask is retained.
        enum AskBudgetAction {
            Dispatch,
            Nack,
            Defer,
        }

        fn ask_budget_action(
            is_ask: bool,
            streaming_full: bool,
            budget_exhausted: bool,
            deferred_bytes_exceeded: bool,
        ) -> AskBudgetAction {
            if !is_ask {
                return AskBudgetAction::Dispatch;
            }
            if streaming_full {
                return AskBudgetAction::Nack;
            }
            if !budget_exhausted {
                return AskBudgetAction::Dispatch;
            }
            if deferred_bytes_exceeded {
                return AskBudgetAction::Nack;
            }
            // A healthy finite burst must complete rather than be NACKed on a
            // momentary TCP-window stall. Overflow of `deferred_asks` (count
            // or byte budget) still NACKs; streaming-queue full still NACKs.
            AskBudgetAction::Defer
        }

        /// Park an already-read ask until budget or NACK-queue room exists.
        /// A bounded deque keeps the last unread socket frames from sitting
        /// in the duplex forever when `PENDING_ASK_NACK_CAP` is full.
        fn take_deferred_if_budget_allows(
            slot: &mut std::collections::VecDeque<crate::handle::MessageReadResult>,
            pending_ordinary_write: &Option<PendingOrdinaryWrite>,
            response_batch: &ResponseBatch,
        ) -> Option<crate::handle::MessageReadResult> {
            if inline_response_budget_exhausted(pending_ordinary_write, response_batch) {
                return None;
            }
            slot.pop_front()
        }

        let perf = if IoPerfCounters::enabled() {
            Some(IoPerfCounters::global())
        } else {
            None
        };
        let mut perf_last = Instant::now();
        let perf_interval = perf
            .map(|_| IoPerfCounters::interval())
            .unwrap_or_else(|| Duration::from_secs(1));
        if perf.is_some() {
            if let Some(ctx) = read_context.as_ref() {
                info!(peer = %ctx.peer_addr, "IO PERF enabled");
            } else {
                info!("IO PERF enabled (no read context)");
            }
        }

        let mut stream = stream;

        // Larger batches for higher throughput (reduced syscalls)
        const OWNER_BATCH_SIZE: usize = 64;
        const READ_BATCH_LIMIT: usize = 2048;
        const ASK_READ_BATCH_LIMIT: usize = 8192;
        // Large stream slices yield to the normal queue and socket read side.
        const STREAM_ACTIVE_WRITE_BATCH: usize = 16;
        // Drain a bounded priority burst before regular traffic. Admission is
        // reserved by `immediate_write_queue`; this budget preserves regular
        // traffic progress if control replies arrive continuously.
        const IMMEDIATE_WRITE_BATCH: usize = 8;

        let mut bytes_since_flush = 0;

        // Pre-allocate reusable buffers to avoid allocations in the hot loop
        let mut write_chunks: Vec<bytes::Bytes> = Vec::with_capacity(OWNER_BATCH_SIZE * 2);
        let mut owner_batch: Vec<WriteCommand> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut direct_ask_headers: Vec<[u8; 16]> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut direct_ask_payloads: Vec<bytes::Bytes> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut inline32_headers: Vec<[u8; 32]> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut inline32_payloads: Vec<bytes::Bytes> = Vec::with_capacity(OWNER_BATCH_SIZE);
        let mut inline32_bytes = 0usize;
        let mut response_batch = ResponseBatch::new(READ_BATCH_LIMIT);
        let mut pending_cmd: Option<WriteCommand> = None;
        let mut pending_immediate_cmd: Option<WriteCommand> = None;
        let mut pending_stream_cmd: Option<PendingStreamingCommand> = None;
        let mut pending_ordinary_write: Option<PendingOrdinaryWrite> = None;
        let mut deferred_asks: std::collections::VecDeque<crate::handle::MessageReadResult> =
            std::collections::VecDeque::new();
        let mut stalled_incoming: Option<crate::handle::MessageReadResult> = None;
        let mut leftover_commands: Vec<WriteCommand> = Vec::new();
        // A local response that just completed a frame yields here instead of
        // being forced ahead of shared streaming work. Keeping the pending
        // command out of `LocalStreamingQueue` preserves its in-flight byte
        // accounting while allowing the source scheduler to alternate.
        // Bounded by RESUMABLE_STREAM_COMMAND_CAP: every queued item belongs
        // to either the fixed reply-slot set or the bounded local response
        // command set. Shared producer commands never enter this queue.
        let mut yielded_stream_cmd: std::collections::VecDeque<PendingStreamingCommand> =
            std::collections::VecDeque::with_capacity(RESUMABLE_STREAM_COMMAND_CAP);
        // Rotate resumed commands, newly activated leases, local responses,
        // and producer-owned shared streams. The selected command remains
        // pending until its current frame completes, so rotation never splices
        // a competing source into a partial frame.
        let mut streaming_rotation = StreamingRotation::new();
        let mut outbound_stream_tracker = OutboundStreamTracker::new();
        let max_message_size = read_context
            .as_ref()
            .map(|ctx| ctx.max_message_size)
            .unwrap_or(STREAM_CHUNK_SIZE);
        let mut local_streaming_queue =
            LocalStreamingQueue::with_response_reserve(max_message_size);
        let mut read_state = read_context.as_ref().map(|_| ReadState::new());
        let mut streaming_state = match read_context
            .as_ref()
            .and_then(|ctx| ctx.streaming_state_handoff.as_ref())
        {
            // R-6: inherit the accept path's first-frame StreamingState so a
            // multi-chunk StreamStart that began as the connection's first
            // frame is continued here, not rejected as "unknown stream_id"
            // against a fresh state. Race the handoff against a shutdown check
            // so a cancelled/errored accept path (or connection shutdown during
            // the wait) cannot hang the IO task forever; the accept path
            // notifies on success AND on its error path, and this loop is the
            // defensive backstop. On shutdown/no-handoff fall back to a fresh
            // state and let the main loop's shutdown check / read error exit.
            Some(handoff) => {
                loop {
                    tokio::select! {
                        _ = handoff.ready.notified() => break,
                        _ = tokio::time::sleep(std::time::Duration::from_millis(50)) => {
                            if shutdown_signal.load(Ordering::Acquire) {
                                break;
                            }
                        }
                    }
                }
                Some(
                    handoff
                        .cell
                        .lock()
                        .ok()
                        .and_then(|mut g| g.take())
                        .unwrap_or_else(crate::protocol::StreamingState::new),
                )
            }
            None => read_context
                .as_ref()
                .map(|_| crate::protocol::StreamingState::new()),
        };
        let mut last_cleanup = std::time::Instant::now();
        // Set on the first streaming slice write that makes zero progress,
        // cleared on any write that does. See `STREAM_WRITE_SLICE_TIMEOUT`.
        // `Flush` attempts never touch this clock -- see
        // `stream_flush_wedged_since` and `STREAM_FLUSH_STUCK_TEARDOWN`.
        let mut stream_write_wedged_since: Option<Instant> = None;
        // Same as `stream_write_wedged_since`, but for `StreamingCommand::Flush`
        // attempts only, against `STREAM_FLUSH_STUCK_TEARDOWN` instead of
        // `STREAM_WRITE_STUCK_TEARDOWN`. See `record_slice_attempt`.
        let mut stream_flush_wedged_since: Option<Instant> = None;
        // Survives across turns: a 250ms bounded write that made no progress
        // is a stalled peer, not a single nowait miss. Reset when any ordinary
        // write actually moves bytes.
        let mut ordinary_write_stalled = false;

        while !shutdown_signal.load(Ordering::Acquire) {
            // A fresh outbound owner must not read peer traffic or write any
            // shared queue before its own identifying FullSync is queued.
            // The finalizer wakes this exact task after placing that frame in
            // the immediate lane; every normal producer may queue meanwhile,
            // but none can reach the wire or trigger a response first.
            if !identify_ready.load(Ordering::Acquire) {
                let notified = exit_notify.notified();
                if !identify_ready.load(Ordering::Acquire)
                    && !shutdown_signal.load(Ordering::Acquire)
                {
                    notified.await;
                }
                continue;
            }

            let mut total_bytes_written = 0;
            let mut did_work = false;
            let mut ordinary_write_blocked = false;
            let mut wrote_ask_payload = false;
            let mut wrote_actor_responses = false;
            let mut wrote_fast_responses = false;
            // A partial streaming *or ordinary* frame owns the wire. Response
            // batches accumulated while it is in flight must survive into the
            // turn that completes that frame; clearing them here would silently
            // drop responses that were intentionally deferred.
            if pending_stream_cmd.is_none() && pending_ordinary_write.is_none() {
                if let Err(e) =
                    park_ask_response_batch(&mut pending_ordinary_write, &mut response_batch)
                {
                    warn!(
                        peer = ?read_context.as_ref().map(|c| c.peer_addr),
                        error = %e,
                        "Failed to park response batch"
                    );
                    return;
                }
            }
            if pending_stream_cmd.is_none() && pending_ordinary_write.is_none() {
                response_batch.clear();
            }

            // Complete one bounded piece of the current frame before handling
            // normal writes and inbound reads. A partial frame stays ahead of
            // every other streaming command, preserving wire framing.
            if let Some(pending) = pending_stream_cmd.as_ref()
                && pending.offset == 0
            {
                let pending_id = pending_command_stream_id(Some(pending));
                match outbound_stream_tracker.should_skip_queued_command_with_queue(
                    &aborted_streams,
                    &pending.command,
                    Some(&streaming_queue),
                    pending_id,
                ) {
                    Ok(true) => {
                        let skipped = pending_stream_cmd.take().expect("checked above");
                        if skipped.from_shared_queue {
                            streaming_queue.notify_space();
                        }
                        outbound_stream_tracker.prune_retired(Some(&streaming_queue), None);
                    }
                    Ok(false) => {}
                    Err(SuppressionTableOverflow) => {
                        warn!(
                            peer = ?read_context.as_ref().map(|c| c.peer_addr),
                            "outbound stream suppression table overflow; retiring connection"
                        );
                        return;
                    }
                }
            }
            let next_stream = if pending_ordinary_write.is_some() {
                None
            } else if let Some(pending) = pending_stream_cmd.take() {
                Some(pending)
            } else if let Some((stream_id, reason)) = match outbound_stream_tracker
                .take_ready_wire_abort_with_queue(&aborted_streams, Some(&streaming_queue), None)
            {
                Ok(ready) => ready,
                Err(SuppressionTableOverflow) => {
                    warn!(
                        peer = ?read_context.as_ref().map(|c| c.peer_addr),
                        "outbound stream suppression table overflow; retiring connection"
                    );
                    return;
                }
            } {
                Some(PendingStreamingCommand::local(StreamingCommand::Abort {
                    stream_id,
                    reason,
                }))
            } else {
                // Readiness is advisory because producers can race a pop. If
                // that happens, advance the cursor and retry the other lanes;
                // no wakeup or command is lost.
                loop {
                    let has_ready_abort = match outbound_stream_tracker
                        .has_ready_wire_abort_with_queue(
                            &aborted_streams,
                            Some(&streaming_queue),
                            None,
                        ) {
                        Ok(ready) => ready,
                        Err(SuppressionTableOverflow) => {
                            warn!(
                                peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                "outbound stream suppression table overflow; retiring connection"
                            );
                            return;
                        }
                    };
                    let lane = streaming_rotation.choose(
                        !yielded_stream_cmd.is_empty(),
                        !reply_slots.ready.is_empty(),
                        local_streaming_queue.has_pending(),
                        streaming_queue.has_pending() || has_ready_abort,
                    );
                    let Some(lane) = lane else { break None };
                    let pending = match lane {
                        StreamingLane::Resumed => yielded_stream_cmd.pop_front(),
                        StreamingLane::Lease => reply_slots.pop_ready().map(|record| {
                            #[cfg(test)]
                            reply_slots.lease_test_gate().observe_selection();
                            PendingStreamingCommand::local(StreamingCommand::LeasedResponse(
                                Box::new(LeasedResponse {
                                    record,
                                    stage: LeasedResponseStage::Reserved,
                                }),
                            ))
                        }),
                        StreamingLane::Local => local_streaming_queue
                            .pop_front()
                            .map(PendingStreamingCommand::local_response),
                        StreamingLane::Shared => loop {
                            match outbound_stream_tracker.take_ready_wire_abort_with_queue(
                                &aborted_streams,
                                Some(&streaming_queue),
                                None,
                            ) {
                                Ok(Some((stream_id, reason))) => {
                                    break Some(PendingStreamingCommand::local(
                                        StreamingCommand::Abort { stream_id, reason },
                                    ));
                                }
                                Ok(None) => {}
                                Err(SuppressionTableOverflow) => {
                                    warn!(
                                        peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                        "outbound stream suppression table overflow; retiring connection"
                                    );
                                    return;
                                }
                            }
                            let Some(cmd) = streaming_queue.pop() else {
                                outbound_stream_tracker.prune_retired(Some(&streaming_queue), None);
                                break None;
                            };
                            match outbound_stream_tracker.should_skip_queued_command_with_queue(
                                &aborted_streams,
                                &cmd,
                                Some(&streaming_queue),
                                None,
                            ) {
                                Ok(true) => {
                                    streaming_queue.notify_space();
                                    continue;
                                }
                                Ok(false) => break Some(PendingStreamingCommand::shared(cmd)),
                                Err(SuppressionTableOverflow) => {
                                    warn!(
                                        peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                        "outbound stream suppression table overflow; retiring connection"
                                    );
                                    return;
                                }
                            }
                        },
                    };
                    if pending.is_some() {
                        break pending;
                    }
                }
            };
            if let Some(mut pending) = next_stream {
                did_work = true;
                let command_is_flush = matches!(&pending.command, StreamingCommand::Flush)
                    || matches!(
                        &pending.command,
                        StreamingCommand::LeasedResponse(response)
                            if matches!(response.stage, LeasedResponseStage::Flushing)
                    );
                // Bounded, not a plain `.await` -- see the invariant on
                // `STREAM_WRITE_SLICE_TIMEOUT`. A timeout is not an error: it
                // means this specific attempt made zero progress, which is
                // exactly what a `Pending` `poll_write` already means, so
                // `pending` (offset untouched) falls through to the same
                // "not complete" handling as an ordinary short write and is
                // retried next turn. `Flush` does not carry that same
                // `Pending`-means-zero-progress guarantee, so its attempts are
                // tracked on their own wedge clock and budget -- see
                // `record_slice_attempt` and `STREAM_FLUSH_STUCK_TEARDOWN`.
                let (written, complete) = match tokio::time::timeout(
                    STREAM_WRITE_SLICE_TIMEOUT,
                    write_streaming_command_slice_with_context(
                        &mut stream,
                        &mut pending,
                        streaming_threshold,
                        max_message_size,
                        &next_stream_id,
                    ),
                )
                .await
                {
                    Ok(Ok(result)) => {
                        record_slice_attempt(
                            command_is_flush,
                            true,
                            Instant::now(),
                            &mut stream_write_wedged_since,
                            &mut stream_flush_wedged_since,
                        );
                        result
                    }
                    Ok(Err(error)) => {
                        error!(%error, "streaming write error");
                        return;
                    }
                    Err(_elapsed) => {
                        if let SliceAttemptOutcome::TearDown { stuck_for } = record_slice_attempt(
                            command_is_flush,
                            false,
                            Instant::now(),
                            &mut stream_write_wedged_since,
                            &mut stream_flush_wedged_since,
                        ) {
                            error!(
                                ?stuck_for,
                                command_is_flush,
                                "streaming slice write made no progress for too long; \
                                 tearing down connection"
                            );
                            return;
                        }
                        (0, false)
                    }
                };
                bytes_written_counter.fetch_add(written, Ordering::Relaxed);
                total_bytes_written += written;
                outbound_stream_tracker.note_wire_chunk_progress(
                    &pending.command,
                    written,
                    complete,
                );
                if command_is_flush && complete {
                    flush_pending.store(false, Ordering::Release);
                    bytes_since_flush = 0;
                }
                if pending.from_local_response_queue {
                    if complete {
                        if matches!(&pending.command, StreamingCommand::Flush) {
                            local_streaming_queue.flush_finished();
                        } else {
                            local_streaming_queue.response_finished();
                        }
                    } else if pending.yield_after_frame {
                        local_streaming_queue.response_yielded();
                    }
                }
                finish_streaming_command_slice_owned(
                    pending,
                    complete,
                    &streaming_queue,
                    &mut yielded_stream_cmd,
                    &mut pending_stream_cmd,
                );
            }
            local_streaming_queue
                .set_wire_blocked(pending_stream_cmd.is_some() || pending_ordinary_write.is_some());

            // A partial streaming frame owns the wire until complete. Reads may
            // still run below, but no normal/response write can interleave and
            // corrupt the frame boundary. A partial ordinary inline write has
            // the same exclusive-wire requirement.
            if pending_stream_cmd.is_none() {
                // Queued backpressure NACKs (see `LocalStreamingQueue::queue_ask_nack`)
                // are only ever safe to write here, now that the wire is
                // proven free of a partial frame.
                if pending_ordinary_write.is_none() {
                    let nack_bytes_before = bytes_since_flush;
                    match drain_pending_ask_nacks(
                        &mut stream,
                        &bytes_written_counter,
                        &mut bytes_since_flush,
                        &mut local_streaming_queue,
                        &mut pending_ordinary_write,
                    )
                    .await
                    {
                        Ok(_) => {
                            if bytes_since_flush > nack_bytes_before {
                                did_work = true;
                            }
                        }
                        Err(e) => {
                            warn!(
                                peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                error = %e,
                                "Failed to drain queued ask backpressure NACKs"
                            );
                            return;
                        }
                    }
                }
                // ACTOR_REM_2 R8: service the normal write queue when no partial
                // stream frame is outstanding. The batch remains bounded during
                // active streaming so control traffic is not starved.
                {
                    let mut pause_ordinary_writes = false;
                    let mut yield_ordinary_data_for_priority = false;
                    if let Some(pending) = pending_ordinary_write.as_mut() {
                        let progress = poll_pending_ordinary_nowait(&mut stream, pending).await;
                        match progress {
                            OrdinaryWriteProgress::Complete(n) => {
                                did_work = true;
                                ordinary_write_stalled = false;
                                bytes_written_counter.fetch_add(n, Ordering::Release);
                                total_bytes_written += n;
                                pending_ordinary_write = None;
                                record_slice_attempt(
                                    false,
                                    true,
                                    Instant::now(),
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                );
                                let nack_bytes_before = bytes_since_flush;
                                match drain_pending_ask_nacks(
                                    &mut stream,
                                    &bytes_written_counter,
                                    &mut bytes_since_flush,
                                    &mut local_streaming_queue,
                                    &mut pending_ordinary_write,
                                )
                                .await
                                {
                                    Ok(_) => {
                                        if bytes_since_flush > nack_bytes_before {
                                            did_work = true;
                                        }
                                    }
                                    Err(e) => {
                                        warn!(
                                            peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                            error = %e,
                                            "Failed to drain queued ask backpressure NACKs"
                                        );
                                        return;
                                    }
                                }
                                // SWIM-P0-1: after finishing a parked partial
                                // ordinary frame, let pending `response_batch`
                                // and `ReplyLease` / local streaming responses
                                // preempt remaining `leftover_commands` at this
                                // frame boundary (while still letting
                                // `immediate_write_queue` run first below).
                                if pending_ordinary_write.is_none()
                                    && (!response_batch.is_empty()
                                        || !reply_slots.ready.is_empty()
                                        || !yielded_stream_cmd.is_empty()
                                        || local_streaming_queue.has_pending())
                                {
                                    yield_ordinary_data_for_priority = true;
                                } else if pending_ordinary_write.is_some() {
                                    pause_ordinary_writes = true;
                                }
                            }
                            OrdinaryWriteProgress::Partial(n) if n > 0 => {
                                did_work = true;
                                ordinary_write_stalled = false;
                                bytes_written_counter.fetch_add(n, Ordering::Release);
                                total_bytes_written += n;
                                pause_ordinary_writes = true;
                                record_slice_attempt(
                                    false,
                                    true,
                                    Instant::now(),
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                );
                            }
                            OrdinaryWriteProgress::Partial(0) => {
                                ordinary_write_blocked = true;
                                pause_ordinary_writes = true;
                                if let SliceAttemptOutcome::TearDown { stuck_for } =
                                    record_slice_attempt(
                                        false,
                                        false,
                                        Instant::now(),
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                {
                                    error!(
                                        ?stuck_for,
                                        "ordinary write made no progress for too long; \
                                         tearing down connection"
                                    );
                                    return;
                                }
                            }
                            OrdinaryWriteProgress::Failed => return,
                            OrdinaryWriteProgress::Partial(_) => unreachable!(),
                        }
                    }
                    let normal_batch_limit = if streaming_active.load(Ordering::Acquire) {
                        STREAM_ACTIVE_WRITE_BATCH
                    } else {
                        OWNER_BATCH_SIZE
                    };
                    // Reuse pre-allocated buffers instead of creating new ones
                    write_chunks.clear();
                    owner_batch.clear();
                    inline32_headers.clear();
                    inline32_payloads.clear();

                    if pause_ordinary_writes {
                        // A partially written ordinary frame owns the wire. Return
                        // to the read side before starting another write.
                    } else {
                        // SWIM-P0-1: always drain `immediate_write_queue` FIRST
                        // at every frame boundary -- even when `leftover_commands`
                        // holds ordinary data frames from an earlier partial
                        // write -- so SWIM control frames and immediate replies
                        // / NACKs preempt multi-frame ordinary data batches.
                        if let Some(cmd) = pending_immediate_cmd.take() {
                            owner_batch.push(cmd);
                        }

                        while owner_batch.len() < IMMEDIATE_WRITE_BATCH {
                            match immediate_write_queue.pop() {
                                Some(command) => owner_batch.push(command),
                                None => break,
                            }
                        }

                        if !yield_ordinary_data_for_priority {
                            if !leftover_commands.is_empty() {
                                owner_batch.append(&mut leftover_commands);
                            } else {
                                if let Some(cmd) = pending_cmd.take() {
                                    owner_batch.push(cmd);
                                }

                                let regular_batch_end = owner_batch.len() + normal_batch_limit;
                                while owner_batch.len() < regular_batch_end {
                                    match write_queue.pop() {
                                        Some(command) => owner_batch.push(command),
                                        None => break,
                                    }
                                }
                            }
                        }
                    }

                    if !pause_ordinary_writes && !owner_batch.is_empty() {
                        did_work = true;
                        let mut commands = std::mem::take(&mut owner_batch);
                        let mut command_iter = commands.drain(..);
                        let mut write_chunks_bytes = 0usize;
                        while let Some(command) = command_iter.next() {
                            let is_ask_payload = matches!(&command, WriteCommand::AskPayload(_));
                            let is_immediate_payload =
                                matches!(&command, WriteCommand::ImmediatePayload(_));
                            if is_immediate_payload {
                                immediate_write_queue.notify_space();
                            } else {
                                write_queue.notify_space();
                            }
                            let payload = match command {
                                WriteCommand::Payload(payload)
                                | WriteCommand::ImmediatePayload(payload) => payload,
                                WriteCommand::AskPayload(payload) => {
                                    wrote_ask_payload = true;
                                    payload
                                }
                            };
                            let ask_write_start = if is_ask_payload && perf.is_some() {
                                Some(Instant::now())
                            } else {
                                None
                            };
                            if !matches!(
                                &payload,
                                WritePayload::DirectAskInline { .. }
                                    | WritePayload::HeaderInline32 { .. }
                            ) && (!direct_ask_headers.is_empty() || !inline32_headers.is_empty())
                            {
                                let mut flush = Vec::new();
                                append_fixed_header_payloads(
                                    &mut flush,
                                    &mut inline32_headers,
                                    &mut inline32_payloads,
                                );
                                append_fixed_header_payloads(
                                    &mut flush,
                                    &mut direct_ask_headers,
                                    &mut direct_ask_payloads,
                                );
                                let mut offset = 0usize;
                                match write_chunks_once(
                                    &mut stream,
                                    &flush,
                                    &mut offset,
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                )
                                .await
                                {
                                    OrdinaryWriteProgress::Complete(n) => {
                                        bytes_written_counter.fetch_add(n, Ordering::Release);
                                        total_bytes_written += n;
                                    }
                                    OrdinaryWriteProgress::Partial(n) => {
                                        bytes_written_counter.fetch_add(n, Ordering::Release);
                                        total_bytes_written += n;
                                        pending_ordinary_write =
                                            Some(PendingOrdinaryWrite::Chunks {
                                                chunks: flush,
                                                offset,
                                            });
                                        leftover_commands.push(requeue_write_command(
                                            is_immediate_payload,
                                            is_ask_payload,
                                            payload,
                                        ));
                                        leftover_commands.extend(command_iter);
                                        break;
                                    }
                                    OrdinaryWriteProgress::Failed => return,
                                }
                            }
                            match payload {
                                WritePayload::Single(data) | WritePayload::TrustedFrame(data) => {
                                    if write_chunks.is_empty() {
                                        write_chunks_bytes = 0;
                                    }
                                    write_chunks_bytes =
                                        write_chunks_bytes.saturating_add(data.len());
                                    write_chunks.push(data);
                                    // Bound coalesced `PendingOrdinaryWrite::Chunks`
                                    // to `STREAM_WRITE_SLICE_BYTES` (64 KiB) so
                                    // large ordinary batches yield at frame
                                    // boundaries for immediate control frames
                                    // and `ReplyLease`s (`SWIM-P0-1`).
                                    if is_immediate_payload
                                        || write_chunks_bytes >= STREAM_WRITE_SLICE_BYTES
                                    {
                                        let flush = std::mem::take(&mut write_chunks);
                                        write_chunks_bytes = 0;
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Release);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Release);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                }
                                WritePayload::HeaderPayload { header, payload } => {
                                    if write_chunks.is_empty() {
                                        write_chunks_bytes = 0;
                                    }
                                    write_chunks_bytes = write_chunks_bytes
                                        .saturating_add(header.len())
                                        .saturating_add(payload.len());
                                    write_chunks.push(header);
                                    write_chunks.push(payload);
                                    if is_immediate_payload
                                        || write_chunks_bytes >= STREAM_WRITE_SLICE_BYTES
                                    {
                                        let flush = std::mem::take(&mut write_chunks);
                                        write_chunks_bytes = 0;
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Release);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Release);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                }
                                WritePayload::HeaderInline {
                                    header,
                                    header_len,
                                    payload,
                                } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderInline {
                                                        header,
                                                        header_len,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }

                                    let header_len = header_len as usize;
                                    let mut header_off = 0usize;
                                    let mut payload_off = 0usize;
                                    match write_header_payload_once(
                                        &mut stream,
                                        &header[..header_len],
                                        &mut header_off,
                                        payload.as_ref(),
                                        &mut payload_off,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::HeaderInline {
                                                    header,
                                                    header_len,
                                                    payload,
                                                    header_off,
                                                    payload_off,
                                                });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::HeaderInlineAligned {
                                    header,
                                    header_len,
                                    payload,
                                } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderInlineAligned {
                                                        header,
                                                        header_len,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }

                                    let header_len = header_len as usize;
                                    let mut header_off = 0usize;
                                    let mut payload_off = 0usize;
                                    match write_header_payload_once(
                                        &mut stream,
                                        &header[..header_len],
                                        &mut header_off,
                                        payload.as_ref(),
                                        &mut payload_off,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::HeaderInlineAligned {
                                                    header,
                                                    header_len,
                                                    payload,
                                                    header_off,
                                                    payload_off,
                                                });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::HeaderInline32 { header, payload } => {
                                    append_fixed_header_payloads(
                                        &mut write_chunks,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !write_chunks.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &write_chunks,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                write_chunks.clear();
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: std::mem::take(&mut write_chunks),
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderInline32 {
                                                        header,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    if inline32_headers.is_empty() {
                                        inline32_bytes = 0;
                                    }
                                    inline32_bytes = inline32_bytes
                                        .saturating_add(header.len())
                                        .saturating_add(payload.len());
                                    inline32_headers.push(header);
                                    inline32_payloads.push(payload);
                                    if inline32_headers.len() == OWNER_BATCH_SIZE
                                        || inline32_bytes >= STREAM_WRITE_SLICE_BYTES
                                    {
                                        inline32_bytes = 0;
                                        let mut flush = Vec::new();
                                        append_fixed_header_payloads(
                                            &mut flush,
                                            &mut inline32_headers,
                                            &mut inline32_payloads,
                                        );
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                }
                                WritePayload::HeaderPooled {
                                    header,
                                    prefix,
                                    payload,
                                } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderPooled {
                                                        header,
                                                        prefix,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    let chunks = chunks_for_header_pooled(header, prefix, payload);
                                    let mut offset = 0usize;
                                    match write_chunks_once(
                                        &mut stream,
                                        &chunks,
                                        &mut offset,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::Chunks {
                                                    chunks,
                                                    offset,
                                                });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::HeaderInlinePooled {
                                    header,
                                    header_len,
                                    prefix,
                                    prefix_len,
                                    payload,
                                } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::HeaderInlinePooled {
                                                        header,
                                                        header_len,
                                                        prefix,
                                                        prefix_len,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    let header_len = header_len as usize;
                                    let prefix_len = prefix_len as usize;
                                    let chunks = chunks_for_header_inline_pooled(
                                        header, header_len, prefix, prefix_len, payload,
                                    );
                                    let mut offset = 0usize;
                                    match write_chunks_once(
                                        &mut stream,
                                        &chunks,
                                        &mut offset,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::Chunks {
                                                    chunks,
                                                    offset,
                                                });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::Buf { buf, expected_len } => {
                                    let flush = take_ordinary_kind_switch_chunks(
                                        &mut write_chunks,
                                        &mut inline32_headers,
                                        &mut inline32_payloads,
                                        &mut direct_ask_headers,
                                        &mut direct_ask_payloads,
                                    );
                                    if !flush.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::Buf { buf, expected_len },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    let mut buf = buf;
                                    match write_generic_buf_once(
                                        &mut stream,
                                        &mut buf,
                                        &mut stream_write_wedged_since,
                                        &mut stream_flush_wedged_since,
                                    )
                                    .await
                                    {
                                        OrdinaryWriteProgress::Complete(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                        }
                                        OrdinaryWriteProgress::Partial(n) => {
                                            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
                                            total_bytes_written += n;
                                            pending_ordinary_write =
                                                Some(PendingOrdinaryWrite::Buf { buf });
                                            leftover_commands.extend(command_iter);
                                            break;
                                        }
                                        OrdinaryWriteProgress::Failed => return,
                                    }
                                }
                                WritePayload::DirectAskInline { header, payload } => {
                                    if !write_chunks.is_empty() {
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &write_chunks,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                write_chunks.clear();
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: std::mem::take(&mut write_chunks),
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::DirectAskInline {
                                                        header,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    if !inline32_headers.is_empty() {
                                        let mut flush = Vec::new();
                                        append_fixed_header_payloads(
                                            &mut flush,
                                            &mut inline32_headers,
                                            &mut inline32_payloads,
                                        );
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.push(requeue_write_command(
                                                    is_immediate_payload,
                                                    is_ask_payload,
                                                    WritePayload::DirectAskInline {
                                                        header,
                                                        payload,
                                                    },
                                                ));
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                    direct_ask_headers.push(header);
                                    direct_ask_payloads.push(payload);
                                    if direct_ask_headers.len() == OWNER_BATCH_SIZE {
                                        let mut flush = Vec::new();
                                        append_fixed_header_payloads(
                                            &mut flush,
                                            &mut direct_ask_headers,
                                            &mut direct_ask_payloads,
                                        );
                                        let mut offset = 0usize;
                                        match write_chunks_once(
                                            &mut stream,
                                            &flush,
                                            &mut offset,
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        )
                                        .await
                                        {
                                            OrdinaryWriteProgress::Complete(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                            }
                                            OrdinaryWriteProgress::Partial(n) => {
                                                bytes_written_counter
                                                    .fetch_add(n, Ordering::Relaxed);
                                                total_bytes_written += n;
                                                pending_ordinary_write =
                                                    Some(PendingOrdinaryWrite::Chunks {
                                                        chunks: flush,
                                                        offset,
                                                    });
                                                leftover_commands.extend(command_iter);
                                                break;
                                            }
                                            OrdinaryWriteProgress::Failed => return,
                                        }
                                    }
                                }
                            }
                            if let (Some(perf), Some(start)) = (perf, ask_write_start) {
                                perf.ask_write_calls.fetch_add(1, Ordering::Relaxed);
                                perf.ask_write_ns.fetch_add(
                                    start.elapsed().as_nanos() as u64,
                                    Ordering::Relaxed,
                                );
                            }
                            if is_immediate_payload && total_bytes_written > 0 {
                                std::sync::atomic::fence(Ordering::SeqCst);
                                if bytes_written_waiters.load(Ordering::Acquire) > 0 {
                                    bytes_written_notify.notify_waiters();
                                }
                                match bounded_stream_flush(
                                    &mut stream,
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                )
                                .await
                                {
                                    AutoFlushOutcome::Completed => {
                                        total_bytes_written = 0;
                                        flush_pending.store(false, Ordering::Release);
                                    }
                                    // Leave total_bytes_written untouched: it still
                                    // folds into bytes_since_flush below, so a later
                                    // flush attempt retries these same bytes instead
                                    // of forgetting them.
                                    AutoFlushOutcome::StillPending => {}
                                    AutoFlushOutcome::TearDown => return,
                                }
                            } else if !is_immediate_payload
                                && write_chunks.is_empty()
                                && inline32_headers.is_empty()
                                && direct_ask_headers.is_empty()
                                && immediate_write_queue.has_pending()
                            {
                                // SWIM-P0-1: preempt the remainder of this
                                // ordinary batch at a clean frame boundary as
                                // soon as a control frame arrives.
                                leftover_commands.extend(command_iter);
                                break;
                            }
                        }
                    }

                    if !inline32_headers.is_empty()
                        || !direct_ask_headers.is_empty()
                        || !write_chunks.is_empty()
                    {
                        let flush = take_ordinary_kind_switch_chunks(
                            &mut write_chunks,
                            &mut inline32_headers,
                            &mut inline32_payloads,
                            &mut direct_ask_headers,
                            &mut direct_ask_payloads,
                        );
                        let mut offset = 0usize;
                        match write_chunks_once(
                            &mut stream,
                            &flush,
                            &mut offset,
                            &mut stream_write_wedged_since,
                            &mut stream_flush_wedged_since,
                        )
                        .await
                        {
                            OrdinaryWriteProgress::Complete(n) => {
                                bytes_written_counter.fetch_add(n, Ordering::Release);
                                total_bytes_written += n;
                            }
                            OrdinaryWriteProgress::Partial(n) => {
                                bytes_written_counter.fetch_add(n, Ordering::Release);
                                total_bytes_written += n;
                                pending_ordinary_write = Some(PendingOrdinaryWrite::Chunks {
                                    chunks: flush,
                                    offset,
                                });
                            }
                            OrdinaryWriteProgress::Failed => return,
                        }
                    }
                }
            }

            bytes_since_flush += total_bytes_written;
            if total_bytes_written > 0 {
                // REM-POOL-P1-05: wake only `wait_until_bytes_written` waiters
                // (count == 0 in steady state) instead of broadcasting on
                // `exit_notify` and waking every inbound connection's parked
                // `wait_for_exit()` task on every write batch.
                std::sync::atomic::fence(Ordering::SeqCst);
                if bytes_written_waiters.load(Ordering::Acquire) > 0 {
                    bytes_written_notify.notify_waiters();
                }
            }
            if should_flush_stream_output_owned(
                bytes_since_flush,
                pending_stream_cmd.as_ref(),
                &yielded_stream_cmd,
            ) {
                match bounded_stream_flush(
                    &mut stream,
                    &mut stream_write_wedged_since,
                    &mut stream_flush_wedged_since,
                )
                .await
                {
                    AutoFlushOutcome::Completed => {
                        bytes_since_flush = 0;
                        flush_pending.store(false, Ordering::Release);
                    }
                    // Leave bytes_since_flush untouched so the next turn's
                    // check still sees unflushed data and retries.
                    AutoFlushOutcome::StillPending => {}
                    AutoFlushOutcome::TearDown => return,
                }
            }

            if let (Some(ctx), Some(state), Some(streaming_state)) = (
                read_context.as_ref(),
                read_state.as_mut(),
                streaming_state.as_mut(),
            ) {
                if last_cleanup.elapsed() >= std::time::Duration::from_secs(30) {
                    // `false` means the aggregate rejected-stream tombstone
                    // budget was exhausted while reaping: at least one
                    // stale stream could not be tombstoned, so its trailing
                    // chunks would otherwise hit the fatal "unknown
                    // stream_id" path with nothing to catch them. Closing
                    // the connection here is the explicit failure mode for
                    // that -- never silently evicting a different,
                    // unrelated tombstone to make room (see
                    // `RejectedStreamTombstone`'s invariant in protocol.rs).
                    if !streaming_state.cleanup_stale() {
                        warn!(
                            peer = %ctx.peer_addr,
                            "Rejected-stream tombstone budget exhausted while reaping stale \
                             streams; closing connection"
                        );
                        return;
                    }
                    last_cleanup = std::time::Instant::now();
                }

                if did_work
                    || ordinary_write_blocked
                    || ordinary_write_stalled
                    || !deferred_asks.is_empty()
                    || stalled_incoming.is_some()
                {
                    let mut reads = 0usize;
                    let mut read_batch_limit = READ_BATCH_LIMIT;
                    // Deliberately does NOT gate on `local_streaming_queue.is_full()`.
                    // A connection must never end up with both directions unable to
                    // read because both are unable to write (see
                    // `STREAM_WRITE_SLICE_TIMEOUT`); a blanket pre-check here would
                    // stop every read on this connection -- tells, small asks,
                    // control frames, all of it -- for as long as the local
                    // streaming-response backlog stays over its ~64MB reserve, which
                    // is exactly the state a bidirectional streaming storm leaves
                    // both peers in. `queue_streaming_response_bytes`/`_pooled`
                    // already backpressure admission per message
                    // (`can_admit_response` -> `WouldBlock` ->
                    // `is_streaming_admission_backpressure` below), so a read that
                    // does not need streaming-queue capacity keeps flowing while one
                    // that does still bounds correctly.
                    while reads < read_batch_limit
                        // A read that dispatches to an unknown actor, a
                        // missing handler, or backpressure can queue a NACK
                        // (`LocalStreamingQueue::queue_ask_nack`). Admitting
                        // reads past the point where that queue has no more
                        // room would force it to either evict an
                        // already-consumed ask's only remaining record
                        // (silently losing its terminal outcome) or grow
                        // without bound; stopping here instead lets the
                        // drain at the top of the next turn make room first.
                        // (Deliberately not also gating on `is_full()` here
                        // -- see the doc comment above this loop.)
                        && local_streaming_queue.has_room_for_ask_nack_occupying(
                            pending_ask_nack_occupancy(&pending_ordinary_write),
                        )
                        && (pending_stream_cmd.is_none()
                            || (response_batch.total_bytes() < RESPONSE_BATCH_BYTE_CAP
                                ))
                    {
                        // R-I: cap per-turn byte accumulation independent of
                        // the frame-count cap above. Checked every iteration
                        // (covering both the normal and the fast-io `continue`
                        // paths below) so a peer packing its ask window with
                        // max-size response frames cannot force unbounded
                        // memory growth before `read_batch_limit` frames are
                        // seen. See `park_ask_response_batch_if_over_byte_cap`.
                        if pending_stream_cmd.is_none() {
                            match park_ask_response_batch_if_over_byte_cap(
                                &mut pending_ordinary_write,
                                &mut response_batch,
                            ) {
                                Ok(true) => {
                                    wrote_actor_responses = true;
                                    break;
                                }
                                Ok(false) => {}
                                Err(e) => {
                                    warn!(
                                        peer = %ctx.peer_addr,
                                        error = %e,
                                        "Failed to park response batch (byte cap)"
                                    );
                                    return;
                                }
                            }
                        }

                        let read_result = if let Some(result) = stalled_incoming.take() {
                            did_work = true;
                            ReadPollResult {
                                result: Some(result),
                                progressed: true,
                            }
                        } else if let Some(result) = take_deferred_if_budget_allows(
                            &mut deferred_asks,
                            &pending_ordinary_write,
                            &response_batch,
                        ) {
                            ReadPollResult {
                                result: Some(result),
                                progressed: true,
                            }
                        } else {
                            let read_start = perf.map(|_| Instant::now());
                            let read_result = match read_message_step_nonblocking(
                                &mut stream,
                                state,
                                ctx,
                                streaming_state,
                            )
                            .await
                            {
                                Ok(result) => result,
                                Err(e) => {
                                    finish_after_read_exit(
                                        &mut stream,
                                        &e,
                                        &orderly_exit,
                                        ctx.peer_addr,
                                        partial_frame_possible(
                                            &pending_ordinary_write,
                                            &pending_stream_cmd,
                                        ),
                                    )
                                    .await;
                                    return;
                                }
                            };
                            if read_result.progressed || read_result.result.is_some() {
                                inbound_activity_counter.fetch_add(1, Ordering::SeqCst);
                                if liveness_probe_waiters.load(Ordering::SeqCst) > 0 {
                                    inbound_activity_notify.notify_waiters();
                                }
                            }
                            if let (Some(perf), Some(start)) = (perf, read_start) {
                                if read_result.progressed || read_result.result.is_some() {
                                    perf.read_calls.fetch_add(1, Ordering::Relaxed);
                                    perf.read_ns.fetch_add(
                                        start.elapsed().as_nanos() as u64,
                                        Ordering::Relaxed,
                                    );
                                }
                            }
                            read_result
                        };

                        if let Some(result) = read_result.result {
                            reads += 1;
                            read_batch_limit = read_batch_limit.max(read_batch_limit_for(&result));
                            // Read (drain) the ask regardless -- that is what
                            // keeps the peer able to make progress. But do not
                            // dispatch it to a handler while the local
                            // streaming-response queue has no room left for
                            // even one more protocol-sized response
                            // (`is_full`): the handler's response size is
                            // unknown until it runs, so once this is true a
                            // large response is guaranteed to be rejected by
                            // `can_admit_response` on the way out, and running
                            // the handler first would compute an answer this
                            // connection cannot currently deliver and then
                            // discard it (the drop this PR documents at
                            // `queue_streaming_response_bytes`/`_pooled`).
                            // Skipping dispatch avoids wasting that
                            // computation, and the peer is answered with a
                            // best-effort `AskNackReason::Backpressure` NACK
                            // instead of being left to time out. Queued
                            // (`LocalStreamingQueue::queue_ask_nack`), not
                            // written here: this may run while
                            // `pending_stream_cmd` still owns a partially
                            // written streaming frame, and writing directly
                            // would splice the NACK into it. This is
                            // deliberately conservative: it also NACKs asks
                            // whose response would have been small enough to
                            // never need streaming admission at all, since
                            // that is not knowable before the handler runs.
                            match ask_budget_action(
                                actor_ask_correlation_id(&result).is_some(),
                                local_streaming_queue.is_full(),
                                inline_response_budget_exhausted(
                                    &pending_ordinary_write,
                                    &response_batch,
                                ),
                                deferred_asks_total_bytes(&deferred_asks)
                                    .saturating_add(message_read_result_bytes(&result))
                                    > MAX_DEFERRED_ASK_BYTES,
                            ) {
                                AskBudgetAction::Dispatch => {}
                                AskBudgetAction::Nack => {
                                    if local_streaming_queue.has_room_for_ask_nack_occupying(
                                        pending_ask_nack_occupancy(&pending_ordinary_write),
                                    ) {
                                        if let Err(error) = queue_ask_backpressure_nack(
                                            &mut local_streaming_queue,
                                            &result,
                                        ) {
                                            warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                            return;
                                        }
                                        continue;
                                    }
                                    if let Err(error) = park_deferred_ask(
                                        &mut deferred_asks,
                                        result,
                                        &mut local_streaming_queue,
                                        pending_ask_nack_occupancy(&pending_ordinary_write),
                                    ) {
                                        warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                        return;
                                    }
                                    break;
                                }
                                AskBudgetAction::Defer => {
                                    if let Err(error) = park_deferred_ask(
                                        &mut deferred_asks,
                                        result,
                                        &mut local_streaming_queue,
                                        pending_ask_nack_occupancy(&pending_ordinary_write),
                                    ) {
                                        warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                        return;
                                    }
                                    continue;
                                }
                            }
                            let fast_result = match try_handle_fast_io(
                                result,
                                ctx,
                                &mut stream,
                                &bytes_written_counter,
                                &mut bytes_since_flush,
                                &mut response_batch,
                                &mut local_streaming_queue,
                                &mut wrote_fast_responses,
                                perf,
                            )
                            .await
                            {
                                Ok(result) => result,
                                Err(e) => {
                                    warn!(
                                        peer = %ctx.peer_addr,
                                        error = %e,
                                        "Failed to process fast IO message"
                                    );
                                    if is_ask_capacity_violation(&e) {
                                        return; // fail closed; never silently lose a consumed ask
                                    }
                                    if is_streaming_admission_backpressure(&e) {
                                        break;
                                    }
                                    None
                                }
                            };
                            let Some(result) = fast_result else {
                                continue;
                            };
                            if let Some(registry) = ctx.registry_weak.upgrade() {
                                if let Err(e) = process_read_result_io(
                                    result,
                                    streaming_state,
                                    &registry,
                                    ctx.peer_addr,
                                    ctx.session_source,
                                    Some(instance_id),
                                    ctx.authenticated_peer_id.as_deref(),
                                    ctx.response_correlation.as_ref().map(|c| c.as_ref()),
                                    ctx.response_writer.as_ref(),
                                    ctx.sync_actor_handler.as_ref().map(|v| &**v),
                                    &mut stream,
                                    &bytes_written_counter,
                                    &mut bytes_since_flush,
                                    &mut response_batch,
                                    &mut local_streaming_queue,
                                    perf,
                                )
                                .await
                                {
                                    warn!(
                                        peer = %ctx.peer_addr,
                                        error = %e,
                                        "Failed to process message on IO task"
                                    );
                                    if is_ask_capacity_violation(&e) {
                                        return; // fail closed; never silently lose a consumed ask
                                    }
                                    if is_streaming_admission_backpressure(&e) {
                                        break;
                                    }
                                }
                            } else {
                                warn!(
                                    peer = %ctx.peer_addr,
                                    "Registry dropped, stopping IO task"
                                );
                                return;
                            }
                        } else if !read_result.progressed {
                            break;
                        }
                    }
                    if pending_stream_cmd.is_none() {
                        match park_ask_response_batch(
                            &mut pending_ordinary_write,
                            &mut response_batch,
                        ) {
                            Ok(true) => wrote_actor_responses = true,
                            Ok(false) => {}
                            Err(e) => {
                                warn!(
                                    peer = %ctx.peer_addr,
                                    error = %e,
                                    "Failed to park response batch"
                                );
                                return;
                            }
                        }
                    }
                }
            }

            // Ask RTT fast path: when this loop writes ask requests and/or actor responses,
            // flush immediately to avoid waiting on generic throughput-oriented flush thresholds.
            if (wrote_ask_payload || wrote_actor_responses || wrote_fast_responses)
                && bytes_since_flush > 0
            {
                match bounded_stream_flush(
                    &mut stream,
                    &mut stream_write_wedged_since,
                    &mut stream_flush_wedged_since,
                )
                .await
                {
                    AutoFlushOutcome::Completed => {
                        bytes_since_flush = 0;
                        flush_pending.store(false, Ordering::Release);
                    }
                    AutoFlushOutcome::StillPending => {}
                    AutoFlushOutcome::TearDown => return,
                }
            }

            // A retained partial frame is not itself a readiness event.
            // Park on the stream waker when the socket made no progress.
            // After actual byte progress, yield once so a current_thread peer
            // can drain; do not yield_now-spin on Pending writes.
            if (pending_ordinary_write.is_some() && did_work)
                || (pending_ordinary_write.is_none()
                    && (!deferred_asks.is_empty() || local_streaming_queue.has_pending_ask_nacks()))
            {
                tokio::task::yield_now().await;
            }
            if pending_ordinary_write.is_some()
                && (ordinary_write_blocked || ordinary_write_stalled || !did_work)
            {
                let mut completed_pending = false;
                let mut stalled_read_err: Option<GossipError> = None;
                let mut should_exit_loop = false;
                let maintenance = stream_write_wedged_since
                    .map(|started| {
                        STREAM_WRITE_STUCK_TEARDOWN
                            .saturating_sub(started.elapsed())
                            .min(STREAM_WRITE_SLICE_TIMEOUT)
                    })
                    .unwrap_or(STREAM_WRITE_SLICE_TIMEOUT);
                let can_poll_read = stalled_incoming.is_none()
                    && local_streaming_queue.has_room_for_ask_nack_occupying(
                        pending_ask_nack_occupancy(&pending_ordinary_write),
                    )
                    && response_batch.total_bytes() < RESPONSE_BATCH_BYTE_CAP;
                let shutdown_notified = exit_notify.notified();
                tokio::pin!(shutdown_notified);
                shutdown_notified.as_mut().enable();
                if shutdown_signal.load(Ordering::Acquire) {
                    break;
                }
                {
                    let pending = pending_ordinary_write
                        .as_mut()
                        .expect("pending ordinary write checked above");
                    let read_side = if can_poll_read {
                        match (
                            read_state.as_mut(),
                            read_context.as_ref(),
                            streaming_state.as_mut(),
                        ) {
                            (Some(state), Some(ctx), Some(streaming_state)) => {
                                Some((state, ctx, streaming_state))
                            }
                            _ => None,
                        }
                    } else {
                        None
                    };
                    // Lease activation is independent of lifecycle exit
                    // notification. Register it in this park too: a lease may
                    // become ready while an ordinary frame is stalled, and
                    // the next boundary must re-check the ready set.
                    let lease_notify = reply_slots.notify();
                    let lease_ready = lease_notify.notified();
                    #[cfg(test)]
                    let maintenance = reply_slots
                        .lease_test_gate()
                        .maintenance_duration(maintenance);
                    #[cfg(test)]
                    reply_slots.lease_test_gate().parking_select_registered();
                    tokio::select! {
                        biased;
                        _ = &mut shutdown_notified => {
                            if shutdown_signal.load(Ordering::Acquire) {
                                should_exit_loop = true;
                            }
                        }
                        event = wait_pending_ordinary_or_read(&mut stream, pending, read_side) => {
                            match event {
                                StalledOrdinaryIo::Write(progress) => match progress {
                                    OrdinaryWriteProgress::Complete(n) => {
                                        bytes_written_counter.fetch_add(n, Ordering::Release);
                                        bytes_since_flush += n;
                                        if n > 0 {
                                            std::sync::atomic::fence(Ordering::SeqCst);
                                            if bytes_written_waiters.load(Ordering::Acquire) > 0 {
                                                bytes_written_notify.notify_waiters();
                                            }
                                        }
                                        completed_pending = true;
                                        ordinary_write_stalled = false;
                                        record_slice_attempt(
                                            false,
                                            true,
                                            Instant::now(),
                                            &mut stream_write_wedged_since,
                                            &mut stream_flush_wedged_since,
                                        );
                                    }
                                    OrdinaryWriteProgress::Partial(n) => {
                                        bytes_written_counter.fetch_add(n, Ordering::Release);
                                        bytes_since_flush += n;
                                        if n > 0 {
                                            std::sync::atomic::fence(Ordering::SeqCst);
                                            if bytes_written_waiters.load(Ordering::Acquire) > 0 {
                                                bytes_written_notify.notify_waiters();
                                            }
                                            ordinary_write_stalled = false;
                                            record_slice_attempt(
                                                false,
                                                true,
                                                Instant::now(),
                                                &mut stream_write_wedged_since,
                                                &mut stream_flush_wedged_since,
                                            );
                                        } else {
                                            ordinary_write_stalled = true;
                                            if let SliceAttemptOutcome::TearDown { stuck_for } =
                                                record_slice_attempt(
                                                    false,
                                                    false,
                                                    Instant::now(),
                                                    &mut stream_write_wedged_since,
                                                    &mut stream_flush_wedged_since,
                                                )
                                            {
                                                error!(
                                                    ?stuck_for,
                                                    "ordinary write made no progress for too long; \
                                                     tearing down connection"
                                                );
                                                return;
                                            }
                                        }
                                    }
                                    OrdinaryWriteProgress::Failed => return,
                                },
                                StalledOrdinaryIo::Read(Ok(read_res)) => {
                                    if read_res.progressed || read_res.result.is_some() {
                                        inbound_activity_counter.fetch_add(1, Ordering::SeqCst);
                                        if liveness_probe_waiters.load(Ordering::SeqCst) > 0 {
                                            inbound_activity_notify.notify_waiters();
                                        }
                                    }
                                    if let Some(result) = read_res.result {
                                        stalled_incoming = Some(result);
                                    }
                                }
                                StalledOrdinaryIo::Read(Err(e)) => {
                                    stalled_read_err = Some(e);
                                }
                            }
                        }
                        _ = tokio::time::sleep(maintenance) => {
                            ordinary_write_stalled = true;
                            if let SliceAttemptOutcome::TearDown { stuck_for } = record_slice_attempt(
                                false,
                                false,
                                Instant::now(),
                                &mut stream_write_wedged_since,
                                &mut stream_flush_wedged_since,
                            ) {
                                error!(
                                    ?stuck_for,
                                    "ordinary write made no progress for too long; \
                                     tearing down connection"
                                );
                                return;
                            }
                        }
                        _ = immediate_write_queue.data_notify.notified(), if pending_immediate_cmd.is_none() => {
                            pending_immediate_cmd = immediate_write_queue.pop();
                        }
                        _ = write_queue.data_notify.notified(), if pending_cmd.is_none() => {
                            pending_cmd = write_queue.pop();
                        }
                        _ = streaming_queue.data_notify.notified() => {}
                        _ = lease_ready => {
                            #[cfg(test)]
                            reply_slots.lease_test_gate().hold_lease_branch().await;
                        }
                    }
                }
                if let Some(e) = stalled_read_err {
                    let peer_addr = read_context
                        .as_ref()
                        .map(|c| c.peer_addr)
                        .unwrap_or_else(|| SocketAddr::from(([0, 0, 0, 0], 0)));
                    finish_after_read_exit(
                        &mut stream,
                        &e,
                        &orderly_exit,
                        peer_addr,
                        partial_frame_possible(&pending_ordinary_write, &pending_stream_cmd),
                    )
                    .await;
                    return;
                }
                if should_exit_loop {
                    break;
                }
                if completed_pending {
                    pending_ordinary_write = None;
                    if let Err(e) = drain_pending_ask_nacks(
                        &mut stream,
                        &bytes_written_counter,
                        &mut bytes_since_flush,
                        &mut local_streaming_queue,
                        &mut pending_ordinary_write,
                    )
                    .await
                    {
                        warn!(
                            peer = ?read_context.as_ref().map(|c| c.peer_addr),
                            error = %e,
                            "Failed to drain queued ask backpressure NACKs"
                        );
                        return;
                    }
                    if pending_ordinary_write.is_none() {
                        if let Err(e) = park_ask_response_batch(
                            &mut pending_ordinary_write,
                            &mut response_batch,
                        ) {
                            warn!(
                                peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                error = %e,
                                "Failed to park response batch"
                            );
                            return;
                        }
                    }
                }
                continue;
            }

            if !did_work
                && pending_ordinary_write.is_none()
                && leftover_commands.is_empty()
                && deferred_asks.is_empty()
                && stalled_incoming.is_none()
                && !local_streaming_queue.has_pending_ask_nacks()
            {
                if let (Some(ctx), Some(state), Some(streaming_state)) = (
                    read_context.as_ref(),
                    read_state.as_mut(),
                    streaming_state.as_mut(),
                ) {
                    // Pre-park drain: clear each queue's pending flag and
                    // re-check for a command that raced the last drain. A push
                    // landing after the clear stores a wakeup permit, so the
                    // select below cannot park forever with frames queued.
                    match outbound_stream_tracker.take_ready_wire_abort_with_queue(
                        &aborted_streams,
                        Some(&streaming_queue),
                        pending_command_stream_id(pending_stream_cmd.as_ref()),
                    ) {
                        Ok(Some((stream_id, reason))) => {
                            pending_stream_cmd =
                                Some(PendingStreamingCommand::local(StreamingCommand::Abort {
                                    stream_id,
                                    reason,
                                }));
                            continue;
                        }
                        Ok(None) => {}
                        Err(SuppressionTableOverflow) => {
                            warn!(
                                peer = %ctx.peer_addr,
                                "outbound stream suppression table overflow; retiring connection"
                            );
                            return;
                        }
                    }
                    if pending_immediate_cmd.is_none()
                        && let Some(cmd) = immediate_write_queue.prepare_park()
                    {
                        pending_immediate_cmd = Some(cmd);
                        continue;
                    }
                    if pending_cmd.is_none()
                        && let Some(cmd) = write_queue.prepare_park()
                    {
                        pending_cmd = Some(cmd);
                        continue;
                    }
                    if pending_stream_cmd.is_none()
                        && let Some(cmd) = streaming_queue.prepare_park()
                    {
                        match outbound_stream_tracker.should_skip_queued_command_with_queue(
                            &aborted_streams,
                            &cmd,
                            Some(&streaming_queue),
                            None,
                        ) {
                            Ok(true) => {
                                streaming_queue.notify_space();
                                continue;
                            }
                            Ok(false) => {
                                pending_stream_cmd = Some(PendingStreamingCommand::shared(cmd));
                                continue;
                            }
                            Err(SuppressionTableOverflow) => {
                                warn!(
                                    peer = %ctx.peer_addr,
                                    "outbound stream suppression table overflow; retiring connection"
                                );
                                return;
                            }
                        }
                    }
                    if pending_stream_cmd.is_none()
                        && let Some(record) = reply_slots.pop_ready()
                    {
                        #[cfg(test)]
                        reply_slots.lease_test_gate().observe_selection();
                        pending_stream_cmd = Some(PendingStreamingCommand::local(
                            StreamingCommand::LeasedResponse(Box::new(LeasedResponse {
                                record,
                                stage: LeasedResponseStage::Reserved,
                            })),
                        ));
                        continue;
                    }
                    let reply_ready_notify = reply_slots.notify();
                    // REMOTE-P0-1: arm an idle V5 stream reaper deadline ONLY
                    // when at least one stream is active (zero timer wheel
                    // registration or clock syscall when idle with no partial
                    // streams).
                    let stream_reap_deadline = streaming_state
                        .next_reap_delay()
                        .map(|delay| tokio::time::Instant::now() + delay);
                    tokio::select! {
                        biased;
                        // Prefer a readable socket over a leftover write-queue
                        // notify permit. Fair select can spin on `data_notify`
                        // and leave already-buffered asks unread.
                        read_result = read_message_step_poll(&mut stream, state, ctx, streaming_state, true) => {
                            let read_start = perf.map(|_| Instant::now());
                            let read_result = match read_result {
                                Ok(result) => result,
                                Err(e) => {
                                    finish_after_read_exit(
                                        &mut stream,
                                        &e,
                                        &orderly_exit,
                                        ctx.peer_addr,
                                        partial_frame_possible(&pending_ordinary_write, &pending_stream_cmd),
                                    ).await;
                                    return;
                                }
                            };

                            if read_result.progressed || read_result.result.is_some() {
                                inbound_activity_counter.fetch_add(1, Ordering::SeqCst);
                                if liveness_probe_waiters.load(Ordering::SeqCst) > 0 {
                                    inbound_activity_notify.notify_waiters();
                                }
                            }
                            if let (Some(perf), Some(start)) = (perf, read_start) {
                                if read_result.progressed || read_result.result.is_some() {
                                    perf.read_calls.fetch_add(1, Ordering::Relaxed);
                                    perf.read_ns.fetch_add(
                                        start.elapsed().as_nanos() as u64,
                                        Ordering::Relaxed,
                                    );
                                }
                            }

                            if let Some(result) = read_result.result {
                                // See the matching comment on the primary
                                // drain loop: defer inline-budget asks while a
                                // parked write can still progress; NACK when
                                // the peer is not draining.
                                match ask_budget_action(
                                    actor_ask_correlation_id(&result).is_some(),
                                    local_streaming_queue.is_full(),
                                    inline_response_budget_exhausted(
                                        &pending_ordinary_write,
                                        &response_batch,
                                    ),
                                    deferred_asks_total_bytes(&deferred_asks)
                                        .saturating_add(message_read_result_bytes(&result))
                                        > MAX_DEFERRED_ASK_BYTES,
                                ) {
                                    AskBudgetAction::Dispatch => {}
                                    AskBudgetAction::Nack => {
                                        if local_streaming_queue.has_room_for_ask_nack_occupying(pending_ask_nack_occupancy(&pending_ordinary_write)) {
                                            if let Err(error) = queue_ask_backpressure_nack(
                                                &mut local_streaming_queue,
                                                &result,
                                            ) {
                                                warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                                return;
                                            }
                                            continue;
                                        }
                                        if let Err(error) = park_deferred_ask(
                                                &mut deferred_asks,
                                                result,
                                                &mut local_streaming_queue,
                                                pending_ask_nack_occupancy(&pending_ordinary_write),
                                            ) {
                                            warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                            return;
                                        }
                                        continue;
                                    }
                                    AskBudgetAction::Defer => {
                                        if let Err(error) = park_deferred_ask(
                                                &mut deferred_asks,
                                                result,
                                                &mut local_streaming_queue,
                                                pending_ask_nack_occupancy(&pending_ordinary_write),
                                            ) {
                                            warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                            return;
                                        }
                                        if let Err(e) = park_ask_response_batch(
                                            &mut pending_ordinary_write,
                                            &mut response_batch,
                                        ) {
                                            warn!(
                                                peer = %ctx.peer_addr,
                                                error = %e,
                                                "Failed to park response batch"
                                            );
                                            return;
                                        }

                                        continue;
                                    }
                                }
                                let fast_result = match try_handle_fast_io(
                                    result,
                                    ctx,
                                    &mut stream,
                                    &bytes_written_counter,
                                    &mut bytes_since_flush,
                                    &mut response_batch,
                                    &mut local_streaming_queue,
                                    &mut wrote_fast_responses,
                                    perf,
                                )
                                .await
                                {
                                    Ok(result) => result,
                                    Err(e) => {
                                        warn!(
                                            peer = %ctx.peer_addr,
                                            error = %e,
                                            "Failed to process fast IO message"
                                        );
                                        if is_ask_capacity_violation(&e) {
                                            return; // fail closed; never silently lose a consumed ask
                                        }
                                        if is_streaming_admission_backpressure(&e) {
                                            // The idle select arm has no inner
                                            // drain loop, so `continue` returns
                                            // to the writer loop and lets the
                                            // queued response drain. A bare
                                            // `break` would tear down the
                                            // connection on transient pressure.
                                            continue;
                                        }
                                        None
                                    }
                                };
                                if let Some(result) = fast_result {
                                    if let Some(registry) = ctx.registry_weak.upgrade() {
                                        if let Err(e) = process_read_result_io(
                                            result,
                                            streaming_state,
                                            &registry,
                                            ctx.peer_addr,
                                            ctx.session_source,
                                            Some(instance_id),
                                            ctx.authenticated_peer_id.as_deref(),
                                            ctx.response_correlation.as_ref().map(|c| c.as_ref()),
                                            ctx.response_writer.as_ref(),
                                            ctx.sync_actor_handler.as_ref().map(|v| &**v),
                                            &mut stream,
                                            &bytes_written_counter,
                                            &mut bytes_since_flush,
                                            &mut response_batch,
                                            &mut local_streaming_queue,
                                            perf,
                                        )
                                        .await
                                        {
                                            warn!(
                                                peer = %ctx.peer_addr,
                                                error = %e,
                                                "Failed to process message on IO task"
                                            );
                                            if is_ask_capacity_violation(&e) {
                                                return; // fail closed; never silently lose a consumed ask
                                            }
                                            if is_streaming_admission_backpressure(&e) {
                                                continue;
                                            }
                                        }
                                    } else {
                                        warn!(
                                            peer = %ctx.peer_addr,
                                            "Registry dropped, stopping IO task"
                                        );
                                        return;
                                    }
                                }
                            }

                            // Under load the socket can become readable with many frames queued.
                            // The old "idle path" processed only a single frame per wake-up,
                            // which inflates RTT and caps ActorAsk throughput on server-heavy links.
                            //
                            // Drain additional frames non-blocking to batch handler + response writes.
                            let mut drained = 0usize;
                            let mut drain_batch_limit = READ_BATCH_LIMIT;
                            // See the matching comment on the primary drain loop
                            // above: no `local_streaming_queue.is_full()` pre-check,
                            // for the same reason.
                            while drained < drain_batch_limit
                                // See the identical check in the primary
                                // drain loop above: any next frame can need
                                // a NACK, including DirectAsk, which never
                                // occupies the deferred actor-ask deque.
                                && local_streaming_queue.has_room_for_ask_nack_occupying(
                                    pending_ask_nack_occupancy(&pending_ordinary_write),
                                )
                                && (pending_stream_cmd.is_none()
                                    || (response_batch.total_bytes() < RESPONSE_BATCH_BYTE_CAP
                                        ))
                            {
                                // R-I: same per-turn byte cap as the primary
                                // drain loop above; see
                                // `park_ask_response_batch_if_over_byte_cap`.
                                if pending_stream_cmd.is_none() {
                                    match park_ask_response_batch_if_over_byte_cap(
                                        &mut pending_ordinary_write,
                                        &mut response_batch,
                                    ) {
                                        Ok(true) => break,
                                        Ok(false) => {}
                                        Err(e) => {
                                            warn!(
                                                peer = %ctx.peer_addr,
                                                error = %e,
                                                "Failed to park response batch (byte cap)"
                                            );
                                            return;
                                        }
                                    }

                                }

                                let read_start = perf.map(|_| Instant::now());
                                let next = match read_message_step_nonblocking(&mut stream, state, ctx, streaming_state).await {
                                    Ok(r) => r,
                                    Err(e) => {
                                        finish_after_read_exit(
                                            &mut stream,
                                            &e,
                                            &orderly_exit,
                                            ctx.peer_addr,
                                            partial_frame_possible(&pending_ordinary_write, &pending_stream_cmd),
                                        ).await;
                                        return;
                                    }
                                };
                                if next.progressed || next.result.is_some() {
                                    inbound_activity_counter.fetch_add(1, Ordering::SeqCst);
                                    if liveness_probe_waiters.load(Ordering::SeqCst) > 0 {
                                        inbound_activity_notify.notify_waiters();
                                    }
                                }
                                if let (Some(perf), Some(start)) = (perf, read_start) {
                                    if next.progressed || next.result.is_some() {
                                        perf.read_calls.fetch_add(1, Ordering::Relaxed);
                                        perf.read_ns.fetch_add(
                                            start.elapsed().as_nanos() as u64,
                                            Ordering::Relaxed,
                                        );
                                    }
                                }

                                if let Some(result) = next.result {
                                    drained += 1;
                                    drain_batch_limit =
                                        drain_batch_limit.max(read_batch_limit_for(&result));
                                    // See the matching comment on the primary
                                    // drain loop: defer inline-budget asks while
                                    // a parked write can still progress.
                                    match ask_budget_action(
                                        actor_ask_correlation_id(&result).is_some(),
                                        local_streaming_queue.is_full(),
                                        inline_response_budget_exhausted(
                                            &pending_ordinary_write,
                                            &response_batch,
                                        ),
                                        deferred_asks_total_bytes(&deferred_asks)
                                            .saturating_add(message_read_result_bytes(&result))
                                            > MAX_DEFERRED_ASK_BYTES,
                                    ) {
                                        AskBudgetAction::Dispatch => {}
                                        AskBudgetAction::Nack => {
                                            if local_streaming_queue.has_room_for_ask_nack_occupying(pending_ask_nack_occupancy(&pending_ordinary_write)) {
                                                if let Err(error) = queue_ask_backpressure_nack(
                                                    &mut local_streaming_queue,
                                                    &result,
                                                ) {
                                                    warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                                    return;
                                                }
                                                continue;
                                            }
                                            if let Err(error) = park_deferred_ask(
                                                &mut deferred_asks,
                                                result,
                                                &mut local_streaming_queue,
                                                pending_ask_nack_occupancy(&pending_ordinary_write),
                                            ) {
                                                warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                                return;
                                            }
                                            break;
                                        }
                                        AskBudgetAction::Defer => {
                                            if let Err(error) = park_deferred_ask(
                                                &mut deferred_asks,
                                                result,
                                                &mut local_streaming_queue,
                                                pending_ask_nack_occupancy(&pending_ordinary_write),
                                            ) {
                                                warn!(peer = %ctx.peer_addr, error = %error, "ask capacity invariant violated; closing connection");
                                                return;
                                            }
                                            break;
                                        }
                                    }
                                    let fast_result = match try_handle_fast_io(
                                        result,
                                        ctx,
                                        &mut stream,
                                        &bytes_written_counter,
                                        &mut bytes_since_flush,
                                        &mut response_batch,
                                        &mut local_streaming_queue,
                                        &mut wrote_fast_responses,
                                        perf,
                                    )
                                    .await
                                    {
                                        Ok(result) => result,
                                        Err(e) => {
                                            warn!(
                                                peer = %ctx.peer_addr,
                                                error = %e,
                                                "Failed to process fast IO message"
                                            );
                                            if is_ask_capacity_violation(&e) {
                                                return; // fail closed; never silently lose a consumed ask
                                            }
                                            if is_streaming_admission_backpressure(&e) {
                                                break;
                                            }
                                            None
                                        }
                                    };
                                    let Some(result) = fast_result else {
                                        continue;
                                    };
                                    if let Some(registry) = ctx.registry_weak.upgrade() {
                                        if let Err(e) = process_read_result_io(
                                            result,
                                            streaming_state,
                                            &registry,
                                            ctx.peer_addr,
                                            ctx.session_source,
                                            Some(instance_id),
                                            ctx.authenticated_peer_id.as_deref(),
                                            ctx.response_correlation.as_ref().map(|c| c.as_ref()),
                                            ctx.response_writer.as_ref(),
                                            ctx.sync_actor_handler.as_ref().map(|v| &**v),
                                            &mut stream,
                                            &bytes_written_counter,
                                            &mut bytes_since_flush,
                                            &mut response_batch,
                                            &mut local_streaming_queue,
                                            perf,
                                        )
                                        .await
                                            {
                                                warn!(
                                                    peer = %ctx.peer_addr,
                                                    error = %e,
                                                    "Failed to process message on IO task"
                                                );
                                                if is_ask_capacity_violation(&e) {
                                                    return; // fail closed; never silently lose a consumed ask
                                                }
                                                if is_streaming_admission_backpressure(&e) {
                                                    break;
                                                }
                                            }
                                    } else {
                                        warn!(
                                            peer = %ctx.peer_addr,
                                            "Registry dropped, stopping IO task"
                                        );
                                        return;
                                    }
                                } else if !next.progressed {
                                    break;
                                }
                            }

                            if pending_stream_cmd.is_none() {
                                if let Err(e) = park_ask_response_batch(
                                    &mut pending_ordinary_write,
                                    &mut response_batch,
                                ) {
                                    warn!(
                                        peer = %ctx.peer_addr,
                                        error = %e,
                                        "Failed to park response batch"
                                    );
                                    return;
                                }

                            }
                            // Ensure request/response traffic does not sit in TLS buffers on
                            // quiet links. The idle branch has no outer fast-flush checkpoint
                            // after this select arm, so flush direct/actor responses here.
                            if bytes_since_flush > 0 {
                                match bounded_stream_flush(
                                    &mut stream,
                                    &mut stream_write_wedged_since,
                                    &mut stream_flush_wedged_since,
                                )
                                .await
                                {
                                    AutoFlushOutcome::Completed => {
                                        bytes_since_flush = 0;
                                        flush_pending.store(false, Ordering::Release);
                                    }
                                    AutoFlushOutcome::StillPending => {}
                                    AutoFlushOutcome::TearDown => return,
                                }
                            }
                        }
                        // Wake on new outbound writes even if the socket is currently idle for reads.
                        // Without this, a mostly-write workload (e.g., initial gossip propagation)
                        // can stall until an unrelated read event occurs.
                        _ = immediate_write_queue.data_notify.notified(), if pending_immediate_cmd.is_none() => {
                            pending_immediate_cmd = immediate_write_queue.pop();
                        }
                        _ = write_queue.data_notify.notified(), if pending_cmd.is_none() => {
                            pending_cmd = write_queue.pop();
                        }
                        _ = reply_ready_notify.notified() => {
                            // A lease activation may be the only event on a
                            // quiet, read-enabled connection. The next loop
                            // turn drains the ready queue with the same
                            // subscribe-before-check ordering.
                        }
                        // Deliberately NOT also waiting on either queue's
                        // `space_notify` here: this task is the consumer,
                        // not a producer, so it has nothing to do when space
                        // frees up. `notify_space()` wakes with `notify_one`
                        // (one permit per freed slot, see `constants.rs`),
                        // which delivers to whichever waiter registered
                        // earliest -- a no-op branch re-registered on every
                        // idle-loop iteration would repeatedly steal that
                        // permit from an actually-blocked producer parked in
                        // `push()`, starving it under sustained backpressure.
                        _ = streaming_queue.data_notify.notified() => {
                            // Wake on streaming commands; drained at the top of the loop.
                        }
                        _ = async {
                            if let Some(deadline) = stream_reap_deadline {
                                tokio::time::sleep_until(deadline).await;
                            }
                        }, if stream_reap_deadline.is_some() => {
                            if !streaming_state.cleanup_stale() {
                                warn!(
                                    peer = %ctx.peer_addr,
                                    "Rejected-stream tombstone budget exhausted while reaping stale \
                                     streams on idle link; closing connection"
                                );
                                return;
                            }
                            last_cleanup = std::time::Instant::now();
                        }
                    }
                } else {
                    // Pre-park drain; see the read-armed variant above.
                    match outbound_stream_tracker.take_ready_wire_abort_with_queue(
                        &aborted_streams,
                        Some(&streaming_queue),
                        pending_command_stream_id(pending_stream_cmd.as_ref()),
                    ) {
                        Ok(Some((stream_id, reason))) => {
                            pending_stream_cmd =
                                Some(PendingStreamingCommand::local(StreamingCommand::Abort {
                                    stream_id,
                                    reason,
                                }));
                            continue;
                        }
                        Ok(None) => {}
                        Err(SuppressionTableOverflow) => {
                            warn!(
                                peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                "outbound stream suppression table overflow; retiring connection"
                            );
                            return;
                        }
                    }
                    if pending_stream_cmd.is_none()
                        && let Some(record) = reply_slots.pop_ready()
                    {
                        #[cfg(test)]
                        reply_slots.lease_test_gate().observe_selection();
                        pending_stream_cmd = Some(PendingStreamingCommand::local(
                            StreamingCommand::LeasedResponse(Box::new(LeasedResponse {
                                record,
                                stage: LeasedResponseStage::Reserved,
                            })),
                        ));
                        continue;
                    }
                    if pending_immediate_cmd.is_none()
                        && let Some(cmd) = immediate_write_queue.prepare_park()
                    {
                        pending_immediate_cmd = Some(cmd);
                        continue;
                    }
                    if pending_cmd.is_none()
                        && let Some(cmd) = write_queue.prepare_park()
                    {
                        pending_cmd = Some(cmd);
                        continue;
                    }
                    if pending_stream_cmd.is_none()
                        && let Some(cmd) = streaming_queue.prepare_park()
                    {
                        match outbound_stream_tracker.should_skip_queued_command_with_queue(
                            &aborted_streams,
                            &cmd,
                            Some(&streaming_queue),
                            None,
                        ) {
                            Ok(true) => {
                                streaming_queue.notify_space();
                                continue;
                            }
                            Ok(false) => {
                                pending_stream_cmd = Some(PendingStreamingCommand::shared(cmd));
                                continue;
                            }
                            Err(SuppressionTableOverflow) => {
                                warn!(
                                    peer = ?read_context.as_ref().map(|c| c.peer_addr),
                                    "outbound stream suppression table overflow; retiring connection"
                                );
                                return;
                            }
                        }
                    }
                    let reply_ready_notify = reply_slots.notify();
                    tokio::select! {
                        _ = reply_ready_notify.notified() => {}
                        _ = streaming_queue.data_notify.notified() => {
                            // Wake on streaming commands; drained at the top of the loop.
                        }
                        _ = immediate_write_queue.data_notify.notified(), if pending_immediate_cmd.is_none() => {
                            pending_immediate_cmd = immediate_write_queue.pop();
                        }
                        _ = write_queue.data_notify.notified(), if pending_cmd.is_none() => {
                            pending_cmd = write_queue.pop();
                        }
                        // See the read-armed variant above: this consumer
                        // task must not also register on either queue's
                        // `space_notify`, or its no-op wakeup can steal the
                        // single-permit `notify_one` meant for a genuinely
                        // blocked producer.
                    }
                }
            }

            if let Some(perf) = perf {
                if perf_last.elapsed() >= perf_interval {
                    let (
                        read_calls,
                        read_ns,
                        handle_calls,
                        handle_ns,
                        write_calls,
                        write_ns,
                        ask_write_calls,
                        ask_write_ns,
                    ) = perf.snapshot_and_reset();
                    let read_us = read_ns as f64 / 1000.0;
                    let handle_us = handle_ns as f64 / 1000.0;
                    let write_us = write_ns as f64 / 1000.0;
                    let ask_write_us = ask_write_ns as f64 / 1000.0;
                    info!(
                        read_calls,
                        handle_calls,
                        write_calls,
                        ask_write_calls,
                        read_us = read_us,
                        handle_us = handle_us,
                        write_us = write_us,
                        ask_write_us = ask_write_us,
                        read_avg_us = read_us / (read_calls.max(1) as f64),
                        handle_avg_us = handle_us / (handle_calls.max(1) as f64),
                        write_avg_us = write_us / (write_calls.max(1) as f64),
                        ask_write_avg_us = ask_write_us / (ask_write_calls.max(1) as f64),
                        "IO PERF"
                    );
                    perf_last = Instant::now();
                }
            }
        }

        // Forced retirement sets exit_flag before shutdown_signal. The IO
        // task may reach this point before its JoinHandle observes abort.
        if exit_flag.load(Ordering::Acquire) {
            return;
        }
        // An orderly close is safe only at a frame boundary.
        let partial_frame_possible =
            partial_frame_possible(&pending_ordinary_write, &pending_stream_cmd);
        if !partial_frame_possible && close_stream_gracefully(&mut stream).await {
            orderly_exit.store(true, Ordering::Release);
        }
    }

    /// The invariant this method enforces, for every `WritePayload` this
    /// crate can enqueue: **no frame may be enqueued whose real byte count
    /// disagrees with its own control word.** Every `write_*_header`
    /// constructor in `framing.rs` encodes `body_len` as
    /// `fixed_header_len + payload_len` for the exact lengths it was called
    /// with (see `checked_body_len`); nothing downstream re-derives or
    /// re-checks that promise before the bytes actually go on the wire. A
    /// caller that builds a header from one length and then supplies
    /// (header, payload) pieces whose real, combined length disagrees would
    /// desync the peer's frame parser -- worse than a merely oversize
    /// frame, which the peer at least rejects cleanly as `MessageTooLarge`
    /// without losing its place in the stream.
    ///
    /// This runs once, at the single point every inline (non-streaming)
    /// write funnels through -- called from all four `enqueue_*` functions
    /// below -- so it does not matter whether the caller went through
    /// `ConnectionHandle::reject_oversize_inline`'s pre-check, a narrower
    /// pre-check (`ask_responder`'s streaming-threshold-only lanes), or no
    /// pre-check at all: an inline send whose declared and actual lengths
    /// disagree, or whose declared length exceeds `max_message_size`,
    /// cannot reach the write queue. A pre-check upstream of this one is
    /// still worth keeping where it exists (it can reject before spending a
    /// header build, an `AlignedBytes` conversion, etc.), but none of them
    /// is load-bearing for correctness anymore -- this is.
    ///
    /// For every header-carrying variant, "real byte count" is computed
    /// from the exact slices the write loop (`io_task`, below) actually
    /// puts on the wire for that variant -- `header_len`-truncated arrays,
    /// an optional `prefix`, `Buf::remaining()` for pooled payloads -- not
    /// just `payload.len()`, so this cannot be fooled by a header/payload
    /// pair built from two different lengths.
    ///
    /// PR #183 review, round 10: this used to be documented as a list of
    /// call sites (which public method constructs which variant, and what
    /// each one happens to validate). That list has been revised twice
    /// across this review, and a path not on it turned up again both
    /// times, because a hand-maintained list of call sites is exactly as
    /// complete as its last audit. Stated instead as an exhaustive
    /// property of `WritePayload` the enum: every variant falls into
    /// exactly one of two categories, and the `match` a few lines below
    /// this comment is exhaustive over them -- adding a variant that
    /// doesn't fit either one fails to compile, not just fails to be
    /// remembered.
    ///
    /// PR #183 review, round 11 introduced (and round 12 retired) an
    /// opaque-vs-framed split on `Single`, on the theory that content
    /// cannot answer "is this a frame" and the caller should declare it
    /// instead. That theory was right about content-sniffing, wrong about
    /// there being a legitimate opaque case to declare: **this crate's
    /// wire protocol has no concept of unframed bytes.** Every read path
    /// (`read_message_step_poll`/`read_message_step_nonblocking` in `read_pipeline.rs`)
    /// unconditionally decodes a control word from whatever arrives on the
    /// stream and fails the connection (`"unknown V5 wire kind"`) if it
    /// doesn't decode -- there is no raw-passthrough read mode a sender
    /// could target with genuinely opaque bytes. `Single` backs
    /// `write_bytes_control`/`write_bytes_ask`/`write_bytes_nonblocking`
    /// and the `ConnectionHandle` methods built on them
    /// (`send_data`/`send_raw_bytes`/`send_bytes_zero_copy`/
    /// `send_binary_message`); none of those methods has a caller anywhere
    /// in this crate today, but every one whose doc comment says anything
    /// about shape (`send_data`: "pre-serialized data"; `send_binary_message`:
    /// "already has length prefix") describes a complete frame, and the
    /// peer-side fact above means that is the *only* coherent contract for
    /// content these methods put on a V5-framed connection, not a matter
    /// of which docstring is technically most convenient to read. `Single`
    /// therefore gets the same per-frame walk `TrustedFrame`'s
    /// producers already know their bytes would pass, just not the
    /// exemption from having to prove it.
    ///
    /// - **Self-built, trusted bytes: `TrustedFrame`.** Exempt
    ///   unconditionally. Constructible only via `pub(crate)` methods (see
    ///   the variant's own doc comment for the exhaustive list of internal
    ///   call sites), so every possible producer is enumerable by
    ///   visibility, not by convention, and each one already built the
    ///   complete, valid bytes itself before enqueueing -- there is
    ///   nothing left here to check.
    /// - **Caller-observable bytes: every other variant.** The exact
    ///   content, or the exact length, was supplied by (or on behalf of) a
    ///   caller outside this trusted-construction boundary, so it is
    ///   validated before it can reach the write queue. What "validated"
    ///   means differs by what each variant structurally has to check
    ///   against:
    ///   - `HeaderPayload`/`HeaderInline`/`HeaderInlineAligned`/
    ///     `HeaderInline32`/`HeaderPooled`/`HeaderInlinePooled`/
    ///     `DirectAskInline` carry a header slice with its own embedded
    ///     control word: decode it from the exact bytes the write loop will
    ///     actually send (`header[..header_len]` for the three variants
    ///     that truncate a fixed-size array with a separate declared
    ///     length, the whole slice for the others, which have none), and
    ///     compare the total it declares against the real total the write
    ///     loop will produce for that exact command. `HeaderInline`/
    ///     `HeaderInlineAligned`/`HeaderInlinePooled` additionally
    ///     bounds-check `header_len` (and `HeaderInlinePooled`'s
    ///     `prefix_len`) against their backing arrays first -- the write
    ///     loop slices `&header[header_off..header_len]` unconditionally,
    ///     so an out-of-range length must be refused here, not left to
    ///     panic the write loop.
    ///   - `Buf` carries no header slice of its own, only a caller-declared
    ///     `expected_len` captured when the header it is chained onto was
    ///     built: compare that against `buf.remaining()`, then peek
    ///     `buf.chunk()` (a non-consuming read) for the leading bytes,
    ///     decode a control word from them, and require its declared total
    ///     equal `expected_len` exactly -- the same "decode what the wire
    ///     actually gets" rule as the header-carrying variants, applied to
    ///     `Buf`'s own leading bytes instead of a separate header field.
    ///   - `Single` carries no separately-declared length *or* header
    ///     slice at all -- whatever control word exists is embedded in
    ///     the content itself, at an offset this method has to walk to
    ///     find. `reject_oversize_single` (below) enforces a closure
    ///     property rather than checking a length: a `Single` write is
    ///     accepted only if it consists of exactly N complete V5 frames,
    ///     N >= 0, each within `max_message_size`, with nothing left
    ///     over -- see that method's own doc comment for the full
    ///     invariant and why it is sufficient on its own.
    fn reject_oversize_write_payload(&self, payload: &WritePayload) -> Result<()> {
        // `Buf` has no header slice to decode a control word from; check it
        // against its own caller-declared `expected_len` and return early.
        if let WritePayload::Buf { buf, expected_len } = payload {
            let actual_len = buf.remaining();
            if actual_len != *expected_len {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "Buf write declared {expected_len} bytes but the buffer \
                         actually has {actual_len} remaining -- refusing to send a \
                         frame whose header would disagree with its own body"
                    ),
                )));
            }

            // PR #183 review, round 15: `body_len` used to be derived as
            // `expected_len.saturating_sub(LENGTH_PREFIX_LEN)` -- a bare
            // arithmetic relationship to the caller's own claimed aggregate
            // length, never to anything actually embedded in `buf`. That let
            // two things through: a 1-3 byte `Buf` write, where the
            // `saturating_sub` silently floors to a `body_len` of 0 with no
            // control word present at all; and an oversized frame smuggled
            // across several separate `Buf` calls, since nothing here ever
            // decoded a real control word to confirm this write's own bytes
            // are the *whole* frame its length claims, only that the claim
            // and `buf.remaining()` agree with each other.
            //
            // `Buf::chunk()` (unlike `advance()`) takes `&self`, so it can be
            // called here through the shared reference this method holds
            // without disturbing the cursor the write loop will actually
            // consume from later -- this is a peek, not a consume. For the
            // one production producer (`ConnectionHandle::send_response_buf`,
            // which chains a freshly built `Bytes` header onto the caller's
            // payload) the first chunk *is* the complete header, since the
            // leading `Bytes` component of a `Chain` hasn't been advanced yet
            // and is handed back whole by `chunk()` while it still has
            // remaining bytes -- so this reliably sees the real leading bytes
            // the write loop will send first. A future producer whose `Buf`
            // impl cannot present at least 4 contiguous leading bytes here is
            // refused rather than guessed at, the same conservative choice
            // made for every other variant in this method.
            let chunk = buf.chunk();
            if chunk.len() < framing::LENGTH_PREFIX_LEN {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "Buf write's first available chunk supplies only {} byte(s), \
                         too few to contain a complete V5 control word ({} bytes) -- \
                         refusing a write that is not a whole, verifiable frame",
                        chunk.len(),
                        framing::LENGTH_PREFIX_LEN,
                    ),
                )));
            }
            let mut control_word = [0u8; framing::LENGTH_PREFIX_LEN];
            control_word.copy_from_slice(&chunk[..framing::LENGTH_PREFIX_LEN]);
            let Some(control) = framing::decode_control(control_word) else {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "Buf write's leading bytes do not decode as a valid V5 control \
                     word -- refusing a write that is not a whole, verifiable frame",
                )));
            };
            let declared_total = framing::LENGTH_PREFIX_LEN + control.body_len;
            if declared_total != actual_len {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "Buf write's own control word declares {declared_total} total \
                         bytes but the write is {actual_len} -- refusing to enqueue a \
                         write that is not exactly the one complete frame its own \
                         control word describes"
                    ),
                )));
            }
            if control.body_len > self.max_message_size {
                return Err(GossipError::MessageTooLarge {
                    size: control.body_len,
                    max: self.max_message_size,
                });
            }
            return Ok(());
        }
        if matches!(payload, WritePayload::TrustedFrame(_)) {
            return Ok(());
        }
        if let WritePayload::Single(data) = payload {
            return self.reject_oversize_single(data);
        }

        // Every other variant: pair the header bytes the write loop will
        // actually decode a control word from with the *real* total byte
        // count (header + optional prefix + payload) that loop will
        // actually put on the wire for this exact command.
        let (control_source, actual_total): (&[u8], usize) = match payload {
            WritePayload::HeaderPayload { header, payload } => {
                (header.as_ref(), header.len() + payload.len())
            }
            WritePayload::HeaderInline {
                header,
                header_len,
                payload,
            } => {
                let header_len = *header_len as usize;
                // PR #183 review, round 15: `header_len` used to be trusted
                // for `actual_total` but never bounds-checked against
                // `header`'s own backing array, and the control word used to
                // be decoded from `&header[..]` (all 16 bytes) regardless of
                // `header_len` -- but the write loop below (`io_task`'s
                // `HeaderInline` arm) only ever sends `&header[..header_len]`.
                // A `header_len` too small to hold a control word (0-3) could
                // pass with a real-looking decode read from bytes past what
                // the wire actually gets, and a `header_len` above 16 passed
                // validation here and then panicked the write loop slicing
                // `&header[header_off..header_len]` out of a 16-byte array.
                // Both are refused here now, before either can happen.
                if header_len > header.len() {
                    return Err(GossipError::Network(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "header_len {header_len} exceeds the {}-byte backing \
                             array -- refusing a write the write loop would panic \
                             slicing",
                            header.len(),
                        ),
                    )));
                }
                (&header[..header_len], header_len + payload.len())
            }
            WritePayload::HeaderInlineAligned {
                header,
                header_len,
                payload,
            } => {
                let header_len = *header_len as usize;
                // Same bounds-check and same-slice-as-the-wire decode as
                // `HeaderInline` above -- see that arm's comment.
                if header_len > header.len() {
                    return Err(GossipError::Network(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "header_len {header_len} exceeds the {}-byte backing \
                             array -- refusing a write the write loop would panic \
                             slicing",
                            header.len(),
                        ),
                    )));
                }
                (&header[..header_len], header_len + payload.len())
            }
            WritePayload::HeaderInline32 { header, payload } => {
                // Always sent as the full fixed-size array -- there is no
                // `header_len` field because this header kind has no
                // variable-length inline form (see `write_header_and_payload_control_inline32`).
                (&header[..], header.len() + payload.len())
            }
            WritePayload::HeaderPooled {
                header,
                prefix,
                payload,
            } => {
                let prefix_len = prefix.as_ref().map(bytes::Bytes::len).unwrap_or(0);
                (
                    header.as_ref(),
                    header.len() + prefix_len + payload.remaining(),
                )
            }
            WritePayload::HeaderInlinePooled {
                header,
                header_len,
                prefix,
                prefix_len,
                payload,
            } => {
                let header_len = *header_len as usize;
                // Same bounds-check and same-slice-as-the-wire decode as
                // `HeaderInline` above -- see that arm's comment. The write
                // loop (`io_task`'s `HeaderInlinePooled` arm) slices
                // `&header[header_off..header_len]` the same way.
                if header_len > header.len() {
                    return Err(GossipError::Network(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        format!(
                            "header_len {header_len} exceeds the {}-byte backing \
                             array -- refusing a write the write loop would panic \
                             slicing",
                            header.len(),
                        ),
                    )));
                }
                // The write loop only ever sends the prefix bytes when
                // `prefix` is `Some` (see `io_task`'s `HeaderInlinePooled`
                // arm) -- a stale, unused `prefix_len` when `prefix` is
                // `None` must not count toward the real byte total. When it
                // is `Some`, the write loop slices
                // `&prefix[prefix_off..prefix_len]` out of the same
                // fixed-size array, so `prefix_len` needs the identical
                // bounds-check `header_len` gets above -- an out-of-range
                // value here panics the write loop exactly the same way.
                let prefix_len = if let Some(prefix) = prefix {
                    let prefix_len = *prefix_len as usize;
                    if prefix_len > prefix.len() {
                        return Err(GossipError::Network(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            format!(
                                "prefix_len {prefix_len} exceeds the {}-byte backing \
                                 array -- refusing a write the write loop would panic \
                                 slicing",
                                prefix.len(),
                            ),
                        )));
                    }
                    prefix_len
                } else {
                    0
                };
                (
                    &header[..header_len],
                    header_len + prefix_len + payload.remaining(),
                )
            }
            WritePayload::DirectAskInline { header, payload } => {
                // Always sent as the full fixed-size array (see
                // `write_direct_ask_inline`) -- no separate length field.
                (&header[..], header.len() + payload.len())
            }
            WritePayload::Single(_) | WritePayload::TrustedFrame(_) | WritePayload::Buf { .. } => {
                unreachable!(
                    "Single/TrustedFrame return early above this match; Buf is handled before it"
                )
            }
        };

        // PR #183 review, round 14: the same closure property round 13
        // applied to `Single` -- "what reaches the wire must be a whole
        // number of complete frames" -- applies here too, however the
        // frame was split between `header` and `payload`. A header
        // shorter than a control word, or one that doesn't decode as one,
        // used to return `Ok(())` here without inspecting `actual_total`
        // at all: a caller could hand `write_header_and_payload_control`
        // an empty or 1-3 byte `header` and put a complete oversized V5
        // frame in `payload`, and this check would never see it. Both
        // cases are refused outright now, the same as an unrecognizable
        // or too-short remainder in `reject_oversize_single`.
        if control_source.len() < framing::LENGTH_PREFIX_LEN {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "header supplies only {} byte(s), too few to contain a complete V5 \
                     control word ({} bytes) -- refusing a write that is not a whole \
                     number of complete frames",
                    control_source.len(),
                    framing::LENGTH_PREFIX_LEN,
                ),
            )));
        }
        let mut control_word = [0u8; framing::LENGTH_PREFIX_LEN];
        control_word.copy_from_slice(&control_source[..framing::LENGTH_PREFIX_LEN]);
        let Some(control) = framing::decode_control(control_word) else {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "header's leading bytes do not decode as a valid V5 control word -- \
                 refusing a write that is not a whole number of complete frames",
            )));
        };

        let expected_total = framing::LENGTH_PREFIX_LEN + control.body_len;
        if actual_total != expected_total {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "frame's control word declares {expected_total} total bytes but \
                     the write would actually produce {actual_total} -- refusing to \
                     enqueue a frame whose header disagrees with its own body"
                ),
            )));
        }
        if control.body_len > self.max_message_size {
            return Err(GossipError::MessageTooLarge {
                size: control.body_len,
                max: self.max_message_size,
            });
        }
        Ok(())
    }

    /// Size gate for `WritePayload::Single` -- see the note on it above.
    ///
    /// PR #183 review, round 13: this enforces a closure property rather
    /// than a list of blocked shapes -- **a `Single` write is accepted if
    /// and only if it consists of exactly N complete V5 frames, N >= 0,
    /// each within `max_message_size`, with nothing left over.** That
    /// property is sufficient on its own, independent of how a caller
    /// splits its writes: the concatenation of any sequence of
    /// closure-satisfying writes is itself a sequence of complete frames
    /// with no oversized frame among them, by induction on the number of
    /// writes -- there is no split point across separate calls this
    /// leaves open, because every accepted write's own bytes are already
    /// exactly some whole number of frames on their own.
    ///
    /// Nine rounds of this review each found a different way to violate
    /// that property while looking locally harmless: an oversized frame's
    /// *aggregate* length judged instead of each frame's own (round 6), a
    /// truncated body (round 7's chunking), a lone header with its body
    /// supplied later (round 10), and a truncated *control word* -- fewer
    /// than `LENGTH_PREFIX_LEN` bytes left over, which the previous
    /// version's `saturating_sub` silently zeroed into "small enough,
    /// accept it" (this round). Every one of those was the same mistake:
    /// accepting a remainder that is not itself a whole number of complete
    /// frames. This version has no remainder-shaped exception -- the walk
    /// below either consumes `data` exactly via complete frames, or it
    /// returns an error; there is no bare-length fallback for content that
    /// fails to decode, because content that fails to decode cannot be
    /// "N complete frames" for any N, and (per the note on
    /// `reject_oversize_write_payload` above) this crate's wire protocol
    /// has no shape such content could legitimately take instead.
    ///
    /// Each decoded frame is checked against `max_message_size` on its own
    /// `body_len`, not the buffer's aggregate length -- two valid 100-byte
    /// frames concatenated into one 208-byte `Single` are exactly as
    /// acceptable as two separate writes of them would have been, even
    /// though 208 alone would fail a whole-buffer ceiling.
    ///
    /// `offset` strictly increases by at least `LENGTH_PREFIX_LEN` each
    /// iteration (every decoded frame is at least that many bytes), so
    /// this terminates in at most `data.len() / LENGTH_PREFIX_LEN`
    /// iterations -- no adversarially-crafted content can loop it.
    fn reject_oversize_single(&self, data: &[u8]) -> Result<()> {
        let mut offset = 0usize;
        while offset < data.len() {
            let remaining = data.len() - offset;
            if remaining < framing::LENGTH_PREFIX_LEN {
                // PR #183 review, round 13: fewer bytes remain than a
                // control word needs. A nonempty remainder this short is
                // not "close enough" to a complete frame to accept --
                // it is not a whole number of complete frames at all, the
                // one shape this method exists to guarantee. Without this,
                // a caller could send the first `remaining` bytes of a
                // control word declaring an oversized body in one `Single`
                // write (too short to even attempt a decode, so the old
                // code fell through to a bare-length check that a 1-3 byte
                // remainder always passes), then the rest of the control
                // word plus the body in further writes -- reconstructing
                // the same split-frame bypass every earlier round closed
                // for longer remainders.
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "{remaining} byte(s) remain at offset {offset}, too few to contain \
                         a complete V5 control word ({} bytes) -- refusing a Single write \
                         that is not a whole number of complete frames",
                        framing::LENGTH_PREFIX_LEN,
                    ),
                )));
            }
            let mut control_word = [0u8; framing::LENGTH_PREFIX_LEN];
            control_word.copy_from_slice(&data[offset..offset + framing::LENGTH_PREFIX_LEN]);
            let Some(control) = framing::decode_control(control_word) else {
                // PR #183 review, round 13: enough bytes remain to hold a
                // control word, but they do not decode as one. This is not
                // "opaque content, judge it by length instead" (round 12
                // retired that interpretation crate-wide) -- it is content
                // that is not a whole number of complete frames, the same
                // violation as every other rejection in this method, so it
                // gets the same treatment: refused outright, not
                // length-bounded and let through.
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "{remaining} byte(s) remain at offset {offset}; the leading \
                         {} bytes do not decode as a valid V5 control word -- refusing \
                         a Single write that is not a whole number of complete frames",
                        framing::LENGTH_PREFIX_LEN,
                    ),
                )));
            };
            let frame_total = framing::LENGTH_PREFIX_LEN + control.body_len;
            if remaining < frame_total {
                // PR #183 review, round 10 (reaffirmed rounds 12-13): a
                // `Single` write that begins a frame it does not complete
                // is refused outright, not judged as if the missing bytes
                // simply weren't there -- otherwise a caller could split
                // one frame's header (declaring an arbitrary, possibly
                // oversized body) from its body across separate `Single`
                // writes: each individual call would supply too few bytes
                // to look like a complete frame, so each one would pass,
                // while the peer reassembled the whole frame from the
                // continuous TCP stream anyway (write() boundaries are
                // invisible on the wire). A `Single` write cannot assert
                // "the rest is coming in a later call" the way an internal
                // `TrustedFrame` producer can assert "I already built the
                // rest myself."
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "control word at offset {offset} declares a {frame_total}-byte \
                         frame (kind {:?}, body_len {}) but this write only supplies \
                         {remaining} bytes from that offset -- refusing a Single write \
                         that begins a frame it does not complete; a frame split across \
                         separate public calls cannot be validated per-call",
                        control.kind, control.body_len,
                    ),
                )));
            }
            if control.body_len > self.max_message_size {
                return Err(GossipError::MessageTooLarge {
                    size: control.body_len,
                    max: self.max_message_size,
                });
            }
            offset += frame_total;
        }
        Ok(())
    }

    /// Only a full queue returns the original command for an awaited retry.
    /// Count the submission once, never again when capacity becomes available.
    #[inline]
    fn submit_payload(
        &self,
        queue: &WriteQueue,
        payload: WritePayload,
        wrap: impl FnOnce(WritePayload) -> WriteCommand,
    ) -> Result<Option<WriteCommand>> {
        if self.exit_flag.load(Ordering::Acquire) {
            return Err(GossipError::ConnectionClosed(self.addr));
        }
        if self.shutdown_signal.load(Ordering::Acquire) {
            return Err(GossipError::Shutdown);
        }
        self.reject_oversize_write_payload(&payload)?;
        self.sequence_counter.fetch_add(1, Ordering::Relaxed);
        match queue.try_push(wrap(payload)) {
            Ok(()) => {
                queue.notify_data();
                Ok(None)
            }
            Err(WriteTryPushError::Full(command)) => Ok(Some(command)),
            Err(WriteTryPushError::Closed(_) | WriteTryPushError::ClosedDropped) => {
                Err(GossipError::ConnectionClosed(self.addr))
            }
        }
    }

    async fn enqueue_write(&self, payload: WritePayload) -> Result<()> {
        if let Some(cmd) = self.submit_payload(&self.write_queue, payload, WriteCommand::Payload)? {
            self.write_queue.push(cmd).await?;
        }
        Ok(())
    }

    async fn enqueue_ask_write(&self, payload: WritePayload) -> Result<()> {
        if let Some(cmd) =
            self.submit_payload(&self.write_queue, payload, WriteCommand::AskPayload)?
        {
            self.write_queue.push(cmd).await?;
        }
        Ok(())
    }

    fn enqueue_write_nonblocking(&self, payload: WritePayload) -> Result<()> {
        match self.submit_payload(&self.write_queue, payload, WriteCommand::Payload)? {
            None => Ok(()),
            Some(_) => Err(GossipError::WriteQueueFull),
        }
    }

    async fn enqueue_immediate_write(&self, payload: WritePayload) -> Result<()> {
        let queue = &self.immediate_write_queue;
        if let Some(cmd) = self.submit_payload(queue, payload, WriteCommand::ImmediatePayload)? {
            queue.push(cmd).await?;
        }
        Ok(())
    }

    fn enqueue_immediate_write_nonblocking(&self, payload: WritePayload) -> Result<()> {
        match self.submit_payload(
            &self.immediate_write_queue,
            payload,
            WriteCommand::ImmediatePayload,
        )? {
            None => Ok(()),
            Some(_) => Err(GossipError::WriteQueueFull),
        }
    }

    pub async fn write_bytes_ask(&self, data: bytes::Bytes) -> Result<()> {
        self.enqueue_ask_write(WritePayload::Single(data)).await
    }

    /// `pub(crate)`, deliberately not `pub`: constructs `WritePayload::TrustedFrame`,
    /// which `reject_oversize_write_payload` never validates. See that
    /// variant's own doc comment for exactly which callers this crate lets
    /// use it and why each is safe. Nothing outside this crate can reach
    /// this method, so nothing outside this crate can express an
    /// unvalidated write this way -- that restriction is enforced by
    /// visibility, not by a comment asking callers to be careful.
    pub(crate) async fn write_trusted_bytes_ask(&self, data: bytes::Bytes) -> Result<()> {
        self.enqueue_ask_write(WritePayload::TrustedFrame(data))
            .await
    }

    /// Queue a compact ActorAsk, installing its connection-local route first.
    /// Both frames use the one ordered writer queue; the small gate only spans
    /// enqueueing, so no response wait or network I/O is serialized here.
    /// Falls back to the uncompact `ActorAsk` frame when the route table has
    /// no slot available for a new (actor_id, type_hash) pair.
    pub async fn write_routed_actor_ask(
        &self,
        correlation_id: u32,
        actor_id: u64,
        type_hash: u32,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.write_routed_actor_ask_with_optional_request_id(
            correlation_id,
            actor_id,
            type_hash,
            payload,
            None,
        )
        .await
    }

    /// Queue an uncompact ActorAsk carrying a stable caller-controlled
    /// request id. Compact routed asks have no spare identity bytes, so an
    /// identity-bearing ask deliberately bypasses route-slot interning.
    pub async fn write_routed_actor_ask_with_request_id(
        &self,
        correlation_id: u32,
        actor_id: u64,
        type_hash: u32,
        payload: bytes::Bytes,
        request_id: u64,
    ) -> Result<()> {
        if request_id == 0 {
            return Err(crate::GossipError::InvalidConfig(
                "actor ask request id must be nonzero".to_string(),
            ));
        }
        self.write_routed_actor_ask_with_optional_request_id(
            correlation_id,
            actor_id,
            type_hash,
            payload,
            Some(request_id),
        )
        .await
    }

    async fn write_routed_actor_ask_with_optional_request_id(
        &self,
        correlation_id: u32,
        actor_id: u64,
        type_hash: u32,
        payload: bytes::Bytes,
        request_id: Option<u64>,
    ) -> Result<()> {
        if let Some(request_id) = request_id {
            crate::framing::reject_oversize_for_inline_send(
                crate::framing::ACTOR_ASK_HEADER_LEN,
                payload.len(),
                self.max_message_size,
            )?;
            self.wait_until_identified().await?;
            let header = crate::framing::try_write_actor_ask_header_with_request_id(
                correlation_id,
                actor_id,
                type_hash,
                payload.len(),
                Some(request_id),
            )?;
            return self
                .write_header_and_payload_ask_inline32(header, payload)
                .await;
        }

        // Fast pre-check before anything else, using the smaller of the two
        // possible header overheads below (`ROUTED_ACTOR_ASK_HEADER_LEN`):
        // an inline ask over `max_message_size` gets a fatal `MessageTooLarge`
        // read error from the receiver, tearing the whole connection down for
        // every other actor sharing it. This cannot false-reject -- neither
        // branch below ever needs less than this overhead -- so a clearly
        // oversized ask never waits on identification or takes the
        // route-bind gate for nothing. It is not sufficient on its own: the
        // unbound-route fallback below adds the larger `ACTOR_ASK_HEADER_LEN`
        // instead, and is re-checked precisely at that point.
        crate::framing::reject_oversize_for_inline_send(
            crate::framing::ROUTED_ACTOR_ASK_HEADER_LEN,
            payload.len(),
            self.max_message_size,
        )?;

        // A brand-new outbound connection gates this behind its own
        // identifying FullSync (see `begin_identify_gate`/`mark_identified`
        // in `finalize_new_outbound_connection`): a `RouteBind` must never
        // reach the write queue ahead of it, or the acceptor drops the
        // connection outright. No-op (returns immediately) for every other
        // handle, and for this same handle once identified.
        self.wait_until_identified().await?;

        let route = crate::route_interning::RouteKey {
            actor_id,
            type_hash,
        };
        // Fast lock-free path: if `route` has already had its `RouteBind`
        // frame enqueued onto the ordered write queue, skip `route_bind_gate`
        // completely so concurrent steady-state asks do not serialize across `.await`.
        if let Some(route_slot) = self.outbound_routes.slot_for(route) {
            let header = crate::framing::try_write_routed_actor_ask_header(
                correlation_id,
                route_slot,
                payload.len(),
            )?;
            return self
                .write_header_and_payload_ask_inline(header, 16, payload)
                .await;
        }

        // Slow path (first use of this route on this connection): serialize
        // slot reservation + `RouteBind` enqueue on `route_bind_gate`. A slot
        // is inserted into `outbound_routes` ONLY AFTER `RouteBind` enqueue
        // returns `Ok(())`, making allocation cancel-safe by construction.
        let route_slot = {
            let _route_guard = self.route_bind_gate.lock().await;
            if let Some(route_slot) = self.outbound_routes.slot_for(route) {
                route_slot
            } else {
                let Some(route_slot) = self.outbound_routes.reserve_slot() else {
                    drop(_route_guard);
                    // The connection-local slot space is exhausted (either the
                    // MAX_ROUTES_PER_CONNECTION cap, or, vanishingly rarely, the
                    // slot-id counter itself). Fall back to the uncompact
                    // `ActorAsk` frame after re-checking against its wider header.
                    crate::framing::reject_oversize_for_inline_send(
                        crate::framing::ACTOR_ASK_HEADER_LEN,
                        payload.len(),
                        self.max_message_size,
                    )?;
                    let header = crate::framing::try_write_actor_ask_header(
                        correlation_id,
                        actor_id,
                        type_hash,
                        payload.len(),
                    )?;
                    return self
                        .write_header_and_payload_ask_inline32(header, payload)
                        .await;
                };
                let bind = crate::framing::write_route_bind_header(route_slot, actor_id, type_hash);
                self.write_trusted_bytes_control(bytes::Bytes::copy_from_slice(&bind))
                    .await?;
                self.outbound_routes.commit(route, route_slot);
                route_slot
            }
        };
        let header = crate::framing::try_write_routed_actor_ask_header(
            correlation_id,
            route_slot,
            payload.len(),
        )?;
        self.write_header_and_payload_ask_inline(header, 16, payload)
            .await
    }

    /// Enqueue an `io_task`-originated terminal ask response or NACK without
    /// ever awaiting `write_queue.push().await`. Tries `immediate_write_queue`
    /// first, then non-blocking `write_queue`. If BOTH queues are saturated,
    /// fail closed by retiring the connection via `signal_shutdown()` rather
    /// than silently dropping the terminal outcome and stranding the remote
    /// caller until timeout.
    fn enqueue_critical_reply_or_retire(&self, payload: WritePayload) -> Result<()> {
        match self.submit_payload(
            &self.immediate_write_queue,
            payload,
            WriteCommand::ImmediatePayload,
        )? {
            None => Ok(()),
            Some(WriteCommand::ImmediatePayload(payload)) => {
                match self.enqueue_write_nonblocking(payload) {
                    Ok(()) => Ok(()),
                    Err(GossipError::WriteQueueFull) => {
                        warn!(
                            peer = %self.addr,
                            "both immediate_write_queue and write_queue full for terminal ask reply/NACK; retiring connection"
                        );
                        self.signal_shutdown();
                        Err(GossipError::WriteQueueFull)
                    }
                    Err(e) => Err(e),
                }
            }
            Some(_) => {
                self.signal_shutdown();
                Err(GossipError::WriteQueueFull)
            }
        }
    }

    /// Non-blocking ask NACK enqueue for `io_task`-originated protocol replies.
    /// Routes through `immediate_write_queue` first (with non-blocking fallback
    /// to `write_queue`, retiring the connection if both queues are full) so
    /// `io_task` never self-deadlocks awaiting `write_queue.push().await` and
    /// never silently drops a terminal NACK.
    pub(crate) fn try_write_ask_nack_immediate(
        &self,
        correlation_id: u32,
        reason: crate::framing::AskNackReason,
    ) -> Result<()> {
        let header = crate::framing::write_ask_nack_header(correlation_id, reason);
        let frame = bytes::Bytes::copy_from_slice(&header);
        self.enqueue_critical_reply_or_retire(WritePayload::TrustedFrame(frame))
    }

    /// Non-blocking inline response enqueue for `io_task`-originated protocol
    /// replies (`immediate_write_queue` first, non-blocking `write_queue`
    /// fallback, fail-closed retirement if both queues are full).
    pub(crate) fn try_write_inline_response_immediate(
        &self,
        correlation_id: u32,
        payload: bytes::Bytes,
    ) -> Result<()> {
        let header = crate::framing::try_write_ask_response_header(
            crate::MessageType::Response,
            correlation_id,
            payload.len(),
        )?;
        self.enqueue_critical_reply_or_retire(WritePayload::HeaderInline {
            header,
            header_len: 16,
            payload,
        })
    }

    /// Non-blocking pooled inline response enqueue for `io_task`-originated
    /// protocol replies (`immediate_write_queue` first, non-blocking fallback,
    /// fail-closed retirement if both queues are full).
    pub(crate) fn try_write_pooled_response_immediate(
        &self,
        correlation_id: u32,
        payload: crate::typed::PooledPayload,
        prefix: Option<[u8; 16]>,
        payload_len: usize,
    ) -> Result<()> {
        let header = crate::framing::try_write_ask_response_header(
            crate::MessageType::Response,
            correlation_id,
            payload_len,
        )?;
        let prefix_len = prefix.map(|p| p.len() as u8).unwrap_or(0);
        self.enqueue_critical_reply_or_retire(WritePayload::HeaderInlinePooled {
            header,
            header_len: 16,
            prefix,
            prefix_len,
            payload,
        })
    }

    pub async fn write_bytes_control(&self, data: bytes::Bytes) -> Result<()> {
        self.enqueue_write(WritePayload::Single(data)).await
    }

    /// See the note on `write_trusted_bytes_ask` above.
    pub(crate) async fn write_trusted_bytes_control(&self, data: bytes::Bytes) -> Result<()> {
        self.enqueue_write(WritePayload::TrustedFrame(data)).await
    }

    pub async fn write_header_and_payload_control(
        &self,
        header: bytes::Bytes,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_write(WritePayload::HeaderPayload { header, payload })
            .await
    }

    /// Write header + payload inline without permit allocation for tell messages.
    /// This is a fast path for high-throughput tell operations.
    pub async fn write_header_and_payload_control_inline(
        &self,
        header: [u8; 16],
        header_len: u8,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_write(WritePayload::HeaderInline {
            header,
            header_len,
            payload,
        })
        .await
    }

    /// Queue the first identifying FullSync in the lane drained before all
    /// ordinary traffic. Only the outbound finalizer may bypass the startup
    /// read/write gate this way.
    pub(crate) async fn write_identifying_gossip_inline(
        &self,
        header: [u8; 16],
        header_len: u8,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_immediate_write(WritePayload::HeaderInline {
            header,
            header_len,
            payload,
        })
        .await
    }

    pub async fn write_header_and_payload_control_inline_aligned(
        &self,
        header: [u8; 16],
        header_len: u8,
        payload: crate::AlignedBytes,
    ) -> Result<()> {
        self.enqueue_write(WritePayload::HeaderInlineAligned {
            header,
            header_len,
            payload,
        })
        .await
    }

    pub async fn write_header_and_payload_control_inline32(
        &self,
        header: [u8; 32],
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_write(WritePayload::HeaderInline32 { header, payload })
            .await
    }

    /// Non-blocking variant of `write_header_and_payload_control_inline32`.
    ///
    /// This avoids awaiting on the write queue and is useful for building sync `tell` APIs
    /// on top of the background writer task.
    pub fn write_header_and_payload_control_inline32_nonblocking(
        &self,
        header: [u8; 32],
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_write_nonblocking(WritePayload::HeaderInline32 { header, payload })
    }

    /// Non-blocking variant of `write_header_and_payload_control_inline`.
    pub fn write_header_and_payload_control_inline_nonblocking(
        &self,
        header: [u8; 16],
        header_len: u8,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_write_nonblocking(WritePayload::HeaderInline {
            header,
            header_len,
            payload,
        })
    }

    /// Variant of [`Self::write_header_and_payload_control_inline_nonblocking`]
    /// that returns `payload` on closed/shutdown errors so callers can retry on
    /// a healed connection without cloning `Bytes` on the open hot path.
    pub(crate) fn try_write_header_inline_recoverable(
        &self,
        header: [u8; 16],
        header_len: u8,
        payload: bytes::Bytes,
    ) -> std::result::Result<(), (GossipError, Option<bytes::Bytes>)> {
        if self.exit_flag.load(Ordering::Acquire) {
            return Err((GossipError::ConnectionClosed(self.addr), Some(payload)));
        }
        if self.shutdown_signal.load(Ordering::Acquire) {
            return Err((GossipError::Shutdown, Some(payload)));
        }
        let wp = WritePayload::HeaderInline {
            header,
            header_len,
            payload,
        };
        if let Err(err) = self.reject_oversize_write_payload(&wp) {
            return Err((err, None));
        }
        self.sequence_counter.fetch_add(1, Ordering::Relaxed);
        match self.write_queue.try_push(WriteCommand::Payload(wp)) {
            Ok(()) => {
                self.write_queue.notify_data();
                Ok(())
            }
            Err(WriteTryPushError::Full(_)) => Err((GossipError::WriteQueueFull, None)),
            Err(WriteTryPushError::Closed(WriteCommand::Payload(
                WritePayload::HeaderInline { payload, .. },
            ))) => Err((GossipError::ConnectionClosed(self.addr), Some(payload))),
            Err(WriteTryPushError::Closed(_) | WriteTryPushError::ClosedDropped) => {
                Err((GossipError::ConnectionClosed(self.addr), None))
            }
        }
    }

    pub async fn write_header_and_payload_control_inline_immediate(
        &self,
        header: [u8; 16],
        header_len: u8,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_immediate_write(WritePayload::HeaderInline {
            header,
            header_len,
            payload,
        })
        .await
    }

    pub fn write_header_and_payload_control_inline_immediate_nonblocking(
        &self,
        header: [u8; 16],
        header_len: u8,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_immediate_write_nonblocking(WritePayload::HeaderInline {
            header,
            header_len,
            payload,
        })
    }

    pub async fn write_header_and_payload_ask(
        &self,
        header: bytes::Bytes,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_ask_write(WritePayload::HeaderPayload { header, payload })
            .await
    }

    /// Write header + payload inline for ask messages.
    pub async fn write_header_and_payload_ask_inline(
        &self,
        header: [u8; 16],
        header_len: u8,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_ask_write(WritePayload::HeaderInline {
            header,
            header_len,
            payload,
        })
        .await
    }

    pub async fn write_header_and_payload_ask_inline32(
        &self,
        header: [u8; 32],
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_ask_write(WritePayload::HeaderInline32 { header, payload })
            .await
    }

    /// Write DirectAsk header + payload inline (fast path for direct ask)
    /// Wire format: `[length:4][type:1][correlation_id:4][payload_len:4][payload:N]`
    pub async fn write_direct_ask_inline(
        &self,
        header: [u8; 16], // DIRECT_ASK_FRAME_HEADER_LEN
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_ask_write(WritePayload::DirectAskInline { header, payload })
            .await
    }

    /// Write DirectResponse inline (same format as DirectAsk)
    /// Wire format: `[length:4][type:1][correlation_id:4][payload_len:4][payload:N]`
    pub async fn write_direct_response_inline(
        &self,
        header: [u8; 16], // DIRECT_RESPONSE_FRAME_HEADER_LEN
        payload: bytes::Bytes,
    ) -> Result<()> {
        // DirectResponse has same wire format as DirectAsk, so reuse the implementation
        self.write_direct_ask_inline(header, payload).await
    }

    pub async fn write_pooled_control(
        &self,
        header: bytes::Bytes,
        prefix: Option<bytes::Bytes>,
        payload: crate::typed::PooledPayload,
    ) -> Result<()> {
        self.enqueue_write(WritePayload::HeaderPooled {
            header,
            prefix,
            payload,
        })
        .await
    }

    pub async fn write_pooled_control_inline(
        &self,
        header: [u8; 16],
        header_len: u8,
        prefix: Option<[u8; 16]>,
        prefix_len: u8,
        payload: crate::typed::PooledPayload,
    ) -> Result<()> {
        self.enqueue_write(WritePayload::HeaderInlinePooled {
            header,
            header_len,
            prefix,
            prefix_len,
            payload,
        })
        .await
    }

    pub fn write_pooled_control_inline_nonblocking(
        &self,
        header: [u8; 16],
        header_len: u8,
        prefix: Option<[u8; 16]>,
        prefix_len: u8,
        payload: crate::typed::PooledPayload,
    ) -> Result<()> {
        self.enqueue_write_nonblocking(WritePayload::HeaderInlinePooled {
            header,
            header_len,
            prefix,
            prefix_len,
            payload,
        })
    }

    pub fn write_pooled_control_inline_immediate_nonblocking(
        &self,
        header: [u8; 16],
        header_len: u8,
        prefix: Option<[u8; 16]>,
        prefix_len: u8,
        payload: crate::typed::PooledPayload,
    ) -> Result<()> {
        self.enqueue_immediate_write_nonblocking(WritePayload::HeaderInlinePooled {
            header,
            header_len,
            prefix,
            prefix_len,
            payload,
        })
    }

    pub async fn write_pooled_ask(
        &self,
        header: bytes::Bytes,
        prefix: Option<bytes::Bytes>,
        payload: crate::typed::PooledPayload,
    ) -> Result<()> {
        self.enqueue_ask_write(WritePayload::HeaderPooled {
            header,
            prefix,
            payload,
        })
        .await
    }

    pub async fn write_pooled_ask_inline(
        &self,
        header: [u8; 16],
        header_len: u8,
        prefix: Option<[u8; 16]>,
        prefix_len: u8,
        payload: crate::typed::PooledPayload,
    ) -> Result<()> {
        self.enqueue_ask_write(WritePayload::HeaderInlinePooled {
            header,
            header_len,
            prefix,
            prefix_len,
            payload,
        })
        .await
    }

    /// Send a generic `Buf` payload, deriving the declared length from
    /// `buf.remaining()` itself. A single-argument call site cannot express
    /// the mismatch `reject_oversize_write_payload` guards against: that
    /// check exists because a header can be built from one length while a
    /// *separately supplied* `buf` carries a different one, and here there
    /// is no second, independent length to disagree with `buf` in the
    /// first place -- `remaining()` *is* the declared length. This is a
    /// genuinely safe call shape, not a validation-skipping stub. For a
    /// caller that builds a header from a length declared independently of
    /// `buf` (see `WritePayload::Buf`), use `write_buf_control_checked`
    /// instead, which validates the two against each other.
    pub async fn write_buf_control<B>(&self, buf: B) -> Result<()>
    where
        B: Buf + Send + 'static,
    {
        let expected_len = buf.remaining();
        self.enqueue_write(WritePayload::Buf {
            buf: Box::new(buf),
            expected_len,
        })
        .await
    }

    /// Checked sibling of `write_buf_control` for a caller that builds its
    /// header from an `expected_len` declared independently of `buf` (see
    /// `WritePayload::Buf`). `reject_oversize_write_payload` rejects the
    /// write outright if `buf.remaining()` disagrees with it -- a mismatch
    /// here means the header this `buf` was chained onto promises a
    /// different body than what is actually being written, desyncing the
    /// peer's parser, not just sending an oversize-but-well-formed frame.
    pub async fn write_buf_control_checked<B>(&self, buf: B, expected_len: usize) -> Result<()>
    where
        B: Buf + Send + 'static,
    {
        self.enqueue_write(WritePayload::Buf {
            buf: Box::new(buf),
            expected_len,
        })
        .await
    }

    /// See `write_buf_control` above.
    pub async fn write_buf_ask<B>(&self, buf: B) -> Result<()>
    where
        B: Buf + Send + 'static,
    {
        let expected_len = buf.remaining();
        self.enqueue_ask_write(WritePayload::Buf {
            buf: Box::new(buf),
            expected_len,
        })
        .await
    }

    /// See `write_buf_control_checked` above.
    pub async fn write_buf_ask_checked<B>(&self, buf: B, expected_len: usize) -> Result<()>
    where
        B: Buf + Send + 'static,
    {
        self.enqueue_ask_write(WritePayload::Buf {
            buf: Box::new(buf),
            expected_len,
        })
        .await
    }

    /// Enqueue bytes for the background writer (non-blocking).
    pub fn write_bytes_nonblocking(&self, data: bytes::Bytes) -> Result<()> {
        self.enqueue_write_nonblocking(WritePayload::Single(data))
    }

    /// Enqueue header + payload without concatenating.
    pub fn write_header_and_payload_nonblocking(
        &self,
        header: bytes::Bytes,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_write_nonblocking(WritePayload::HeaderPayload { header, payload })
    }

    /// Enqueue header + payload (legacy name kept for compatibility).
    pub fn write_header_and_payload_nonblocking_checked(
        &self,
        header: bytes::Bytes,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.enqueue_write_nonblocking(WritePayload::HeaderPayload { header, payload })
    }

    /// Flush the writer immediately - used for low-latency ask operations
    pub fn flush_immediately(&self) -> Result<()> {
        // Coalesce flush requests to avoid flooding the writer task.
        if self
            .flush_pending
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
        {
            match self.streaming_queue.try_push(StreamingCommand::Flush) {
                Ok(()) => Ok(()),
                Err(_) => {
                    // Queue is full (backpressure). Drop the explicit flush request and allow
                    // the writer's periodic/threshold flush to handle it.
                    self.flush_pending.store(false, Ordering::Release);
                    Ok(())
                }
            }
        } else {
            Ok(())
        }
    }

    /// Write data with vectored batching - still no blocking
    pub fn write_vectored_nonblocking(&self, data_chunks: &[&[u8]]) -> Result<()> {
        if data_chunks.is_empty() {
            return Ok(());
        }

        // Use BytesMut for efficient concatenation
        let total_len: usize = data_chunks.iter().map(|chunk| chunk.len()).sum();
        let mut combined_buffer = bytes::BytesMut::with_capacity(total_len);

        for chunk in data_chunks {
            combined_buffer.extend_from_slice(chunk); // ALLOW_COPY
        }

        self.write_bytes_nonblocking(combined_buffer.freeze())
    }

    /// Write large data in chunks to avoid blocking.
    ///
    /// PR #183 review, round 7: the size gate lives at the granularity of
    /// one enqueued `WritePayload` -- and each chunk here used to be its
    /// own separate `Single` write. A chunk holding only the beginning of
    /// the data has no way to see the whole write's total length; it can
    /// only see its own (small, chunk-sized) length, so a write whose
    /// total exceeds `max_message_size` could be split into pieces every
    /// one of which passed the per-fragment check. A fragment has no
    /// independent meaning to validate -- the length that matters belongs
    /// to the whole logical write, so this validates `data` once, as a
    /// whole, *before* any chunking happens.
    ///
    /// PR #183 review, round 11 tried making that up-front check a bare
    /// length ceiling instead of the per-frame walk, reasoning `data` here
    /// was as opaque to this method as it is to `write_bytes_nonblocking`.
    /// Round 12 established that premise was false: this crate's wire
    /// protocol has no opaque-bytes case at all (see the note on
    /// `reject_oversize_write_payload`), so `data` here is exactly as
    /// frame-shaped as any other `Single`-backed write, and gets the same
    /// `reject_oversize_single` walk (including the incomplete-frame
    /// rejection) applied to the whole buffer before chunking begins.
    ///
    /// Once `data` has passed that check, each chunk is enqueued as
    /// `TrustedFrame` rather than `Single` -- re-running any size gate on
    /// an already-validated slice would be meaningless (see above), and
    /// could even reject a fragment of legitimately-sized content if
    /// `chunk_size` happened to exceed `max_message_size`. See
    /// `WritePayload::TrustedFrame`'s doc comment for the other callers
    /// this same trust boundary applies to.
    ///
    /// Returns the first enqueue error encountered, rather than the
    /// previous unconditional `Ok(())` that discarded every per-chunk
    /// result -- a discarded `MessageTooLarge`, queue-full, or
    /// connection-closed error here meant the caller was told a write
    /// succeeded when part or all of it never reached the wire.
    ///
    /// PR #183 review, round 9: if a later chunk fails after earlier chunks
    /// were already enqueued, those earlier bytes are already queued for
    /// (or already on) the wire -- the peer has received, or will receive,
    /// part of a frame it will never get the rest of. Saying "the caller
    /// must treat this as fatal" in a doc comment does not make it true: a
    /// caller that merely propagates the error and keeps using this handle
    /// would let its next write get appended right where this frame's
    /// missing tail should have been, desyncing the peer's parser exactly
    /// the way this whole review cycle has been closing off. So this
    /// enforces it instead of documenting it -- once at least one chunk has
    /// been enqueued, any later failure calls `shutdown()` before
    /// returning the error. Every `enqueue_*` method checks
    /// `shutdown_signal` before doing anything else, so no further write on
    /// this handle can succeed after that -- the connection is poisoned,
    /// not merely reported as failed, and the writer task tears it down
    /// once it observes the signal.
    ///
    /// This is the "poison the connection" resolution, not "reserve
    /// capacity up front": `WriteQueue` (`crossbeam_queue::ArrayQueue`) has
    /// no reservation primitive, and building one that is actually correct
    /// against concurrent producers would mean changing the admission
    /// protocol every `enqueue_*` method shares -- a materially larger,
    /// riskier change than this call site (which nothing in this crate
    /// currently calls) justifies. A failure on the very first chunk is
    /// still a clean pre-write rejection with nothing poisoned, since
    /// nothing has been enqueued yet.
    pub fn write_chunked_nonblocking(&self, data: &[u8], chunk_size: usize) -> Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.reject_oversize_single(data)?;

        let mut enqueued_any = false;
        for chunk in data.chunks(chunk_size) {
            match self.enqueue_write_nonblocking(WritePayload::TrustedFrame(
                bytes::Bytes::copy_from_slice(chunk), /* ALLOW_COPY */
            )) {
                Ok(()) => enqueued_any = true,
                Err(err) => {
                    if enqueued_any {
                        self.shutdown();
                    }
                    return Err(err);
                }
            }
        }

        Ok(())
    }

    /// Get channel ID
    pub fn channel_id(&self) -> ChannelId {
        self.channel_id
    }

    /// Get total bytes written
    pub fn bytes_written(&self) -> usize {
        self.bytes_written.load(Ordering::Relaxed)
    }

    /// True when a streaming send/response is in progress and the IO task will avoid
    /// draining the normal payload queue (streaming takes exclusive priority).
    pub fn is_streaming_active(&self) -> bool {
        self.streaming_active.load(Ordering::Acquire)
    }

    /// Get sequence counter
    pub fn sequence_number(&self) -> usize {
        self.sequence_counter.load(Ordering::Relaxed)
    }

    /// Get socket address
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Mark this connection shut down and wake any writer parked in the idle
    /// select so it observes the flag at the next loop iteration. Without the
    /// wake, an idle connection's writer never re-checks `shutdown_signal` and
    /// `wait_for_exit` / `task.await` hangs forever (R-2). The queue data
    /// notifiers are consumer-only, so these permits are never stolen by a
    /// producer (producers wait on `space_notify`).
    fn signal_shutdown(&self) {
        self.shutdown_signal.store(true, Ordering::Release);
        self.exit_notify.notify_waiters();
        self.write_queue.wake_consumer();
        self.streaming_queue.wake_consumer();
    }

    /// Eagerly close and reclaim all producer queues and reply slots on forced
    /// abort (`REMOTE-P0-4`). Idempotent with `StreamIoExitGuard::drop`.
    pub(crate) fn close_queues_and_reply_slots(&self) {
        self.reply_slots.close_and_reclaim();
        self.write_queue.close_and_reclaim();
        self.immediate_write_queue.close_and_reclaim();
        self.streaming_queue.close_and_reclaim();
    }

    /// Shutdown the background writer task
    pub fn shutdown(&self) {
        self.signal_shutdown();
    }

    /// Whether the IO task exited for an expected reason (see field docs).
    pub(crate) fn exited_orderly(&self) -> bool {
        self.orderly_exit.load(Ordering::Acquire)
    }

    /// Wait until the IO task exits. Same subscribe-before-check shape as
    /// `Self::wait_until_identified`: checking `exit_flag` and only then
    /// awaiting `notified()` leaves a window in which a `notify_waiters()`
    /// landing between the check and the await is missed, hanging this
    /// call forever. Subscribing first means any notification from that
    /// point on is observed, even one delivered before it is polled.
    pub async fn wait_for_exit(&self) {
        loop {
            let notified = self.exit_notify.notified();
            if self.exit_flag.load(Ordering::Acquire) {
                return;
            }
            #[cfg(test)]
            self.fire_wait_for_exit_race_hook();
            notified.await;
        }
    }

    #[cfg(test)]
    pub(crate) fn set_wait_for_exit_race_hook(&self, hook: impl Fn() + Send + Sync + 'static) {
        *self
            .wait_for_exit_race_hook
            .lock()
            .expect("wait-for-exit race hook mutex poisoned") = Some(Box::new(hook));
    }

    #[cfg(test)]
    fn fire_wait_for_exit_race_hook(&self) {
        let hook = self
            .wait_for_exit_race_hook
            .lock()
            .expect("wait-for-exit race hook mutex poisoned")
            .take();
        if let Some(hook) = hook {
            hook();
        }
    }

    /// Directly signal exit the way the IO task's own `ExitGuard` normally
    /// would on real teardown, without spinning up (and racing) a real IO
    /// task -- lets a test land this exact state transition deterministically
    /// from a synchronous hook.
    #[cfg(test)]
    pub(crate) fn force_exit_signal_for_test(&self) {
        self.exit_flag.store(true, Ordering::Release);
        self.exit_notify.notify_waiters();
    }

    /// Get the streaming threshold for this connection
    ///
    /// Returns the threshold above which messages should be streamed rather than
    /// queued through the background writer. This is always derived from the buffer size.
    pub fn streaming_threshold(&self) -> usize {
        self.buffer_config.streaming_threshold()
    }

    /// The peer's configured frame-body-length ceiling (see the `max_message_size`
    /// field doc). Inline (non-streaming) sends must stay at or under this before
    /// a header is even built: the receiver hard-rejects anything larger as a
    /// fatal read error and tears the whole connection down.
    pub(crate) fn max_message_size(&self) -> usize {
        self.max_message_size
    }

    pub fn schema_hash(&self) -> Option<u64> {
        self.schema_hash
    }

    fn max_stream_chunk_size(&self) -> Result<usize> {
        // The first request frame has the largest V5 stream metadata header;
        // every chunk must fit even when it is carried by StreamStartData.
        const STREAM_FRAME_OVERHEAD: usize = crate::framing::STREAM_REQUEST_START_HEADER_LEN;

        let max_chunk = self.max_message_size.saturating_sub(STREAM_FRAME_OVERHEAD);
        if max_chunk == 0 {
            return Err(GossipError::InvalidConfig(format!(
                "max_message_size={} too small for streaming (overhead={})",
                self.max_message_size, STREAM_FRAME_OVERHEAD
            )));
        }
        Ok(std::cmp::min(STREAM_CHUNK_SIZE, max_chunk))
    }

    /// ACTOR_REM_2 R16e: acquire exclusive streaming mode on this handle without
    /// busy-spinning. A concurrent streamer parks on the single-permit gate (FIFO,
    /// no CPU burn) instead of looping `compare_exchange` + `yield_now` for the
    /// holder's entire stream. The returned guard releases the permit and clears
    /// the `streaming_active` observability flag on drop.
    async fn acquire_streaming_mode(&self) -> Result<StreamingGuard> {
        let permit = self
            .stream_gate
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| GossipError::Shutdown)?;
        self.streaming_active.store(true, Ordering::Release);
        Ok(StreamingGuard {
            flag: self.streaming_active.clone(),
            _permit: permit,
        })
    }

    /// Canonical owned-Bytes request/tell stream path. Payload bytes are only
    /// sliced for vectored TLS writes; no application payload copy is made.
    pub async fn stream_large_message_bytes(
        &self,
        payload: bytes::Bytes,
        type_hash: u32,
        actor_id: u64,
    ) -> Result<()> {
        if payload.is_empty() {
            return Ok(());
        }
        let chunk_size = self.max_stream_chunk_size()?;
        let _guard = self.acquire_streaming_mode().await?;
        let stream_id = self.allocate_stream_id()?;
        // R-9: reject locally at MAX_STREAM_SIZE — receivers hard-reject a larger
        // stream as a FATAL error, so sending it would tear the connection down.
        if payload.len() > crate::MAX_STREAM_SIZE {
            return Err(GossipError::MessageTooLarge {
                size: payload.len(),
                max: crate::MAX_STREAM_SIZE,
            });
        }
        let total_size =
            u32::try_from(payload.len()).map_err(|_| GossipError::MessageTooLarge {
                size: payload.len(),
                max: crate::MAX_STREAM_SIZE,
            })?;
        let first_len = payload.len().min(chunk_size);
        self.streaming_queue
            .push(StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(
                    crate::framing::try_write_stream_request_start_header(
                        stream_id, 0, total_size, actor_id, type_hash, first_len,
                    )?,
                ),
                payload: payload.slice(..first_len),
            }))
            .await?;
        let mut abort_guard = StreamAbortGuard::new(self, stream_id);
        let mut offset = first_len;
        let mut index = 1u32;
        while offset < payload.len() {
            let end = (offset + chunk_size).min(payload.len());
            self.streaming_queue
                .push(StreamingCommand::VectoredWrite(VectoredSendItem {
                    header: InlineFrameHeader::from_array(
                        crate::framing::try_write_stream_data_header(
                            false,
                            stream_id,
                            index,
                            end - offset,
                        )?,
                    ),
                    payload: payload.slice(offset..end),
                }))
                .await?;
            offset = end;
            index = index.checked_add(1).ok_or_else(|| {
                GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stream chunk index exhausted",
                ))
            })?;
        }
        self.streaming_queue.push(StreamingCommand::Flush).await?;
        abort_guard.disarm();
        Ok(())
    }

    /// Copying convenience wrapper for callers that only own a slice.
    pub async fn stream_large_message(
        &self,
        msg: &[u8],
        type_hash: u32,
        actor_id: u64,
    ) -> Result<()> {
        self.stream_large_message_bytes(bytes::Bytes::copy_from_slice(msg), type_hash, actor_id)
            .await
    }

    /// Stream a response back to the caller, using streaming protocol for large payloads.
    /// This is used when a response exceeds the streaming threshold.
    ///
    /// NOTE: This method copies the payload. For zero-copy streaming responses,
    /// use `stream_response_bytes` with pre-owned `Bytes` instead.
    ///
    /// # Arguments
    /// * `payload` - The response payload bytes
    /// * `correlation_id` - The correlation ID from the original request (for response matching)
    pub async fn stream_response(&self, payload: &[u8], correlation_id: u32) -> Result<()> {
        // Convert to Bytes and use zero-copy implementation
        self.stream_response_bytes(bytes::Bytes::copy_from_slice(payload), correlation_id) // ALLOW_COPY
            .await
    }

    /// Maximum detached streaming-reply tasks concurrently in flight per
    /// connection when `io_task` dispatches streaming responses without
    /// self-deadlocking on `stream_gate` / `streaming_queue`.
    pub(crate) const MAX_INFLIGHT_STREAMING_REPLIES_PER_CONN: usize = 64;

    /// Acquire a bounded RAII slot for an off-`io_task` streaming reply.
    /// Returns `None` when the per-connection cap is full so callers can NACK
    /// immediately with `AskNackReason::Backpressure`.
    pub(crate) fn try_acquire_streaming_reply_guard(
        self: &Arc<Self>,
    ) -> Option<InflightStreamingReplyGuard> {
        try_acquire_bounded_slot(
            &self.inflight_streaming_replies,
            Self::MAX_INFLIGHT_STREAMING_REPLIES_PER_CONN,
        )
        .then(|| InflightStreamingReplyGuard(Arc::clone(&self.inflight_streaming_replies)))
    }

    /// Stream an owned response using V5 StartData plus zero-copy data chunks.
    pub async fn stream_response_bytes(
        &self,
        payload: bytes::Bytes,
        correlation_id: u32,
    ) -> Result<()> {
        self.stream_response_bytes_tracked(payload, correlation_id, None)
            .await
    }

    /// Variant of [`Self::stream_response_bytes`] that sets `*stream_started = true`
    /// the instant `StreamResponseStart` enters `streaming_queue` (where
    /// `StreamAbortGuard` assumes ownership of ordered `StreamAbort` cleanup),
    /// so outer responder guards never emit a racing out-of-order `AskNack`.
    pub(crate) async fn stream_response_bytes_tracked(
        &self,
        payload: bytes::Bytes,
        correlation_id: u32,
        stream_started: Option<&mut bool>,
    ) -> Result<()> {
        if payload.is_empty() {
            return self.write_response_inline(payload, correlation_id).await;
        }
        let chunk_size = self.max_stream_chunk_size()?;
        let _guard = self.acquire_streaming_mode().await?;
        let stream_id = self.allocate_stream_id()?;
        // R-9: reject locally at MAX_STREAM_SIZE — receivers hard-reject a larger
        // stream as a FATAL error, so sending it would tear the connection down.
        if payload.len() > crate::MAX_STREAM_SIZE {
            return Err(GossipError::MessageTooLarge {
                size: payload.len(),
                max: crate::MAX_STREAM_SIZE,
            });
        }
        let total_size =
            u32::try_from(payload.len()).map_err(|_| GossipError::MessageTooLarge {
                size: payload.len(),
                max: crate::MAX_STREAM_SIZE,
            })?;
        let first_len = payload.len().min(chunk_size);
        let first_header = crate::framing::try_write_stream_response_start_header(
            stream_id,
            correlation_id,
            total_size,
            first_len,
        )?;
        self.streaming_queue
            .push(StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(first_header),
                payload: payload.slice(..first_len),
            }))
            .await?;
        if let Some(started) = stream_started {
            *started = true;
        }
        let mut abort_guard = StreamAbortGuard::new(self, stream_id);
        let mut offset = first_len;
        let mut index = 1u32;
        while offset < payload.len() {
            let end = (offset + chunk_size).min(payload.len());
            let header =
                crate::framing::try_write_stream_data_header(true, stream_id, index, end - offset)?;
            self.streaming_queue
                .push(StreamingCommand::VectoredWrite(VectoredSendItem {
                    header: InlineFrameHeader::from_array(header),
                    payload: payload.slice(offset..end),
                }))
                .await?;
            offset = end;
            index = index.checked_add(1).ok_or_else(|| {
                GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stream chunk index exhausted",
                ))
            })?;
        }
        self.streaming_queue.push(StreamingCommand::Flush).await?;
        abort_guard.disarm();
        Ok(())
    }

    /// Send a response, streaming it when it exceeds the streaming threshold
    /// (R-9) and otherwise using the inline write queue.
    /// Write a response as a single inline Response frame (the <= streaming
    /// threshold path). Shared by `send_response_auto(_bytes)` and the empty
    /// branch of `stream_response_bytes` so the auto-stream decision does not
    /// recurse between them (R-9).
    async fn write_response_inline(
        &self,
        payload: bytes::Bytes,
        correlation_id: u32,
    ) -> Result<()> {
        let header = framing::try_write_ask_response_header(
            crate::MessageType::Response,
            correlation_id,
            payload.len(),
        )?;
        self.write_header_and_payload_control_inline(header, 16, payload)
            .await
    }

    /// R-9: stream whenever the payload exceeds the streaming threshold, OR
    /// its inline-encoded size (`ASK_RESPONSE_HEADER_LEN` + payload) would
    /// exceed `max_message_size`. The two thresholds are independent knobs
    /// (`streaming_threshold` comes from `BufferConfig`, `max_message_size`
    /// from the peer's negotiated config), so a small `max_message_size`
    /// alone -- a perfectly ordinary configuration, not an edge case --
    /// otherwise selects the inline branch for a payload the inline gate
    /// then has to refuse. That would trade "sends a frame the peer
    /// rejects" for "refuses to send a response streaming could have
    /// delivered fine in bounded chunks" -- a capability regression, not a
    /// fix. `MessageTooLarge` is reserved for what genuinely cannot be sent
    /// at all: `stream_response_bytes` itself still rejects payloads at or
    /// above `MAX_STREAM_SIZE`. Mirrors the direct read-loop path's
    /// `inline_payload_limit`/`should_stream` in `read_pipeline.rs`.
    fn should_stream_response(&self, payload_len: usize) -> bool {
        let inline_payload_limit = self
            .max_message_size
            .saturating_sub(framing::ASK_RESPONSE_HEADER_LEN);
        payload_len > self.streaming_threshold() || payload_len > inline_payload_limit
    }

    pub async fn send_response_auto(
        &self,
        payload: bytes::Bytes,
        correlation_id: u32,
    ) -> Result<()> {
        if self.should_stream_response(payload.len()) {
            return self.stream_response_bytes(payload, correlation_id).await;
        }
        self.write_response_inline(payload, correlation_id).await
    }

    /// Send a response with owned Bytes, streaming it when it exceeds the
    /// streaming threshold (R-9) and otherwise using the inline write queue.
    ///
    /// # Arguments
    /// * `correlation_id` - The correlation ID from the original request
    /// * `payload` - The response payload as owned Bytes
    ///
    /// # Returns
    /// Ok(()) on success, or an error if sending failed
    pub async fn send_response_auto_bytes(
        &self,
        correlation_id: u32,
        payload: bytes::Bytes,
    ) -> Result<()> {
        self.send_response_auto_bytes_tracked(correlation_id, payload, None)
            .await
    }

    pub(crate) async fn send_response_auto_bytes_tracked(
        &self,
        correlation_id: u32,
        payload: bytes::Bytes,
        stream_started: Option<&mut bool>,
    ) -> Result<()> {
        if self.should_stream_response(payload.len()) {
            return self
                .stream_response_bytes_tracked(payload, correlation_id, stream_started)
                .await;
        }
        self.write_response_inline(payload, correlation_id).await
    }

    /// Cold-path cancellation for a partially queued V5 stream.
    ///
    /// Recorded in the bounded out-of-band `aborted_streams` table rather than
    /// pushed onto `write_queue`, so `StreamAbort` can never overtake queued
    /// `StreamStart`/`StreamData` frames sitting in `streaming_queue`.
    pub async fn abort_stream(&self, stream_id: u32, reason: u32) -> Result<()> {
        if self.exit_flag.load(Ordering::Acquire) {
            return Err(GossipError::ConnectionClosed(self.addr));
        }
        if self.shutdown_signal.load(Ordering::Acquire) {
            return Err(GossipError::Shutdown);
        }
        if !self.aborted_streams.record(stream_id, reason) {
            return Err(GossipError::WriteQueueFull);
        }
        self.streaming_queue.wake_consumer();
        Ok(())
    }

    /// Drop-safe out-of-band cancellation for a partially queued V5 stream.
    ///
    /// Records `(stream_id, reason)` in the bounded out-of-band `aborted_streams`
    /// table and wakes the writer via `streaming_queue.wake_consumer()` without
    /// pushing onto `streaming_queue` (which may be full) and without closing
    /// the connection on normal streaming backpressure. If `StreamStart` has
    /// not yet reached the wire, the writer drops all queued chunks with zero
    /// wire traffic; if `StreamStart` already reached the wire, the writer
    /// skips remaining unstarted chunks and emits one `StreamAbort` at the
    /// next frame boundary in exact causal order.
    ///
    /// Fail-closed fallback: if the bounded `aborted_streams` table itself is
    /// full, retire the connection via `signal_shutdown()` rather than silently
    /// losing the abort so the peer immediately releases all partial
    /// reassemblies on disconnect.
    fn try_abort_stream(&self, stream_id: u32, reason: u32) {
        if self.aborted_streams.record_producer_done(stream_id, reason) {
            self.streaming_queue.wake_consumer();
        } else {
            warn!(
                peer = %self.addr,
                stream_id,
                reason,
                "out-of-band aborted_streams table full; retiring connection to release peer reassembly"
            );
            self.signal_shutdown();
        }
    }

    /// Zero-copy vectored write for header + payload in single operation
    /// This eliminates copying payload data into frame buffer - optimal for streaming.
    /// `pub(crate)` (`REMOTE-P0-4`): external callers must go through V5-validated
    /// public framing APIs rather than raw unvalidated streaming writes.
    pub(crate) async fn write_bytes_vectored<const N: usize>(
        &self,
        header: [u8; N],
        payload: bytes::Bytes,
    ) -> Result<()> {
        if self.exit_flag.load(Ordering::Acquire) {
            return Err(GossipError::ConnectionClosed(self.addr));
        }
        if self.shutdown_signal.load(Ordering::Acquire) {
            return Err(GossipError::Shutdown);
        }
        // Create vectored command that preserves both header and payload as separate Bytes
        let command = VectoredSendItem {
            header: InlineFrameHeader::from_array(header),
            payload,
        };

        // A stream's StartData and Data frames must share one FIFO queue.
        // Waiting for capacity preserves frame order under backpressure.
        self.streaming_queue
            .push(StreamingCommand::VectoredWrite(command))
            .await
    }

    /// Send owned chunks without copying - internal streaming/test helper.
    /// `pub(crate)` (`REMOTE-P0-4`): external callers cannot bypass V5 frame
    /// closure or `max_message_size` checks.
    #[cfg(test)]
    pub(crate) fn write_owned_chunks(&self, chunks: Vec<bytes::Bytes>) -> Result<()> {
        if self.exit_flag.load(Ordering::Acquire) {
            return Err(GossipError::ConnectionClosed(self.addr));
        }
        if self.shutdown_signal.load(Ordering::Acquire) {
            return Err(GossipError::Shutdown);
        }
        if chunks.is_empty() {
            return Ok(());
        }

        // Send chunks as a batch via the bounded streaming queue for optimal vectored I/O.
        let command = StreamingCommand::OwnedChunks(chunks);
        self.streaming_queue
            .try_push(command)
            .map_err(|_| GossipError::WriteQueueFull)?;

        Ok(())
    }
}

/// Arms after `StreamStart` has entered the streaming FIFO. Dropping an async
/// sender while it is backpressured must release the peer's pre-allocation,
/// but `Drop` may not await. The guard therefore publishes an ordered abort on
/// the same queue and fails closed if the queue is no longer usable.
struct StreamAbortGuard<'a> {
    handle: &'a LockFreeStreamHandle,
    stream_id: u32,
    armed: bool,
}

impl<'a> StreamAbortGuard<'a> {
    fn new(handle: &'a LockFreeStreamHandle, stream_id: u32) -> Self {
        Self {
            handle,
            stream_id,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StreamAbortGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.handle.try_abort_stream(self.stream_id, 1);
        }
    }
}

/// Guard to ensure streaming_active is released on drop. Holds the streaming
/// gate permit (R16e) so the next waiter is admitted, and clears the
/// observability flag, when the stream finishes or is dropped/cancelled.
struct StreamingGuard {
    flag: Arc<AtomicBool>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl Drop for StreamingGuard {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

impl Debug for LockFreeStreamHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LockFreeStreamHandle")
            .field("addr", &self.addr)
            .field("channel_id", &self.channel_id)
            .field("bytes_written", &self.bytes_written.load(Ordering::Relaxed))
            .field("sequence", &self.sequence_counter.load(Ordering::Relaxed))
            .finish()
    }
}

#[cfg(test)]
mod route_interning_tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    async fn run_routed_ask_route_reuse_body() {
        let (client, mut peer) = tokio::io::duplex(1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9901".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        writer
            .write_routed_actor_ask(17, 7, 9, bytes::Bytes::from_static(b"one"))
            .await
            .unwrap();
        let mut bind = [0u8; crate::framing::ROUTE_BIND_FRAME_HEADER_LEN];
        peer.read_exact(&mut bind).await.unwrap();
        assert_eq!(
            crate::framing::decode_control(bind[..4].try_into().unwrap())
                .unwrap()
                .kind,
            crate::framing::WireKind::RouteBind
        );

        let mut first = [0u8; crate::framing::ROUTED_ACTOR_ASK_FRAME_HEADER_LEN + 3];
        peer.read_exact(&mut first).await.unwrap();
        assert_eq!(
            crate::framing::decode_control(first[..4].try_into().unwrap())
                .unwrap()
                .kind,
            crate::framing::WireKind::RoutedActorAsk
        );
        assert_eq!(
            &first[crate::framing::ROUTED_ACTOR_ASK_FRAME_HEADER_LEN..],
            b"one"
        );

        writer
            .write_routed_actor_ask(18, 7, 9, bytes::Bytes::from_static(b"two"))
            .await
            .unwrap();
        let mut second = [0u8; crate::framing::ROUTED_ACTOR_ASK_FRAME_HEADER_LEN + 3];
        peer.read_exact(&mut second).await.unwrap();
        assert_eq!(
            crate::framing::decode_control(second[..4].try_into().unwrap())
                .unwrap()
                .kind,
            crate::framing::WireKind::RoutedActorAsk
        );
        assert_eq!(
            &second[crate::framing::ROUTED_ACTOR_ASK_FRAME_HEADER_LEN..],
            b"two"
        );

        writer.shutdown();
        task.await.unwrap();
    }

    // R-2 (#144 regression): this test hung forever on remote main — every
    // routed ask and its bind drained fine, but `writer.shutdown()` only stored
    // the flag without waking the writer parked in the idle select, so
    // `task.await` never returned (plain `cargo test` never terminated). The
    // timeout converts any future regression from a suite-wide hang into a
    // clean test failure and STAYS after the fix.
    #[tokio::test]
    async fn first_routed_ask_binds_before_compact_frame_and_reuses_the_route() {
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            run_routed_ask_route_reuse_body(),
        )
        .await;
        assert!(
            outcome.is_ok(),
            "routed-ask route-reuse flow must not hang (R-2): shutdown must wake the parked writer"
        );
    }

    #[tokio::test]
    async fn request_id_actor_ask_uses_uncompact_frame_and_preserves_payload() {
        let (client, mut peer) = tokio::io::duplex(1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9902".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        writer
            .write_routed_actor_ask_with_request_id(
                17,
                7,
                9,
                bytes::Bytes::from_static(b"opaque"),
                42,
            )
            .await
            .unwrap();
        let mut frame = vec![0u8; crate::framing::ACTOR_ASK_FRAME_HEADER_LEN + 6];
        peer.read_exact(&mut frame).await.unwrap();
        assert_eq!(
            crate::framing::decode_control(frame[..4].try_into().unwrap())
                .unwrap()
                .kind,
            crate::framing::WireKind::ActorAsk
        );
        assert_eq!(u64::from_be_bytes(frame[20..28].try_into().unwrap()), 42);
        assert_eq!(
            &frame[crate::framing::ACTOR_ASK_FRAME_HEADER_LEN..],
            b"opaque"
        );

        writer.shutdown();
        task.await.unwrap();
    }

    /// R-2: same route-reuse invariant on the multi-thread flavor, so the
    /// contract is pinned independently of the runtime flavor.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn qa_r2_route_reuse_multithread() {
        let outcome = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            run_routed_ask_route_reuse_body(),
        )
        .await;
        assert!(
            outcome.is_ok(),
            "routed-ask route-reuse flow must not hang on the multi-thread runtime (R-2)"
        );
    }

    /// R-2: the exact lost-wakeup point — `shutdown()` must wake a writer parked
    /// in the idle select. Before the fix it only stored the flag, so a parked
    /// writer never re-checked it and `task` (the writer's JoinHandle) hung
    /// forever. Two `yield_now`s let the current-thread runtime run the spawned
    /// writer to its idle park point (no frames queued, no read context) before
    /// shutdown is called, making the regression deterministic rather than
    /// timing-dependent.
    #[tokio::test]
    async fn qa_r2_shutdown_wakes_parked_writer() {
        let (client, _peer) = tokio::io::duplex(128);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9903".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        tokio::task::yield_now().await;
        tokio::task::yield_now().await;
        writer.shutdown();
        let exited = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
        assert!(
            exited.is_ok(),
            "shutdown() must wake a writer parked in the idle select (R-2)"
        );
    }

    /// `wait_for_exit` must not miss a notification that lands after it has
    /// observed `exit_flag` still clear but before it starts awaiting —
    /// pinned deterministically via the handle's own race hook (fired at
    /// exactly that point) rather than a wall-clock thread race, so the
    /// interleaving is exercised every run instead of only occasionally.
    /// Before subscribing to `exit_notify` ahead of the check, a
    /// `notify_waiters()` landing in that window was simply lost and the
    /// caller hung forever even though the exit it was waiting for had
    /// already happened.
    #[tokio::test]
    async fn wait_for_exit_observes_a_signal_that_lands_between_its_check_and_its_await() {
        let (client, _peer) = tokio::io::duplex(128);
        let (writer, _task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9906".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        let hook_writer = writer.clone();
        writer.set_wait_for_exit_race_hook(move || {
            hook_writer.force_exit_signal_for_test();
        });

        let outcome =
            tokio::time::timeout(std::time::Duration::from_secs(3), writer.wait_for_exit()).await;
        assert!(
            outcome.is_ok(),
            "wait_for_exit must observe an exit signalled between its check and its await, \
             not hang forever waiting on a notification that already fired"
        );
    }

    /// R-8: cancellation must be ordered after the accepted StreamStart. The
    /// abort used to go through the normal queue, which is serviced between
    /// streaming turns and could overtake queued stream data.
    #[tokio::test]
    async fn qa_r8_cancelled_stream_abort_follows_stream_start() {
        let (client, mut peer) = tokio::io::duplex(1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9905".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let stream_id = 7;
        // Multi-chunk partial stream (2 bytes total, 1 byte in StreamStart):
        // once StreamStart has reached the wire, dropping StreamAbortGuard
        // emits StreamAbort after it in causal order.
        let start = crate::framing::try_write_stream_request_start_header(stream_id, 1, 2, 2, 3, 1)
            .unwrap();
        writer
            .streaming_queue
            .push(StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(start),
                payload: bytes::Bytes::from_static(b"x"),
            }))
            .await
            .unwrap();

        let mut received_start = vec![0u8; start.len() + 1];
        peer.read_exact(&mut received_start).await.unwrap();
        assert_eq!(&received_start[..start.len()], &start);
        assert_eq!(&received_start[start.len()..], b"x");

        drop(StreamAbortGuard::new(&writer, stream_id));

        let expected_abort = crate::framing::write_stream_abort_header(stream_id, 1);
        let mut abort =
            [0u8; crate::framing::STREAM_DATA_HEADER_LEN + crate::framing::LENGTH_PREFIX_LEN];
        peer.read_exact(&mut abort).await.unwrap();
        assert_eq!(abort, expected_abort);

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task)
            .await
            .expect("writer exits after R-8 cancellation test");
    }

    #[tokio::test]
    async fn failed_first_bind_does_not_publish_a_route_for_retry() {
        let (client, _peer) = tokio::io::duplex(128);
        let (writer, _task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9902".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        writer.shutdown();
        assert!(
            writer
                .write_routed_actor_ask(17, 7, 9, bytes::Bytes::from_static(b"one"))
                .await
                .is_err()
        );
        assert!(
            writer
                .outbound_routes
                .slot_for(crate::route_interning::RouteKey {
                    actor_id: 7,
                    type_hash: 9,
                })
                .is_none(),
            "failed bind must not publish its route"
        );
    }

    /// P1: a full route table must fall back to the uncompact `ActorAsk`
    /// frame (which carries `actor_id`/`type_hash` directly and needs no
    /// connection-local slot) instead of permanently failing every new ask
    /// on the connection with a misleading `GossipError::Shutdown`.
    #[tokio::test]
    async fn route_table_full_falls_back_to_uncompact_actor_ask_instead_of_failing() {
        let (client, mut peer) = tokio::io::duplex(1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9910".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        for i in 0..crate::route_interning::MAX_ROUTES_PER_CONNECTION as u64 {
            let slot = writer
                .outbound_routes
                .reserve_slot()
                .expect("table has room until MAX_ROUTES_PER_CONNECTION");
            writer.outbound_routes.commit(
                crate::route_interning::RouteKey {
                    actor_id: i,
                    type_hash: 1,
                },
                slot,
            );
        }

        let result = writer
            .write_routed_actor_ask(1, 999_999, 42, bytes::Bytes::from_static(b"payload"))
            .await;
        assert!(
            result.is_ok(),
            "a full route table must fall back to an uncompact ask, not fail the send: {result:?}"
        );

        let mut header = [0u8; crate::framing::ACTOR_ASK_FRAME_HEADER_LEN];
        peer.read_exact(&mut header).await.unwrap();
        let control = crate::framing::decode_control(header[..4].try_into().unwrap()).unwrap();
        assert_eq!(
            control.kind,
            crate::framing::WireKind::ActorAsk,
            "fallback must use the uncompact ActorAsk frame, which needs no connection-local slot"
        );
        let correlation_id = u32::from_be_bytes(header[4..8].try_into().unwrap());
        let actor_id = u64::from_be_bytes(header[8..16].try_into().unwrap());
        let type_hash = u32::from_be_bytes(header[16..20].try_into().unwrap());
        assert_eq!(correlation_id, 1);
        assert_eq!(actor_id, 999_999);
        assert_eq!(type_hash, 42);

        let mut payload = [0u8; 7];
        peer.read_exact(&mut payload).await.unwrap();
        assert_eq!(&payload, b"payload");

        writer.shutdown();
        task.await.unwrap();
    }

    /// P1: the fallback must be sustained, not a one-shot escape hatch — every
    /// subsequent new route on a full table must also succeed via fallback,
    /// existing (already-interned) routes must keep using the compact frame,
    /// and the connection must stay open throughout (no teardown).
    #[tokio::test]
    async fn route_table_full_keeps_connection_open_for_known_and_new_routes() {
        let (client, mut peer) = tokio::io::duplex(4096);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9911".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        for i in 0..crate::route_interning::MAX_ROUTES_PER_CONNECTION as u64 {
            let slot = writer
                .outbound_routes
                .reserve_slot()
                .expect("table has room until MAX_ROUTES_PER_CONNECTION");
            writer.outbound_routes.commit(
                crate::route_interning::RouteKey {
                    actor_id: i,
                    type_hash: 1,
                },
                slot,
            );
        }

        // A known (already-interned) route still uses the compact frame.
        writer
            .write_routed_actor_ask(10, 0, 1, bytes::Bytes::from_static(b"known"))
            .await
            .expect("an already-interned route must not be affected by a full table");
        let mut known_header = [0u8; crate::framing::ROUTED_ACTOR_ASK_FRAME_HEADER_LEN];
        peer.read_exact(&mut known_header).await.unwrap();
        assert_eq!(
            crate::framing::decode_control(known_header[..4].try_into().unwrap())
                .unwrap()
                .kind,
            crate::framing::WireKind::RoutedActorAsk,
            "an already-known route is unaffected by the table being full"
        );
        let mut known_payload = [0u8; 5];
        peer.read_exact(&mut known_payload).await.unwrap();
        assert_eq!(&known_payload, b"known");

        // Two distinct brand-new routes both fall back cleanly; the
        // connection must not be torn down after the first one.
        for (correlation_id, actor_id) in [(20u32, 1_000_000u64), (21u32, 1_000_001u64)] {
            let result = writer
                .write_routed_actor_ask(
                    correlation_id,
                    actor_id,
                    7,
                    bytes::Bytes::from_static(b"new"),
                )
                .await;
            assert!(
                result.is_ok(),
                "sustained fallback must keep succeeding for new routes: {result:?}"
            );
            let mut header = [0u8; crate::framing::ACTOR_ASK_FRAME_HEADER_LEN];
            peer.read_exact(&mut header).await.unwrap();
            assert_eq!(
                crate::framing::decode_control(header[..4].try_into().unwrap())
                    .unwrap()
                    .kind,
                crate::framing::WireKind::ActorAsk
            );
            let mut payload = [0u8; 3];
            peer.read_exact(&mut payload).await.unwrap();
            assert_eq!(&payload, b"new");
        }

        assert!(
            !writer
                .shutdown_signal
                .load(std::sync::atomic::Ordering::Relaxed),
            "a full route table must never trigger connection shutdown"
        );

        writer.shutdown();
        task.await.unwrap();
    }

    /// R-3: cancelling `write_routed_actor_ask` while its RouteBind enqueue is
    /// parked on a full write queue must roll back the freshly-allocated route.
    /// Without the RAII guard the route stays marked bound, so the next ask
    /// sends a RoutedActorAsk for a slot the peer never learned -> the peer
    /// returns "unknown route slot" and tears the whole connection down.
    ///
    /// Current-thread flavor is deliberate: the spawned writer must NOT drain
    /// the queue during the test (otherwise it keeps a frame in-flight and
    /// leaves queue space, so the bind's `try_push` would succeed). None of the
    /// awaits below yield until the final `task.await`, so the writer never runs
    /// until cleanup and the queue stays genuinely full.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r3_cancelled_bind_enqueue_unbinds_route() {
        let (client, peer) = tokio::io::duplex(8);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9904".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default().with_write_queue_capacity(128),
            None,
            None,
        );

        // Saturate the write queue without awaiting, so the spawned writer is
        // never polled. A zero-duration timeout can still schedule the writer
        // on some runtimes and leave queue space.
        let pad_payload = vec![0u8; 8];
        let pad_header = crate::framing::write_gossip_frame_prefix(pad_payload.len());
        let mut pad_bytes = Vec::with_capacity(pad_header.len() + pad_payload.len());
        pad_bytes.extend_from_slice(&pad_header);
        pad_bytes.extend_from_slice(&pad_payload);
        let pad = bytes::Bytes::from(pad_bytes);
        while writer.write_bytes_nonblocking(pad.clone()).is_ok() {}

        // A routed ask for a fresh route: slot_for marks it bound, then the
        // RouteBind enqueue parks on the full queue and is cancelled at once.
        let route = crate::route_interning::RouteKey {
            actor_id: 42,
            type_hash: 7,
        };
        let mut ask =
            Box::pin(writer.write_routed_actor_ask(1, 42, 7, bytes::Bytes::from_static(b"ask")));
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let polled = ask.as_mut().poll(&mut cx);
        assert!(
            matches!(polled, std::task::Poll::Pending),
            "the RouteBind enqueue should park on the full write queue, got {polled:?}"
        );
        drop(ask);

        // R-3: the cancelled fresh allocation must roll back, so the next
        // slot_for still needs a bind. Before the fix the route stayed bound
        // (needs_bind == false) and the next ask sent RoutedActorAsk for a slot
        // the peer never learned.
        assert!(
            writer.outbound_routes.slot_for(route).is_none(),
            "cancelled bind enqueue must not publish the route (R-3)"
        );

        // Cleanup: drop the unread peer half so the writer's blocked write
        // errors and the task exits; the current-thread runtime drains it at
        // task.await.
        drop(peer);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// R-5: per-handle stream ids occupy the odd partition (disjoint from the
    /// direct-response allocator's even ids), so they can never collide on
    /// `stream_id` with a direct streaming response on the same connection.
    #[tokio::test]
    async fn qa_r5_handle_stream_ids_are_odd() {
        let (client, _peer) = tokio::io::duplex(64);
        let (writer, _task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9905".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let mut ids = std::collections::HashSet::new();
        for _ in 0..10_000 {
            let id = writer.allocate_stream_id().unwrap();
            assert!(
                id != 0 && id % 2 == 1,
                "handle stream id must be odd and nonzero, got {id}"
            );
            assert!(ids.insert(id), "handle stream id reused: {id}");
        }
    }

    /// R-5 (review follow-up): the per-handle allocator must exhaust at the
    /// u32::MAX sentinel WITHOUT wrapping back to 1 (which would reuse id 1 on
    /// a still-live connection). u32::MAX - 2 is the last id handed out;
    /// u32::MAX is the sentinel that shuts the connection down.
    #[tokio::test]
    async fn qa_r5_handle_allocator_exhausts_without_wrapping_to_one() {
        let (client, _peer) = tokio::io::duplex(64);
        let (writer, _task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9906".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        // Park the allocator one id before the sentinel.
        writer.next_stream_id.store(u32::MAX - 2, Ordering::Release);
        assert_eq!(writer.allocate_stream_id().unwrap(), u32::MAX - 2);
        // u32::MAX is the sentinel: exhaustion -> Shutdown, no wrap to 1.
        assert!(writer.allocate_stream_id().is_err());
        // Subsequent allocations stay shut down (never hand out id 1 again).
        assert!(writer.allocate_stream_id().is_err());
        assert_eq!(
            writer.next_stream_id.load(Ordering::Acquire),
            u32::MAX,
            "counter must rest on the sentinel, not wrap to 1"
        );
    }

    /// R-9: a streaming payload larger than MAX_STREAM_SIZE must fail locally
    /// (MessageTooLarge) before any frame is emitted -- every receiver hard-
    /// rejects such a stream as a FATAL error, so sending it would tear the
    /// connection down with collateral loss.
    #[tokio::test]
    async fn qa_r9_oversized_stream_fails_locally() {
        let (client, _peer) = tokio::io::duplex(64);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9907".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let oversized = bytes::BytesMut::zeroed(crate::MAX_STREAM_SIZE + 1).freeze();
        let err = writer
            .stream_large_message_bytes(oversized, 1, 7)
            .await
            .unwrap_err();
        assert!(
            matches!(err, crate::GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// R-9: a deferred reply above the streaming threshold is streamed (a
    /// StreamResponseStart frame), not written as one inline Response frame
    /// (which the peer would reject as MessageTooLarge, and which would panic
    /// the frame header length check at >= 2^27 bytes).
    #[tokio::test]
    async fn qa_r9_large_deferred_reply_streams_not_inlines() {
        let (client, peer) = tokio::io::duplex(8 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9908".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        // Above the default ~1MB streaming threshold.
        let payload = bytes::BytesMut::zeroed(2 * 1024 * 1024).freeze();
        writer.send_response_auto_bytes(42, payload).await.unwrap();
        // The first frame on the wire must be a StreamResponseStart, not an
        // inline Response.
        let mut ctrl = [0u8; crate::framing::LENGTH_PREFIX_LEN];
        let mut peer = peer;
        peer.read_exact(&mut ctrl).await.unwrap();
        let kind = crate::framing::decode_control(ctrl).unwrap().kind;
        assert_eq!(
            kind,
            crate::framing::WireKind::StreamResponseStart,
            "large deferred reply must stream (R-9)"
        );
        writer.shutdown();
        drop(peer);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    // `record_slice_attempt` tests below use fabricated `Instant`s (a real
    // `Instant::now()` plus a synthetic offset) instead of sleeping, so they
    // exercise the multi-second/minute teardown budgets deterministically and
    // instantly rather than waiting them out end to end.

    /// A `Flush` attempt that times out must accumulate against its own
    /// clock, never `stream_write_wedged_since` -- and vice versa for a
    /// write. Before this fix both kinds shared one clock and one budget
    /// (`STREAM_WRITE_STUCK_TEARDOWN`), so a write that had already been
    /// stuck for a while left a `Flush` that started right after it with an
    /// already-partially-spent budget it never should have inherited.
    #[test]
    fn flush_and_write_timeouts_accumulate_on_independent_clocks() {
        let t0 = Instant::now();
        let mut write_wedged_since: Option<Instant> = None;
        let mut flush_wedged_since: Option<Instant> = None;

        // A write has already been stuck for 20s.
        record_slice_attempt(
            false,
            false,
            t0 + Duration::from_secs(20),
            &mut write_wedged_since,
            &mut flush_wedged_since,
        );
        assert_eq!(write_wedged_since, Some(t0 + Duration::from_secs(20)));
        assert_eq!(
            flush_wedged_since, None,
            "an unrelated write must never set the flush clock"
        );

        // A flush's first timeout arrives right after, at the same instant.
        // It must start its own clock from *now*, not inherit the write's.
        record_slice_attempt(
            true,
            false,
            t0 + Duration::from_secs(20),
            &mut write_wedged_since,
            &mut flush_wedged_since,
        );
        assert_eq!(
            flush_wedged_since,
            Some(t0 + Duration::from_secs(20)),
            "flush must start its own wedge clock, not read the write clock"
        );
        assert_eq!(
            write_wedged_since,
            Some(t0 + Duration::from_secs(20)),
            "a flush timeout must never touch the write clock"
        );
    }

    /// The core regression this fix addresses: a `Flush` that keeps timing
    /// out past `STREAM_WRITE_STUCK_TEARDOWN` (30s) -- while a *write* stuck
    /// that long is correctly torn down -- must not be torn down, because
    /// `poll_flush`'s `Pending` carries no "zero progress" guarantee the way
    /// `poll_write`'s does. It only gives up once its own, larger
    /// `STREAM_FLUSH_STUCK_TEARDOWN` budget elapses.
    #[test]
    fn flush_outlives_the_write_teardown_budget_but_not_its_own() {
        let t0 = Instant::now();
        let mut write_wedged_since: Option<Instant> = None;
        let mut flush_wedged_since: Option<Instant> = None;

        // First timeout for each, at t0.
        record_slice_attempt(
            false,
            false,
            t0,
            &mut write_wedged_since,
            &mut flush_wedged_since,
        );
        record_slice_attempt(
            true,
            false,
            t0,
            &mut write_wedged_since,
            &mut flush_wedged_since,
        );

        // Exactly at the write budget: a write stuck this long is torn down...
        let at_write_budget = t0 + STREAM_WRITE_STUCK_TEARDOWN;
        let write_outcome = record_slice_attempt(
            false,
            false,
            at_write_budget,
            &mut write_wedged_since,
            &mut flush_wedged_since,
        );
        assert_eq!(
            write_outcome,
            SliceAttemptOutcome::TearDown {
                stuck_for: STREAM_WRITE_STUCK_TEARDOWN
            },
            "a write stuck for STREAM_WRITE_STUCK_TEARDOWN must still be torn down"
        );

        // ...but a flush stuck for the exact same duration must not be: it
        // has not yet reached its own, larger budget.
        let flush_outcome = record_slice_attempt(
            true,
            false,
            at_write_budget,
            &mut write_wedged_since,
            &mut flush_wedged_since,
        );
        assert_eq!(
            flush_outcome,
            SliceAttemptOutcome::Continue,
            "a flush stuck for only STREAM_WRITE_STUCK_TEARDOWN must not be torn down: \
             poll_flush's Pending does not mean zero progress the way poll_write's does"
        );

        // A flush stuck for its own, larger budget is torn down.
        let at_flush_budget = t0 + STREAM_FLUSH_STUCK_TEARDOWN;
        let flush_outcome_at_budget = record_slice_attempt(
            true,
            false,
            at_flush_budget,
            &mut write_wedged_since,
            &mut flush_wedged_since,
        );
        assert_eq!(
            flush_outcome_at_budget,
            SliceAttemptOutcome::TearDown {
                stuck_for: STREAM_FLUSH_STUCK_TEARDOWN
            },
            "a flush stuck for its own STREAM_FLUSH_STUCK_TEARDOWN budget must be torn down"
        );
    }

    /// A completed attempt clears only its own kind's clock, leaving the
    /// other kind's in-flight wedge state untouched.
    #[test]
    fn completed_attempt_clears_only_its_own_clock() {
        let t0 = Instant::now();
        let mut write_wedged_since: Option<Instant> = Some(t0);
        let mut flush_wedged_since: Option<Instant> = Some(t0);

        record_slice_attempt(
            true,
            true,
            t0 + Duration::from_secs(5),
            &mut write_wedged_since,
            &mut flush_wedged_since,
        );
        assert_eq!(
            flush_wedged_since, None,
            "a completed flush must clear the flush clock"
        );
        assert_eq!(
            write_wedged_since,
            Some(t0),
            "a completed flush must not touch an unrelated in-flight write's clock"
        );
    }
}

/// PR #183 review: the size gate landed only on `ConnectionHandle`'s entry
/// points. Every caller that reaches `LockFreeStreamHandle` some other way
/// (`stream_writer.rs`'s own `write_response_inline`/`send_response_auto*`,
/// `ask_responder`'s pooled/nonblocking lanes, `pool_connect.rs`'s gossip
/// responses, the debug-only raw-ask echo in `handle.rs`) built a header via
/// a `write_*_header` call (which only enforces the V5 27-bit wire ceiling)
/// and enqueued it directly, with no `max_message_size` check anywhere on
/// that path. These tests exercise `reject_oversize_write_payload` -- the
/// backstop in `enqueue_write`/`enqueue_ask_write`/
/// `enqueue_write_nonblocking`/`enqueue_immediate_write_nonblocking` -- at
/// the entry points those bypassing callers actually use, so a future
/// caller added anywhere in the crate inherits the gate automatically
/// instead of needing its own copy.
#[cfg(test)]
mod write_payload_size_gate_tests {
    use super::*;
    use tokio::io::AsyncReadExt;

    fn small_message_read_context(port: u16, max_message_size: usize) -> ReadContext {
        ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: format!("127.0.0.1:{port}").parse().unwrap(),
            session_source: format!("127.0.0.1:{port}").parse().unwrap(),
            peer_id: None,
            max_message_size,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: None,
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
        }
    }

    /// PR #183 review, round 3: `max_message_size` (via `ReadContext`) is
    /// set far below the default streaming threshold (~1 MiB, from
    /// `BufferConfig::default`). A payload comfortably under the streaming
    /// threshold but whose inline-encoded body would exceed
    /// `max_message_size` must still be *delivered* -- streamed in bounded
    /// chunks -- not refused. Rejecting it outright (the first version of
    /// this gate) traded "sends a frame the peer rejects" for "refuses to
    /// send a response streaming could deliver fine": a capability
    /// regression, not a fix.
    #[tokio::test]
    async fn auto_response_streams_when_inline_would_exceed_max_message_size() {
        let (client, mut peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 128;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9950".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9950, max_message_size)),
        );
        assert!(
            max_message_size < writer.streaming_threshold(),
            "test setup: max_message_size must sit below the streaming \
             threshold so this is the case that used to reach the inline path"
        );

        // Comfortably under the streaming threshold, but
        // ASK_RESPONSE_HEADER_LEN + payload_len > max_message_size.
        let payload_len = max_message_size;
        assert!(
            crate::framing::ASK_RESPONSE_HEADER_LEN + payload_len > max_message_size,
            "test setup: payload must not fit inline under max_message_size"
        );
        let payload = bytes::Bytes::from(vec![7u8; payload_len]);
        writer
            .send_response_auto_bytes(1, payload.clone())
            .await
            .expect("a payload streaming can deliver must not be refused");

        let mut ctrl = [0u8; crate::framing::LENGTH_PREFIX_LEN];
        peer.read_exact(&mut ctrl).await.unwrap();
        let control = crate::framing::decode_control(ctrl).unwrap();
        assert_eq!(
            control.kind,
            crate::framing::WireKind::StreamResponseStart,
            "must stream, not attempt (and fail) an inline Response frame"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// The other half of the same fix: a payload that genuinely cannot be
    /// sent at all -- at or above `MAX_STREAM_SIZE`, so not even streaming
    /// can deliver it -- must still be rejected locally with
    /// `MessageTooLarge`, exactly as before.
    #[tokio::test]
    async fn auto_response_over_max_stream_size_is_still_rejected() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9953".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let oversize = bytes::Bytes::from(vec![0u8; crate::MAX_STREAM_SIZE + 1]);
        let err = writer
            .send_response_auto_bytes(1, oversize)
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// `write_header_and_payload_control` (the `Bytes`-header `HeaderPayload`
    /// primitive `pool_connect.rs`'s gossip-response sends and the
    /// debug-only raw-ask echo in `handle.rs` use) has no `max_message_size`
    /// pre-check of its own anywhere upstream of it -- this proves the same
    /// backstop covers it too.
    #[tokio::test]
    async fn header_payload_over_max_message_size_is_rejected() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9951".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9951, max_message_size)),
        );

        let payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN + 1;
        let payload = bytes::Bytes::from(vec![0u8; payload_len]);
        let header = bytes::Bytes::copy_from_slice(
            &crate::framing::try_write_gossip_frame_prefix(payload.len()).unwrap(),
        );
        let err = writer
            .write_header_and_payload_control(header, payload)
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// PR #183 review, round 14: the specific shape this round's finding
    /// described -- an empty `header` and a complete, self-contained,
    /// oversized V5 frame packed entirely into `payload`. Before this
    /// round, `control_source.len() < LENGTH_PREFIX_LEN` returned `Ok(())`
    /// immediately, so `actual_total` (and therefore `payload`'s size) was
    /// never inspected at all -- the same closure-property violation round
    /// 13 closed for `Single`, just reached through the header+payload
    /// variant instead.
    #[tokio::test]
    async fn header_payload_rejects_an_empty_header_hiding_an_oversized_payload() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9998".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9998, max_message_size)),
        );

        // A genuine, complete, self-contained oversized Gossip frame,
        // packed entirely into `payload` with nothing held back for
        // `header`.
        let payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN + 1;
        let inner_payload = vec![0u8; payload_len];
        let inner_header = crate::framing::write_gossip_frame_prefix(inner_payload.len());
        let mut payload = Vec::with_capacity(inner_header.len() + inner_payload.len());
        payload.extend_from_slice(&inner_header);
        payload.extend_from_slice(&inner_payload);

        let err = writer
            .write_header_and_payload_control(bytes::Bytes::new(), bytes::Bytes::from(payload))
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected the empty-header call to be refused as too short to contain a \
             control word, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// Degenerate case: a 1-3 byte `header`, same reasoning as the empty
    /// case above -- too short to hold a complete control word, so it must
    /// be refused rather than silently letting `payload` through
    /// unvalidated.
    #[tokio::test]
    async fn header_payload_rejects_a_three_byte_header_hiding_an_oversized_payload() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9999".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9999, max_message_size)),
        );

        let payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN + 1;
        let inner_payload = vec![0u8; payload_len];
        let inner_header = crate::framing::write_gossip_frame_prefix(inner_payload.len());
        let mut payload = Vec::with_capacity(inner_header.len() + inner_payload.len());
        payload.extend_from_slice(&inner_header);
        payload.extend_from_slice(&inner_payload);

        let short_header = bytes::Bytes::from_static(&[0x01, 0x02, 0x03]);
        let err = writer
            .write_header_and_payload_control(short_header, bytes::Bytes::from(payload))
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected the 3-byte-header call to be refused as too short to contain a \
             control word, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// A `header` long enough to hold a control word, but whose leading
    /// bytes don't decode as one, must also be refused -- the other half
    /// of the same closure-property violation: undecodable content is not
    /// "a whole number of complete frames" regardless of its length.
    #[tokio::test]
    async fn header_payload_rejects_an_undecodable_header_hiding_an_oversized_payload() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9994".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9994, max_message_size)),
        );

        let payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN + 1;
        let inner_payload = vec![0u8; payload_len];
        let inner_header = crate::framing::write_gossip_frame_prefix(inner_payload.len());
        let mut payload = Vec::with_capacity(inner_header.len() + inner_payload.len());
        payload.extend_from_slice(&inner_header);
        payload.extend_from_slice(&inner_payload);

        // Kind bits 31 has no `WireKind` mapping.
        let undecodable_header = bytes::Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF]);
        assert!(
            crate::framing::decode_control(undecodable_header[..4].try_into().unwrap()).is_none(),
            "test setup: the header must not decode as a valid control word"
        );
        let err = writer
            .write_header_and_payload_control(undecodable_header, bytes::Bytes::from(payload))
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected the undecodable-header call to be refused, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// A rejected oversize write must not bump `sequence_number` -- mirroring
    /// `raw_tell_oversize_never_enqueues_a_corrupted_frame`
    /// (`connection_pool/handle.rs`) for this backstop: nothing was ever
    /// queued, so the observability counter must not move either. Uses
    /// `write_header_and_payload_control` directly (bypassing
    /// `send_response_auto_bytes`'s stream-or-inline decision entirely) so
    /// this stays a test of the `enqueue_write` choke point itself, not of
    /// which path a caller's payload size happens to route through.
    #[tokio::test]
    async fn rejected_oversize_write_does_not_advance_sequence_number() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9952".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9952, max_message_size)),
        );

        let before = writer.sequence_number();
        let payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN + 1;
        let payload = bytes::Bytes::from(vec![0u8; payload_len]);
        let header = bytes::Bytes::copy_from_slice(
            &crate::framing::try_write_gossip_frame_prefix(payload.len()).unwrap(),
        );
        let err = writer
            .write_header_and_payload_control(header, payload)
            .await
            .unwrap_err();
        assert!(matches!(err, GossipError::MessageTooLarge { .. }));
        assert_eq!(
            writer.sequence_number(),
            before,
            "an oversized inline write must be rejected before anything is queued"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// PR #183 review, round 5: `WritePayload::Single` -- constructed by the
    /// public, generic `write_bytes_nonblocking`/`write_bytes_control`/
    /// `write_bytes_ask` entry points -- used to be exempt from
    /// `reject_oversize_write_payload` entirely. A caller can hand
    /// `write_bytes_nonblocking` a complete, well-formed V5 frame (a real
    /// control word plus a payload) it built by hand; the early-return
    /// exemption let that frame's declared body exceed `max_message_size`
    /// and reach the wire regardless, where the peer fatally rejects it.
    /// This builds exactly that: a genuine self-contained Gossip frame
    /// whose control word declares a body over `max_message_size`, passed
    /// as one `Bytes` blob to the public entry point, not to any internal
    /// primitive.
    ///
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_a_genuine_oversize_self_contained_frame() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9953".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9953, 64)),
        );

        let payload_len = 64 - crate::framing::GOSSIP_HEADER_LEN + 1;
        let payload = vec![0u8; payload_len];
        let header = crate::framing::write_gossip_frame_prefix(payload.len());
        let mut frame = Vec::with_capacity(header.len() + payload.len());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(&payload);
        // Sanity: this really is one genuine, complete, self-contained V5
        // frame whose declared body exceeds max_message_size -- not just an
        // oversize blob of unstructured bytes. (Incidental to the
        // rejection now -- see the doc comment above.)
        let control = crate::framing::decode_control(frame[..4].try_into().unwrap()).unwrap();
        assert_eq!(control.kind, crate::framing::WireKind::Gossip);
        assert_eq!(
            control.body_len,
            crate::framing::GOSSIP_HEADER_LEN + payload_len
        );
        assert!(control.body_len > 64);

        let err = writer
            .write_bytes_nonblocking(bytes::Bytes::from(frame))
            .unwrap_err();
        assert!(
            matches!(err, GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// The same gate must not false-reject a normal-size `Single` write --
    /// proving the fix is a real ceiling, not an unconditional rejection.
    #[tokio::test]
    async fn write_bytes_nonblocking_accepts_a_frame_within_max_message_size() {
        let (client, mut peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9954".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9954, 64)),
        );

        let payload_len = 64 - crate::framing::GOSSIP_HEADER_LEN;
        let payload = vec![7u8; payload_len];
        let header = crate::framing::write_gossip_frame_prefix(payload.len());
        let mut frame = Vec::with_capacity(header.len() + payload.len());
        frame.extend_from_slice(&header);
        frame.extend_from_slice(&payload);
        let expected = frame.clone();

        writer
            .write_bytes_nonblocking(bytes::Bytes::from(frame))
            .expect("a frame within max_message_size must be accepted");

        let mut received = vec![0u8; expected.len()];
        AsyncReadExt::read_exact(&mut peer, &mut received)
            .await
            .expect("connection must deliver the frame to the peer");
        assert_eq!(received, expected);

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// PR #183 review, round 6: two individually-valid frames concatenated
    /// into one `Single` write must not be rejected just because their
    /// *aggregate* length exceeds `max_message_size` -- that bound applies
    /// per frame, the same way it would if these had been two separate
    /// `write_bytes_nonblocking` calls. This is the shape that distinguishes
    /// a whole-buffer length ceiling (over-rejects this) from a per-frame
    /// walk (accepts it): each frame here is exactly at the 64-byte limit
    /// on its own, but the concatenated buffer is 136 bytes -- comfortably
    /// past `max_message_size + LENGTH_PREFIX_LEN` (68).
    ///
    /// Round 11 briefly moved this behavior to an opt-in `Framed` lane on
    /// the theory that `Single` should be content-blind; round 12
    /// established that theory was wrong -- this crate's wire protocol has
    /// no opaque-bytes case, so `Single` carries frames unconditionally
    /// and this test lives on it again.
    #[tokio::test]
    async fn write_bytes_nonblocking_accepts_two_valid_frames_whose_aggregate_exceeds_max_message_size()
     {
        let (client, mut peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9955".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9955, max_message_size)),
        );

        let payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN;
        let make_frame = |fill: u8| {
            let payload = vec![fill; payload_len];
            let header = crate::framing::write_gossip_frame_prefix(payload.len());
            let mut frame = Vec::with_capacity(header.len() + payload.len());
            frame.extend_from_slice(&header);
            frame.extend_from_slice(&payload);
            frame
        };
        let frame_a = make_frame(1);
        let frame_b = make_frame(2);
        assert_eq!(
            crate::framing::decode_control(frame_a[..4].try_into().unwrap())
                .unwrap()
                .body_len,
            max_message_size,
            "test setup: each frame's own body must sit exactly at the limit"
        );

        let mut both = Vec::with_capacity(frame_a.len() + frame_b.len());
        both.extend_from_slice(&frame_a);
        both.extend_from_slice(&frame_b);
        assert!(
            both.len() > max_message_size + crate::framing::LENGTH_PREFIX_LEN,
            "test setup: the concatenated buffer must exceed a whole-buffer ceiling"
        );
        let expected = both.clone();

        writer
            .write_bytes_nonblocking(bytes::Bytes::from(both))
            .expect(
                "two frames each within max_message_size must be accepted, even though \
                 their concatenated length is not",
            );

        let mut received = vec![0u8; expected.len()];
        AsyncReadExt::read_exact(&mut peer, &mut received)
            .await
            .expect("connection must deliver both frames to the peer");
        assert_eq!(received, expected);

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// The per-frame walk must still catch a genuinely oversize frame when
    /// it is not alone in the buffer -- proving round 6's fix widens what
    /// is *accepted*, not what is *checked*. A valid frame followed by one
    /// whose own declared body exceeds `max_message_size` must still be
    /// refused, exactly as it would if the oversize frame had been sent by
    /// itself.
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_an_oversize_frame_following_a_valid_one() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9956".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9956, max_message_size)),
        );

        let valid_payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN;
        let valid_header = crate::framing::write_gossip_frame_prefix(valid_payload_len);
        let mut valid_frame = Vec::with_capacity(valid_header.len() + valid_payload_len);
        valid_frame.extend_from_slice(&valid_header);
        valid_frame.extend_from_slice(&vec![1u8; valid_payload_len]);

        let oversize_payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN + 1;
        let oversize_header = crate::framing::write_gossip_frame_prefix(oversize_payload_len);
        let mut oversize_frame = Vec::with_capacity(oversize_header.len() + oversize_payload_len);
        oversize_frame.extend_from_slice(&oversize_header);
        oversize_frame.extend_from_slice(&vec![2u8; oversize_payload_len]);

        let mut both = Vec::with_capacity(valid_frame.len() + oversize_frame.len());
        both.extend_from_slice(&valid_frame);
        both.extend_from_slice(&oversize_frame);

        let err = writer
            .write_bytes_nonblocking(bytes::Bytes::from(both))
            .unwrap_err();
        assert!(
            matches!(err, GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// PR #183 review, round 13: content that never decodes as a complete
    /// V5 frame at all is refused outright -- it is not "a whole number of
    /// complete frames" (the closure property `reject_oversize_single`
    /// enforces), so it gets no bare-length allowance regardless of its
    /// size. This buffer is comfortably larger than `max_message_size`, so
    /// the pre-round-13 bare-length fallback would also have rejected it,
    /// but for the wrong reason (aggregate length) -- see
    /// `write_bytes_nonblocking_rejects_undecodable_bytes_even_within_max_message_size`
    /// below for the case that distinguishes "rejected because it's too
    /// long" from "rejected because it isn't a whole number of frames."
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_oversize_unframed_bytes() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9957".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9957, max_message_size)),
        );

        // The leading 4 bytes here are not a valid control word (kind bits
        // 31 has no `WireKind` mapping), so this can never decode as a
        // frame.
        let mut opaque = vec![0xFFu8; max_message_size + 32];
        opaque[0] = 0xFF;
        assert!(
            crate::framing::decode_control(opaque[..4].try_into().unwrap()).is_none(),
            "test setup: the leading bytes must not decode as a valid control word"
        );

        let err = writer
            .write_bytes_nonblocking(bytes::Bytes::from(opaque))
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected Network(InvalidData) (not a whole number of complete frames), \
             got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// The distinguishing case for the test above: content that does not
    /// decode as a valid control word must be refused even when it is well
    /// within `max_message_size` -- proving the rejection is "not a whole
    /// number of complete frames," not a disguised length check that only
    /// happens to also catch oversized undecodable content.
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_undecodable_bytes_even_within_max_message_size() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9958".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9958, max_message_size)),
        );

        // 8 bytes, comfortably under max_message_size, but the leading 4
        // do not decode as a valid control word.
        let opaque = vec![0xFFu8; 8];
        assert!(
            crate::framing::decode_control(opaque[..4].try_into().unwrap()).is_none(),
            "test setup: the leading bytes must not decode as a valid control word"
        );

        let err = writer
            .write_bytes_nonblocking(bytes::Bytes::from(opaque))
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected Network(InvalidData) even though this content is well within \
             max_message_size, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// PR #183 review, round 10 (reaffirmed round 12 after a brief detour
    /// through an opt-in `Framed` lane in round 11): the adversarial
    /// sequence that used to defeat the size gate entirely -- enqueue a
    /// frame's 4-byte control word alone, declaring a body far larger than
    /// `max_message_size`, then supply the body across separate,
    /// individually small calls. Each call on its own used to look too
    /// short to be judged against the declared `body_len` (the walk fell
    /// through to a bare-length check on whatever few bytes were actually
    /// present), so every call passed while the peer reassembled the whole
    /// oversized frame from the continuous TCP stream -- separate `write()`
    /// calls have no boundary once the bytes are on the wire.
    ///
    /// The fix refuses the *first* call outright: a `Single` write whose
    /// content begins a frame it does not complete is no longer a
    /// "not enough information yet" case, it is a rejected one. This test
    /// asserts exactly that -- the header-alone call must fail -- which is
    /// sufficient to close the sequence, since a caller who never gets past
    /// the first call can never reach the second.
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_a_frame_header_split_from_its_body_across_calls() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9965".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9965, max_message_size)),
        );

        let oversized_body_len = max_message_size * 100;
        let header_alone = bytes::Bytes::copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            oversized_body_len,
        ));
        assert_eq!(
            header_alone.len(),
            crate::framing::LENGTH_PREFIX_LEN,
            "test setup: this call supplies only the 4-byte control word, no body"
        );

        let err = writer.write_bytes_nonblocking(header_alone).unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected the header-alone call to be refused as an incomplete \
             frame, got {err:?}"
        );

        // The exploit's second half -- supplying the declared body across
        // further small `Single` writes -- is unreachable once the first
        // call above is refused; a well-behaved caller stops there. Included
        // only to document the shape this closes, not because reaching it
        // would be meaningful: a caller that ignored the first error and
        // sent body fragments anyway would just be sending unrelated,
        // independently-judged `Single` writes at that point.
        let body_fragment = bytes::Bytes::from(vec![0u8; 16]);
        let _ = writer.write_bytes_nonblocking(body_fragment);

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// Parity for the ask lane: the same header-alone call must be refused
    /// through `write_bytes_ask`, not just `write_bytes_nonblocking`.
    #[tokio::test]
    async fn write_bytes_ask_rejects_a_frame_header_split_from_its_body_across_calls() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9966".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9966, max_message_size)),
        );

        let oversized_body_len = max_message_size * 100;
        let header_alone = bytes::Bytes::copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            oversized_body_len,
        ));

        let err = writer.write_bytes_ask(header_alone).await.unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected the header-alone call to be refused as an incomplete \
             frame, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// The rejection is not conditioned on size -- a header declaring a
    /// body that would itself fit under `max_message_size`, split from its
    /// body just the same, must also be refused. Otherwise the rule would
    /// only close the oversized case, leaving the general "frame split
    /// across public calls" shape open for anything small enough to slip
    /// under the ceiling.
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_an_incomplete_frame_even_when_body_len_is_within_max_message_size()
     {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9967".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9967, max_message_size)),
        );

        // Declares a 32-byte body -- comfortably under max_message_size --
        // but this call supplies only the 4-byte header, not the body.
        let header_alone = bytes::Bytes::copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            32,
        ));

        let err = writer.write_bytes_nonblocking(header_alone).unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "an incomplete frame must be refused regardless of whether its \
             declared body would itself have fit under max_message_size, \
             got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// PR #183 review, round 13: the specific shape this round's finding
    /// described -- three bytes of a control word alone in one `Single`
    /// write, then the fourth byte plus the (oversized) declared body
    /// through further small writes. Before this round, a 1-3 byte
    /// remainder fell through `saturating_sub(LENGTH_PREFIX_LEN)` to zero,
    /// so the bare-length fallback always accepted it -- this is the exact
    /// gap `stream_writer.rs:3125` (pre-fix) left open. Asserting the
    /// *first* call is refused is sufficient to close the sequence, the
    /// same reasoning as round 10's header-alone test: a caller who never
    /// gets past the first call can never reach the rest.
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_three_bytes_of_a_control_word_split_from_the_rest() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9968".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9968, max_message_size)),
        );

        // A genuine control word declaring an oversized body, truncated to
        // its first three bytes -- not long enough to even attempt a
        // decode.
        let oversized_body_len = max_message_size * 100;
        let full_control =
            crate::framing::encode_control(crate::framing::WireKind::Gossip, oversized_body_len);
        let three_bytes = bytes::Bytes::copy_from_slice(&full_control[..3]);
        assert_eq!(
            three_bytes.len(),
            3,
            "test setup: fewer than LENGTH_PREFIX_LEN bytes"
        );

        let err = writer.write_bytes_nonblocking(three_bytes).unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected the 3-byte call to be refused as too short to be a whole \
             number of complete frames, got {err:?}"
        );

        // The rest of the exploit -- the fourth control-word byte plus the
        // declared body, through further small writes -- is unreachable
        // once the first call above is refused; included only to document
        // the shape this closes.
        let rest = bytes::Bytes::copy_from_slice(&full_control[3..]);
        let _ = writer.write_bytes_nonblocking(rest);

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// Degenerate case: a single byte can never be a whole number of
    /// complete frames (it can't even be a partial control word with room
    /// to spare) -- must be refused, not accepted via the old
    /// `saturating_sub` underflow-to-zero path.
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_a_single_byte_remainder() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9969".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9969, max_message_size)),
        );

        let err = writer
            .write_bytes_nonblocking(bytes::Bytes::from_static(&[0x42]))
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "a single byte must be refused, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// Degenerate case: two bytes, same reasoning as the single-byte case
    /// above.
    #[tokio::test]
    async fn write_bytes_nonblocking_rejects_a_two_byte_remainder() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9970".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9970, max_message_size)),
        );

        let err = writer
            .write_bytes_nonblocking(bytes::Bytes::from_static(&[0x42, 0x43]))
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "two bytes must be refused, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }
}

/// PR #183 review, round 15: `HeaderInline`/`HeaderInlineAligned`/
/// `HeaderInlinePooled` used to validate a control word decoded from
/// `&header[..]` -- the entire fixed-size array -- while `io_task`'s write
/// loop only ever transmits `&header[..header_len]`. Two distinct bugs
/// followed from that mismatch: a `header_len` short enough to hold no
/// control word at all (0-3) could still pass validation, because the
/// bytes actually checked (`header[0..4]`) were not the bytes actually sent
/// (`header[0..header_len]`); and a `header_len` *longer* than the 16-byte
/// backing array passed validation cleanly (nothing here ever bounds-checked
/// it) and then panicked the write loop slicing
/// `&header[header_off..header_len]` out of the array. Both are fixed the
/// same way `reject_oversize_write_payload`'s doc comment now describes:
/// bounds-check `header_len` (and `HeaderInlinePooled`'s `prefix_len`)
/// against their backing arrays first, then decode the control word from
/// exactly the slice the write loop will actually send.
#[cfg(test)]
mod header_inline_family_bounds_tests {
    use super::*;

    fn small_message_read_context(port: u16, max_message_size: usize) -> ReadContext {
        ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: format!("127.0.0.1:{port}").parse().unwrap(),
            session_source: format!("127.0.0.1:{port}").parse().unwrap(),
            peer_id: None,
            max_message_size,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: None,
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
        }
    }

    fn make_writer(port: u16, max_message_size: usize) -> (LockFreeStreamHandle, JoinHandle<()>) {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            format!("127.0.0.1:{port}").parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(port, max_message_size)),
        );
        (writer, task)
    }

    fn aligned_payload(len: usize) -> crate::AlignedBytes {
        let pool = std::sync::Arc::new(crate::AlignedBytesPool::new(1));
        crate::AlignedBytes::from_pooled_slice(&vec![0u8; len], pool)
    }

    fn pooled_payload(len: usize) -> crate::typed::PooledPayload {
        crate::typed::PooledPayload::try_from_pooled_bytes(len, |buf| buf.resize(len, 0u8))
            .expect("test pooled payload allocation")
    }

    /// The exact shape the round 15 finding described: a real control word
    /// (`Gossip`, `body_len: 50`) lives at `header[0..4]`, and `payload` is
    /// sized so the *declared* total (`header_len + payload.len()`) agrees
    /// with it exactly -- but `header_len` is 2, so only `header[0..2]`
    /// ever reaches the write loop. The first four bytes a peer would
    /// actually decode are `header[0]`, `header[1]`, and `payload`'s own
    /// first two bytes -- nothing like the control word this validated.
    #[tokio::test]
    async fn header_inline_rejects_a_header_len_too_short_to_contain_the_control_word_it_was_validated_against()
     {
        let (writer, task) = make_writer(9986, 128);
        let mut header = [0u8; 16];
        header[..4].copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            50,
        ));
        let header_len = 2u8;
        // 2 (header_len) + 52 (payload) == 54 == 4 (control word) + 50 (declared body_len).
        let payload = bytes::Bytes::from(vec![0x7Au8; 52]);
        let err = writer
            .write_header_and_payload_control_inline(header, header_len, payload)
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected the 2-byte header_len to be refused as too short to contain \
             a control word, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// `header_len` above the 16-byte backing array must be refused here,
    /// not left to panic `io_task`'s `&header[header_off..header_len]`
    /// slice once this queue item is actually written.
    #[tokio::test]
    async fn header_inline_rejects_a_header_len_exceeding_its_backing_array() {
        let (writer, task) = make_writer(9987, 256);
        let mut header = [0u8; 16];
        header[..4].copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            196,
        ));
        let header_len = 200u8; // header.len() == 16
        let err = writer
            .write_header_and_payload_control_inline(header, header_len, bytes::Bytes::new())
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected header_len(200) > header.len()(16) to be refused before the \
             write loop could panic slicing it, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// Same array-bound bug, `HeaderInlineAligned`'s copy of the same write
    /// loop shape (`AlignedBytes` payload instead of `Bytes`).
    #[tokio::test]
    async fn header_inline_aligned_rejects_a_header_len_exceeding_its_backing_array() {
        let (writer, task) = make_writer(9988, 256);
        let mut header = [0u8; 16];
        header[..4].copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            196,
        ));
        let header_len = 200u8;
        let err = writer
            .write_header_and_payload_control_inline_aligned(header, header_len, aligned_payload(0))
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected header_len(200) > header.len()(16) to be refused, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// `HeaderInlinePooled`'s copy of the short-`header_len` bug: same
    /// construction as the `HeaderInline` case above, routed through
    /// `write_pooled_control_inline` with no prefix.
    #[tokio::test]
    async fn header_inline_pooled_rejects_a_header_len_too_short_to_contain_the_control_word_it_was_validated_against()
     {
        let (writer, task) = make_writer(9989, 128);
        let mut header = [0u8; 16];
        header[..4].copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            50,
        ));
        let header_len = 2u8;
        let err = writer
            .write_pooled_control_inline(header, header_len, None, 0, pooled_payload(52))
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected the 2-byte header_len to be refused, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// `HeaderInlinePooled`'s copy of the array-bound bug for `header_len`.
    #[tokio::test]
    async fn header_inline_pooled_rejects_a_header_len_exceeding_its_backing_array() {
        let (writer, task) = make_writer(9990, 256);
        let mut header = [0u8; 16];
        header[..4].copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            196,
        ));
        let header_len = 200u8;
        let err = writer
            .write_pooled_control_inline(header, header_len, None, 0, pooled_payload(0))
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected header_len(200) > header.len()(16) to be refused, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// `HeaderInlinePooled` has a *second* fixed-size array with its own
    /// separate declared length -- `prefix`/`prefix_len` -- that the write
    /// loop slices exactly the same way (`&prefix[prefix_off..prefix_len]`)
    /// and needs the identical bounds-check. This must be caught before
    /// ever reaching the control-word decode, which only inspects `header`.
    ///
    /// `header` here declares a genuine control word whose total
    /// (`header_len + prefix_len + payload.remaining()`) matches the
    /// out-of-bounds `prefix_len` exactly -- an all-zero header would
    /// instead be caught by the unrelated declared-vs-actual mismatch
    /// check (decoding to `Gossip, body_len: 0` against a much larger
    /// actual total), which would falsely appear to confirm the
    /// `prefix_len` bounds-check without ever actually exercising it.
    #[tokio::test]
    async fn header_inline_pooled_rejects_a_prefix_len_exceeding_its_backing_array() {
        let (writer, task) = make_writer(9991, 256);
        let mut header = [0u8; 16];
        // header_len(16) + prefix_len(200) + payload.remaining()(0) == 216
        // == 4 (control word) + 212 (declared body_len).
        header[..4].copy_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::Gossip,
            212,
        ));
        let prefix = Some([0u8; 16]);
        let prefix_len = 200u8; // prefix's array length is 16
        let err = writer
            .write_pooled_control_inline(header, 16, prefix, prefix_len, pooled_payload(0))
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "expected prefix_len(200) > 16 to be refused before the write loop \
             could panic slicing it, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }
}

/// PR #183 review, round 15: `WritePayload::Buf`'s validation used to derive
/// `body_len` as `expected_len.saturating_sub(LENGTH_PREFIX_LEN)` -- a bare
/// arithmetic relationship between the caller's own claimed aggregate length
/// and `max_message_size`, never anything decoded from `buf`'s actual bytes.
/// That let a 1-3 byte `Buf` write through with no control word at all (the
/// `saturating_sub` floors to `body_len: 0`), and let a caller declare an
/// `expected_len` that agreed with `buf.remaining()` while the buffer's own
/// leading bytes, if ever decoded, disagreed with that same length --
/// exactly the gap that would let one logical oversized frame be split
/// across several individually-small `Buf` calls, since nothing tied any
/// one call's declared length back to what its own bytes actually encode.
/// `reject_oversize_write_payload` now peeks `buf.chunk()` (a non-consuming
/// read) and requires the decoded control word to declare exactly
/// `expected_len` -- see that method's doc comment on the `Buf` variant.
#[cfg(test)]
mod buf_write_payload_closure_tests {
    use super::*;

    fn small_message_read_context(port: u16, max_message_size: usize) -> ReadContext {
        ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: format!("127.0.0.1:{port}").parse().unwrap(),
            session_source: format!("127.0.0.1:{port}").parse().unwrap(),
            peer_id: None,
            max_message_size,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: None,
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
        }
    }

    fn make_writer(port: u16) -> (LockFreeStreamHandle, JoinHandle<()>) {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            format!("127.0.0.1:{port}").parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(port, 128)),
        );
        (writer, task)
    }

    /// A 1-3 byte `Buf` write used to pass with `body_len` silently floored
    /// to 0 by `saturating_sub` -- no control word present at all. Two
    /// bytes here is comfortably inside that former blind spot.
    #[tokio::test]
    async fn buf_control_rejects_a_short_buffer_with_no_control_word() {
        let (writer, task) = make_writer(9992);
        let buf = bytes::Bytes::from(vec![0u8; 2]);
        let err = writer.write_buf_control(buf).await.unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "a 2-byte buffer must be refused, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// The core of the round 15 finding: `expected_len` (40) genuinely
    /// agrees with `buf.remaining()` (40), so the pre-existing
    /// declared-vs-actual check cannot catch this -- but the buffer's own
    /// leading bytes are a real control word declaring a 12-byte total
    /// (`Gossip`, `body_len: 8`), not 40. This is precisely the shape that
    /// would let one oversized logical frame be split across several
    /// `Buf` calls, each individually claiming (and matching) a small
    /// `expected_len` unrelated to what its own bytes actually encode.
    #[tokio::test]
    async fn buf_control_rejects_declared_length_disagreeing_with_its_own_embedded_control_word() {
        let (writer, task) = make_writer(9993);
        let mut data = crate::framing::encode_control(crate::framing::WireKind::Gossip, 8).to_vec();
        data.extend(vec![0u8; 36]); // 4 + 36 = 40 total, but the control word says 12
        assert_eq!(data.len(), 40, "test fixture must total 40 bytes");
        let buf = bytes::Bytes::from(data);
        let expected_len = buf.len(); // agrees with buf.remaining(), not with the control word
        let err = writer
            .write_buf_control_checked(buf, expected_len)
            .await
            .unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "a buffer whose own control word disagrees with its declared length \
             must be refused even when the declared length matches buf.remaining(), \
             got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// Demonstrates why splitting an oversized frame across several `Buf`
    /// calls cannot work: a bare continuation fragment -- raw body bytes
    /// with no control word of its own, well under any reasonable
    /// `max_message_size` on its own -- is refused exactly like any other
    /// content that doesn't decode, independent of whatever a different
    /// `Buf` write on the same handle claimed to declare.
    #[tokio::test]
    async fn buf_control_rejects_a_continuation_fragment_with_no_control_word_of_its_own() {
        let (writer, task) = make_writer(9895);
        // Kind bits 29 (0xEE's top 5 bits) has no `WireKind` mapping.
        let fragment = bytes::Bytes::from(vec![0xEEu8; 16]);
        let err = writer.write_buf_control(fragment).await.unwrap_err();
        assert!(
            matches!(err, GossipError::Network(_)),
            "a fragment with no control word of its own must be refused, not \
             silently accepted as a continuation of some other write, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }
}

/// PR #183 review, round 6: `write_buf_control`/`write_buf_ask` regained a
/// single-argument form (see the doc comment on `write_buf_control` above)
/// after round 2 had made both two-argument-only, breaking every
/// single-argument caller's build. These tests exercise that restored
/// one-argument call shape directly -- nothing else in this crate calls
/// `write_buf_control`/`write_buf_ask` without the second argument, so
/// without a test here the arity fix would have no coverage at all.
#[cfg(test)]
mod write_buf_control_single_arg_tests {
    use super::*;

    fn small_message_read_context(port: u16, max_message_size: usize) -> ReadContext {
        ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: format!("127.0.0.1:{port}").parse().unwrap(),
            session_source: format!("127.0.0.1:{port}").parse().unwrap(),
            peer_id: None,
            max_message_size,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: None,
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
        }
    }

    fn make_writer(port: u16, max_message_size: usize) -> (LockFreeStreamHandle, JoinHandle<()>) {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            format!("127.0.0.1:{port}").parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(port, max_message_size)),
        );
        (writer, task)
    }

    /// The one-argument form must derive `expected_len` from `buf.remaining()`
    /// and still enforce `max_message_size` against it -- proving this is a
    /// real validating call shape, not a stub that happens to compile.
    ///
    /// PR #183 review, round 15: this used to fill `buf` with 69 zero bytes
    /// and rely on `body_len = buf.remaining() - LENGTH_PREFIX_LEN` (a bare
    /// arithmetic relationship, not a decode) to land on 65. That derivation
    /// is gone -- `reject_oversize_write_payload` now decodes a real control
    /// word from `buf`'s own leading bytes and requires it to declare
    /// exactly `buf`'s length, so the fixture has to be a genuine frame
    /// (`framing::write_gossip_frame_prefix`) for that decode to succeed at
    /// all. 69 zero bytes decoded as a *valid* control word (`Gossip`,
    /// `body_len: 0`) that simply didn't match its own 69-byte length,
    /// which would now fail on the mismatch check above rather than ever
    /// reaching `MessageTooLarge` -- the fixture must actually be the
    /// oversized frame this test claims to send, not bytes that happen to
    /// total the right length.
    #[tokio::test]
    async fn write_buf_control_single_arg_rejects_a_buf_over_max_message_size() {
        let (writer, task) = make_writer(9958, 64);
        // GOSSIP_FRAME_HEADER_LEN (16) + 53-byte payload = 69 bytes total,
        // body_len = GOSSIP_HEADER_LEN (12) + 53 = 65, one past the 64-byte
        // limit -- same total and same expected size/max as before, now
        // backed by a real, decodable control word.
        let mut data = framing::write_gossip_frame_prefix(53).to_vec();
        data.extend(vec![0u8; 53]);
        assert_eq!(data.len(), 69, "test fixture must total 69 bytes");
        let buf = bytes::Bytes::from(data);
        let err = writer.write_buf_control(buf).await.unwrap_err();
        assert!(
            matches!(err, GossipError::MessageTooLarge { size: 65, max: 64 }),
            "expected MessageTooLarge{{size: 65, max: 64}} (69 bytes minus the \
             4-byte length-prefix allowance), got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// The one-argument form must still deliver a `buf` within
    /// `max_message_size` -- the arity restoration must not have turned it
    /// into an unconditional rejection either.
    ///
    /// PR #183 review, round 15: same fixture change as the rejection test
    /// above -- a genuine frame is required now that validation decodes a
    /// real control word from `buf`'s own bytes instead of trusting a bare
    /// length.
    #[tokio::test]
    async fn write_buf_control_single_arg_accepts_a_buf_within_max_message_size() {
        let (client, mut peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9959".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9959, 64)),
        );
        // GOSSIP_FRAME_HEADER_LEN (16) + 44-byte payload = 60 bytes total,
        // body_len = GOSSIP_HEADER_LEN (12) + 44 = 56, within the 64-byte
        // limit -- same total as before, now a real, decodable frame.
        let mut data = framing::write_gossip_frame_prefix(44).to_vec();
        data.extend(vec![9u8; 44]);
        assert_eq!(data.len(), 60, "test fixture must total 60 bytes");
        let buf = bytes::Bytes::from(data.clone());
        writer
            .write_buf_control(buf)
            .await
            .expect("a buf within max_message_size must be accepted");

        let mut received = vec![0u8; data.len()];
        AsyncReadExt::read_exact(&mut peer, &mut received)
            .await
            .expect("connection must deliver the buf to the peer");
        assert_eq!(received, data);

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// Parity check for the ask-lane sibling: same call shape, same
    /// derivation, same enforcement.
    #[tokio::test]
    async fn write_buf_ask_single_arg_rejects_a_buf_over_max_message_size() {
        let (writer, task) = make_writer(9960, 64);
        let mut data = framing::write_gossip_frame_prefix(53).to_vec();
        data.extend(vec![0u8; 53]);
        let buf = bytes::Bytes::from(data);
        let err = writer.write_buf_ask(buf).await.unwrap_err();
        assert!(
            matches!(err, GossipError::MessageTooLarge { size: 65, max: 64 }),
            "expected MessageTooLarge{{size: 65, max: 64}}, got {err:?}"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }
}

/// PR #183 review, round 7: `write_chunked_nonblocking` used to validate
/// (and enqueue) each chunk as an independent `Single` write, so a frame
/// whose declared body exceeded `max_message_size` could be split into
/// pieces small enough that every individual fragment passed on its own --
/// and it discarded every per-chunk `Result`, always returning `Ok(())`
/// regardless of what actually reached the write queue.
#[cfg(test)]
mod write_chunked_nonblocking_tests {
    use super::*;

    fn small_message_read_context(port: u16, max_message_size: usize) -> ReadContext {
        ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: format!("127.0.0.1:{port}").parse().unwrap(),
            session_source: format!("127.0.0.1:{port}").parse().unwrap(),
            peer_id: None,
            max_message_size,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: None,
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
        }
    }

    /// A frame whose declared body exceeds `max_message_size` must be
    /// rejected even when `chunk_size` is small enough that every
    /// individual fragment would pass the per-`Single` size gate on its
    /// own -- this is the shape that distinguishes up-front whole-buffer
    /// validation (rejects this) from the old per-fragment validation
    /// (every fragment individually looked fine, so nothing ever caught
    /// it).
    #[tokio::test]
    async fn write_chunked_nonblocking_rejects_an_oversize_frame_split_into_small_chunks() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9961".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9961, max_message_size)),
        );

        let payload_len = max_message_size - crate::framing::GOSSIP_HEADER_LEN + 1;
        let header = crate::framing::write_gossip_frame_prefix(payload_len);
        let mut frame = Vec::with_capacity(header.len() + payload_len);
        frame.extend_from_slice(&header);
        frame.extend_from_slice(&vec![0u8; payload_len]);
        let control = crate::framing::decode_control(frame[..4].try_into().unwrap()).unwrap();
        assert!(
            control.body_len > max_message_size,
            "test setup: the frame's own declared body must exceed the limit"
        );

        // Every fragment here is far shorter than max_message_size (and
        // shorter than LENGTH_PREFIX_LEN for most of them), so a
        // per-fragment-only check would have accepted every single one.
        let chunk_size = 8;
        assert!(chunk_size < max_message_size);

        let err = writer
            .write_chunked_nonblocking(&frame, chunk_size)
            .unwrap_err();
        assert!(
            matches!(err, GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// A legitimately-sized buffer must still be delivered intact once
    /// chunked -- the up-front validation must not have turned this into
    /// an unconditional rejection.
    #[tokio::test]
    async fn write_chunked_nonblocking_delivers_a_buffer_within_max_message_size() {
        let (client, mut peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 64;
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9962".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9962, max_message_size)),
        );

        // PR #183 review, round 12: `write_chunked_nonblocking` carries a
        // complete V5 frame, the same as `write_bytes_nonblocking` -- this
        // crate's wire protocol has no opaque-bytes case (see the module
        // doc comment above `reject_oversize_write_payload`), so this must
        // be a genuine, complete frame, not an arbitrary byte sequence.
        let payload_len =
            40 - crate::framing::LENGTH_PREFIX_LEN - crate::framing::GOSSIP_HEADER_LEN;
        let payload = vec![7u8; payload_len];
        let header = crate::framing::write_gossip_frame_prefix(payload.len());
        let mut data = Vec::with_capacity(header.len() + payload.len());
        data.extend_from_slice(&header);
        data.extend_from_slice(&payload);
        assert_eq!(data.len(), 40, "test setup: a 40-byte complete frame");
        writer
            .write_chunked_nonblocking(&data, 6)
            .expect("a buffer within max_message_size, chunked, must be accepted");

        let mut received = vec![0u8; data.len()];
        tokio::io::AsyncReadExt::read_exact(&mut peer, &mut received)
            .await
            .expect("connection must deliver every chunk to the peer");
        assert_eq!(received, data);

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// A later chunk's enqueue failure must surface as an error, not be
    /// silently discarded -- proving the caller can tell a chunked write
    /// only partially reached the wire, instead of being told (incorrectly)
    /// that it fully succeeded. Uses the queue-notify test hook to force
    /// `exit_flag` after exactly two chunks have already been pushed,
    /// deterministically reproducing "a later chunk fails after earlier
    /// chunks were already enqueued" without racing a real queue-full
    /// condition.
    ///
    /// PR #183 review, round 8: `queue_notify_hook` is process-global and
    /// fires for *every* queue's push, not just this connection's -- under
    /// default (parallel) test execution, this test's two siblings in this
    /// same module also call `write_chunked_nonblocking`, and their pushes
    /// used to fire this test's hook too, corrupting `successful_pushes`
    /// and making the `n == 1` trigger race. Two changes close that: this
    /// connection's own address (`9963`, distinct from every other test in
    /// this crate) scopes the hook so only *this* queue's pushes can fire
    /// it, and `queue_notify_hook::lock()` is held for the entire
    /// install-through-uninstall span so no other hook-installing test can
    /// overwrite or erase this one's entry in the shared slot while it is
    /// active. See the module doc comment on `queue_notify_hook` in
    /// `constants.rs` for the full reasoning.
    #[tokio::test]
    async fn write_chunked_nonblocking_surfaces_a_later_chunk_failure_instead_of_ok() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 4096;
        let addr: SocketAddr = "127.0.0.1:9963".parse().unwrap();
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            addr,
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(small_message_read_context(9963, max_message_size)),
        );

        let successful_pushes = Arc::new(AtomicUsize::new(0));
        let exit_flag = writer.exit_flag.clone();
        let successful_pushes_for_hook = successful_pushes.clone();
        let _hook_guard = queue_notify_hook::lock();
        queue_notify_hook::install(
            addr,
            Arc::new(move || {
                let n = successful_pushes_for_hook.fetch_add(1, Ordering::SeqCst);
                if n == 1 {
                    // Fires after the second chunk's push has already
                    // succeeded -- the third chunk's
                    // `enqueue_write_nonblocking` call must observe this and
                    // fail before pushing.
                    exit_flag.store(true, Ordering::Release);
                }
            }),
        );

        // PR #183 review, round 13: `write_chunked_nonblocking`'s up-front
        // check requires a whole number of complete frames (see
        // `reject_oversize_single`'s doc comment), so this must be a
        // genuine, complete frame -- not unframed bytes, which round 13
        // now refuses outright regardless of size. This test isolates the
        // per-chunk enqueue failure, not the size gate, so the frame's own
        // shape is otherwise incidental.
        let payload_len =
            40 - crate::framing::LENGTH_PREFIX_LEN - crate::framing::GOSSIP_HEADER_LEN;
        let payload = vec![0xABu8; payload_len];
        let header = crate::framing::write_gossip_frame_prefix(payload.len());
        let mut data = Vec::with_capacity(header.len() + payload.len());
        data.extend_from_slice(&header);
        data.extend_from_slice(&payload);
        assert_eq!(data.len(), 40, "test setup: a 40-byte complete frame");
        let chunk_size = 10;
        let result = writer.write_chunked_nonblocking(&data, chunk_size);

        queue_notify_hook::uninstall();
        drop(_hook_guard);

        let err = result.unwrap_err();
        assert!(
            matches!(err, GossipError::ConnectionClosed(_)),
            "expected the third chunk's enqueue to observe exit_flag and \
             fail with ConnectionClosed, got {err:?}"
        );
        assert_eq!(
            successful_pushes.load(Ordering::SeqCst),
            2,
            "exactly two chunks must have been successfully enqueued before \
             the failure -- proving this is a *later* chunk failing, not the \
             first"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// PR #183 review, round 9: a `WriteQueueFull` on a later chunk after
    /// earlier chunks already succeeded is exactly the "recoverable-looking
    /// error" the coordinator warned about -- unlike `ConnectionClosed`, a
    /// caller could reasonably read `WriteQueueFull` as "try again later"
    /// and keep using this handle, letting its next write land right where
    /// this frame's missing tail should have been. The connection must
    /// instead come out of this call already poisoned: a subsequent write
    /// must fail too, not silently succeed onto a torn stream.
    ///
    /// Forces genuine backpressure (not a synthetic flag) by directly
    /// filling the write queue to exactly one slot short of capacity
    /// before calling `write_chunked_nonblocking`, on a single-threaded
    /// test runtime with no `.await` between the fill and the call -- the
    /// background writer task cannot drain anything in between, so the
    /// first chunk takes the last slot and the second genuinely finds the
    /// queue full.
    #[tokio::test]
    async fn write_chunked_nonblocking_poisons_the_connection_after_a_later_chunk_fails() {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let max_message_size = 4096;
        let addr: SocketAddr = "127.0.0.1:9964".parse().unwrap();
        let buffer_config = BufferConfig::default().with_write_queue_capacity(128);
        let write_queue_capacity = buffer_config.write_queue_capacity();
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            addr,
            ChannelId::TellAsk,
            buffer_config,
            None,
            Some(small_message_read_context(9964, max_message_size)),
        );

        // Leave exactly one free slot: the first chunk below takes it, the
        // second finds the queue genuinely full.
        for _ in 0..write_queue_capacity - 1 {
            writer
                .write_queue
                .try_push(WriteCommand::Payload(WritePayload::TrustedFrame(
                    bytes::Bytes::from_static(b"filler"),
                )))
                .expect("test setup: queue has capacity for the filler");
        }

        // PR #183 review, round 13: `write_chunked_nonblocking`'s up-front
        // check requires a whole number of complete frames (see
        // `reject_oversize_single`'s doc comment), so this must be a
        // genuine, complete frame -- not unframed bytes, which round 13
        // now refuses outright regardless of size. This test isolates the
        // per-chunk enqueue failure, not the size gate, so the frame's own
        // shape is otherwise incidental.
        let payload_len =
            20 - crate::framing::LENGTH_PREFIX_LEN - crate::framing::GOSSIP_HEADER_LEN;
        let payload = vec![0xCDu8; payload_len];
        let header = crate::framing::write_gossip_frame_prefix(payload.len());
        let mut data = Vec::with_capacity(header.len() + payload.len());
        data.extend_from_slice(&header);
        data.extend_from_slice(&payload);
        assert_eq!(data.len(), 20, "test setup: a 20-byte complete frame");
        let chunk_size = 10;
        let result = writer.write_chunked_nonblocking(&data, chunk_size);

        let err = result.unwrap_err();
        assert!(
            matches!(err, GossipError::WriteQueueFull),
            "expected the second chunk to genuinely find the queue full, \
             got {err:?}"
        );

        // Drain the queue before checking the follow-up write: without
        // this, `next` below would fail merely because the queue is still
        // literally full (a coincidence of this test's setup), not because
        // the connection was poisoned -- that would pass whether or not
        // `write_chunked_nonblocking` poisons anything, proving nothing.
        // Draining leaves room to accept a write, so a subsequent failure
        // can only be explained by the poison, not by backpressure.
        while writer.write_queue.pop().is_some() {}

        // The connection must be poisoned, not merely reported as failed:
        // any further write on this handle must also fail, so nothing can
        // ever be appended after the torn frame that was already queued.
        let next = writer.write_bytes_nonblocking(bytes::Bytes::from_static(b"next"));
        assert!(
            next.is_err(),
            "a later write must not succeed onto a connection that already \
             had a torn frame queued on it, even with queue space free"
        );
        assert!(
            matches!(next.unwrap_err(), GossipError::Shutdown),
            "the later write must fail specifically because the connection \
             was poisoned (shutdown_signal), not because of unrelated \
             backpressure"
        );
        assert!(
            writer.shutdown_signal.load(Ordering::Acquire),
            "write_chunked_nonblocking must have poisoned the connection by \
             signaling shutdown once a later chunk failed after earlier \
             chunks were already enqueued"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }
}

/// PR #183 review, round 3: the declared-vs-actual check landed for `Buf`
/// only. The invariant is general -- **no `WritePayload` may be enqueued
/// whose real byte count disagrees with its own control word** -- and every
/// header-carrying variant is equally capable of a caller building a header
/// from one length while supplying `payload`/`prefix` pieces of a different
/// actual length. Each of these tests builds exactly that mismatch, in both
/// directions (actual longer than declared, and actual shorter), through
/// the real public `write_*` method for that variant, and asserts the
/// write is refused with something other than `MessageTooLarge` (proving
/// it is the mismatch check, not the size gate, doing the rejecting: every
/// payload here is tiny, far under the default `max_message_size`).
#[cfg(test)]
mod write_payload_length_mismatch_tests {
    use super::*;

    fn make_writer(port: u16) -> (LockFreeStreamHandle, JoinHandle<()>) {
        let (client, _peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            client,
            format!("127.0.0.1:{port}").parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        (writer, task)
    }

    fn assert_mismatch_not_size(err: &GossipError) {
        assert!(
            !matches!(err, GossipError::MessageTooLarge { .. }),
            "expected the length-mismatch check to reject this, not the \
             size gate (every payload here is tiny): {err:?}"
        );
    }

    #[tokio::test]
    async fn header_payload_actual_longer_than_declared_is_rejected() {
        let (writer, task) = make_writer(9970);
        let header = bytes::Bytes::copy_from_slice(
            &crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 8)
                .unwrap(),
        );
        let payload = bytes::Bytes::from(vec![0u8; 100]); // header declares 8, actual 100
        let err = writer
            .write_header_and_payload_control(header, payload)
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn header_payload_actual_shorter_than_declared_is_rejected() {
        let (writer, task) = make_writer(9971);
        let header = bytes::Bytes::copy_from_slice(
            &crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 100)
                .unwrap(),
        );
        let payload = bytes::Bytes::from(vec![0u8; 8]); // header declares 100, actual 8
        let err = writer
            .write_header_and_payload_control(header, payload)
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn header_inline_actual_longer_than_declared_is_rejected() {
        let (writer, task) = make_writer(9972);
        let header =
            crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 8)
                .unwrap();
        let payload = bytes::Bytes::from(vec![0u8; 100]);
        let err = writer
            .write_header_and_payload_control_inline(header, 16, payload)
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn header_inline_actual_shorter_than_declared_is_rejected() {
        let (writer, task) = make_writer(9973);
        let header =
            crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 100)
                .unwrap();
        let payload = bytes::Bytes::from(vec![0u8; 8]);
        let err = writer
            .write_header_and_payload_control_inline(header, 16, payload)
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    fn aligned_payload(len: usize) -> crate::AlignedBytes {
        let pool = std::sync::Arc::new(crate::AlignedBytesPool::new(1));
        crate::AlignedBytes::from_pooled_slice(&vec![0u8; len], pool)
    }

    #[tokio::test]
    async fn header_inline_aligned_actual_longer_than_declared_is_rejected() {
        let (writer, task) = make_writer(9974);
        let header =
            crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 8)
                .unwrap();
        let err = writer
            .write_header_and_payload_control_inline_aligned(header, 16, aligned_payload(100))
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn header_inline_aligned_actual_shorter_than_declared_is_rejected() {
        let (writer, task) = make_writer(9975);
        let header =
            crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 100)
                .unwrap();
        let err = writer
            .write_header_and_payload_control_inline_aligned(header, 16, aligned_payload(8))
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn header_inline32_actual_longer_than_declared_is_rejected() {
        let (writer, task) = make_writer(9976);
        let header = crate::framing::try_write_actor_ask_header(1, 7, 9, 8).unwrap();
        let payload = bytes::Bytes::from(vec![0u8; 100]);
        let err = writer
            .write_header_and_payload_control_inline32(header, payload)
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn header_inline32_actual_shorter_than_declared_is_rejected() {
        let (writer, task) = make_writer(9977);
        let header = crate::framing::try_write_actor_ask_header(1, 7, 9, 100).unwrap();
        let payload = bytes::Bytes::from(vec![0u8; 8]);
        let err = writer
            .write_header_and_payload_control_inline32(header, payload)
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    fn pooled_payload(len: usize) -> crate::typed::PooledPayload {
        crate::typed::PooledPayload::try_from_pooled_bytes(len, |buf| buf.resize(len, 0u8))
            .expect("test pooled payload allocation")
    }

    #[tokio::test]
    async fn header_pooled_actual_longer_than_declared_is_rejected() {
        let (writer, task) = make_writer(9978);
        let header = bytes::Bytes::copy_from_slice(
            &crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 8)
                .unwrap(),
        );
        let err = writer
            .write_pooled_control(header, None, pooled_payload(100))
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn header_pooled_actual_shorter_than_declared_is_rejected() {
        let (writer, task) = make_writer(9979);
        let header = bytes::Bytes::copy_from_slice(
            &crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 100)
                .unwrap(),
        );
        let err = writer
            .write_pooled_control(header, None, pooled_payload(8))
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// `write_pooled_ask_inline` is the exact primitive
    /// `ask_responder::send_pooled_via_stream_handle` uses in production.
    #[tokio::test]
    async fn header_inline_pooled_actual_longer_than_declared_is_rejected() {
        let (writer, task) = make_writer(9980);
        let header =
            crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 8)
                .unwrap();
        let err = writer
            .write_pooled_ask_inline(header, 16, None, 0, pooled_payload(100))
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn header_inline_pooled_actual_shorter_than_declared_is_rejected() {
        let (writer, task) = make_writer(9981);
        let header =
            crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 100)
                .unwrap();
        let err = writer
            .write_pooled_ask_inline(header, 16, None, 0, pooled_payload(8))
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// A `prefix` declared `Some` must also be accounted for on its own --
    /// not just the payload. The header below declares a body sized for a
    /// 16-byte prefix plus an 8-byte payload; the payload actually matches
    /// (8 bytes), but `prefix_len` under-declares how much of the 16-byte
    /// `prefix` array the write loop will actually send (only its first 8
    /// bytes, per `prefix[prefix_off..prefix_len]` in `io_task`), so the
    /// real total is short by exactly the missing prefix bytes.
    #[tokio::test]
    async fn header_inline_pooled_prefix_len_mismatch_is_rejected() {
        let (writer, task) = make_writer(9982);
        // Header declares body_len = ASK_RESPONSE_HEADER_LEN + 16 (intended
        // prefix) + 8 (payload) = 36.
        let header =
            crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 24)
                .unwrap();
        let prefix = [0u8; 16];
        // `prefix_len` claims only 8 of the 16 prefix bytes will be sent --
        // the payload alone is honest (8 bytes), so only this field is the
        // lie.
        let err = writer
            .write_pooled_ask_inline(header, 16, Some(prefix), 8, pooled_payload(8))
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn direct_ask_inline_actual_longer_than_declared_is_rejected() {
        let (writer, task) = make_writer(9983);
        let header = crate::framing::try_write_direct_ask_header(1, 1, 8).unwrap();
        let payload = bytes::Bytes::from(vec![0u8; 100]);
        let err = writer
            .write_direct_ask_inline(header, payload)
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    #[tokio::test]
    async fn direct_ask_inline_actual_shorter_than_declared_is_rejected() {
        let (writer, task) = make_writer(9984);
        let header = crate::framing::try_write_direct_ask_header(1, 1, 100).unwrap();
        let payload = bytes::Bytes::from(vec![0u8; 8]);
        let err = writer
            .write_direct_ask_inline(header, payload)
            .await
            .unwrap_err();
        assert_mismatch_not_size(&err);
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// A matching declared/actual length must not false-reject -- proving
    /// the mismatch checks above are not simply rejecting every write.
    #[tokio::test]
    async fn header_inline_pooled_with_matching_lengths_is_written() {
        let (writer, task) = make_writer(9985);
        let header =
            crate::framing::try_write_ask_response_header(crate::MessageType::Response, 1, 8)
                .unwrap();
        writer
            .write_pooled_ask_inline(header, 16, None, 0, pooled_payload(8))
            .await
            .expect("matching declared and actual lengths must be accepted");
        writer.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }
}

#[cfg(test)]
mod qa_r3_writer_duplex_control_tests {
    use super::*;
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// REMOTE-3: `io_task` must pass `ctx.authenticated_peer_id` (not `ctx.peer_id`)
    /// into `process_read_result_io` so unauthenticated `peer_id` hints cannot
    /// spoof `TellContext::authenticated_peer_id()`.
    #[tokio::test]
    async fn qa_r3_io_task_uses_authenticated_peer_id_not_peer_id() {
        struct CaptureTell(std::sync::Mutex<Vec<Option<crate::PeerId>>>);
        impl crate::registry::ActorTellHandlerSyncContext for CaptureTell {
            fn handle_actor_tell_sync_context(
                &self,
                _actor_id: u64,
                _type_hash: u32,
                _payload: crate::AlignedBytes,
                context: crate::TellContext<'_>,
            ) -> Result<()> {
                self.0
                    .lock()
                    .unwrap()
                    .push(context.authenticated_peer_id().cloned());
                Ok(())
            }
        }

        let local_addr: SocketAddr = "127.0.0.1:49331".parse().unwrap();
        let peer_addr: SocketAddr = "127.0.0.1:49332".parse().unwrap();
        let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
            local_addr,
            crate::GossipConfig {
                key_pair: Some(crate::KeyPair::new_for_testing("qa-r3-io-auth-local")),
                ..Default::default()
            },
        ));
        let captured = Arc::new(CaptureTell(std::sync::Mutex::new(Vec::new())));
        registry
            .set_actor_tell_handler_sync_context(captured.clone())
            .await;

        let spoofed_hint = crate::KeyPair::new_for_testing("qa-r3-spoofed-hint").peer_id();
        let (io, mut peer) = tokio::io::duplex(4096);
        // Leave `tell_handler_sync_context` None on ReadContext so the tell
        // goes through `process_read_result_io` in `io_task`!
        let ctx = ReadContext {
            registry_weak: Arc::downgrade(&registry),
            peer_addr,
            session_source: peer_addr,
            peer_id: Some(spoofed_hint),
            authenticated_peer_id: None,
            max_message_size: 4096,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: None,
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
            streaming_state_handoff: None,
        };
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            peer_addr,
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(ctx),
        );

        let hdr = crate::framing::try_write_actor_tell_header(11, 22, 4).unwrap();
        peer.write_all(&hdr).await.unwrap();
        peer.write_all(b"test").await.unwrap();

        tokio::time::timeout(Duration::from_secs(2), async {
            while captured.0.lock().unwrap().is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("tell must be delivered");

        assert_eq!(
            *captured.0.lock().unwrap(),
            vec![None],
            "process_read_result_io must pass authenticated_peer_id (None), not peer_id hint"
        );
        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// REMOTE-5: Two peers connected over a tiny duplex both sending large
    /// ordinary frames simultaneously must make continuous duplex progress
    /// without hitting a 29.75s stalled-write read blackout or deadlock.
    #[tokio::test]
    async fn qa_r3_symmetric_stalled_ordinary_writes_make_duplex_progress() {
        struct CountTell(Arc<AtomicUsize>);
        impl crate::registry::ActorTellHandlerSync for CountTell {
            fn handle_actor_tell_sync(
                &self,
                _actor_id: u64,
                _type_hash: u32,
                _payload: crate::AlignedBytes,
            ) -> Result<()> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }

        let addr_a: SocketAddr = "127.0.0.1:49333".parse().unwrap();
        let addr_b: SocketAddr = "127.0.0.1:49334".parse().unwrap();
        let reg_a = Arc::new(crate::registry::GossipRegistry::<()>::new(
            addr_a,
            crate::GossipConfig {
                key_pair: Some(crate::KeyPair::new_for_testing("qa-r3-duplex-a")),
                ..Default::default()
            },
        ));
        let reg_b = Arc::new(crate::registry::GossipRegistry::<()>::new(
            addr_b,
            crate::GossipConfig {
                key_pair: Some(crate::KeyPair::new_for_testing("qa-r3-duplex-b")),
                ..Default::default()
            },
        ));
        let count_a = Arc::new(AtomicUsize::new(0));
        let count_b = Arc::new(AtomicUsize::new(0));
        let handler_a = Arc::new(crate::registry::ActorTellHandlerSyncCell::new(Arc::new(
            CountTell(count_a.clone()),
        )));
        let handler_b = Arc::new(crate::registry::ActorTellHandlerSyncCell::new(Arc::new(
            CountTell(count_b.clone()),
        )));

        // Tiny 256-byte duplex guarantees both sides stall mid-frame!
        let (io_a, io_b) = tokio::io::duplex(256);
        let make_ctx =
            |reg: &Arc<crate::registry::GossipRegistry<()>>,
             peer: SocketAddr,
             handler: Arc<crate::registry::ActorTellHandlerSyncCell>| {
                ReadContext {
                    registry_weak: Arc::downgrade(reg),
                    peer_addr: peer,
                    session_source: peer,
                    peer_id: None,
                    authenticated_peer_id: None,
                    max_message_size: 1024 * 1024,
                    expected_schema_hash: None,
                    aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
                    inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
                    response_correlation: None,
                    response_writer: None,
                    tell_handler_sync: Some(handler),
                    tell_handler_sync_context: None,
                    ask_immediate_handler_sync: None,
                    ask_handler_sync: None,
                    sync_actor_handler: None,
                    streaming_state_handoff: None,
                }
            };

        let (handle_a, task_a, _) = LockFreeStreamHandle::new(
            io_a,
            addr_b,
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(make_ctx(&reg_a, addr_b, handler_a)),
        );
        let (handle_b, task_b, _) = LockFreeStreamHandle::new(
            io_b,
            addr_a,
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(make_ctx(&reg_b, addr_a, handler_b)),
        );

        const FRAMES: usize = 8;
        let payload = bytes::Bytes::from(vec![0xABu8; 4096]);
        let hdr = crate::framing::try_write_actor_tell_header(1, 2, payload.len()).unwrap();
        let send_all = |h: LockFreeStreamHandle, p: bytes::Bytes| async move {
            for _ in 0..FRAMES {
                h.write_header_and_payload_control_inline(hdr, 16, p.clone())
                    .await
                    .unwrap();
            }
        };

        tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(
                send_all(handle_a.clone(), payload.clone()),
                send_all(handle_b.clone(), payload),
            );
            while count_a.load(Ordering::Relaxed) < FRAMES
                || count_b.load(Ordering::Relaxed) < FRAMES
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect(
            "symmetric stalled ordinary writes must complete promptly without deadlock/blackout",
        );

        handle_a.shutdown();
        handle_b.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task_a).await;
        let _ = tokio::time::timeout(Duration::from_secs(2), task_b).await;
    }

    /// REMOTE-5: `signal_shutdown()` must immediately wake BOTH an IO task
    /// parked on `!identify_ready` AND an IO task parked in the stalled-write
    /// `select!`.
    #[tokio::test]
    async fn qa_r3_shutdown_wakes_identify_gate_and_stalled_ordinary_write_immediately() {
        // 1) Parked on !identify_ready
        let (io1, _peer1) = tokio::io::duplex(256);
        let (handle1, task1, _) = LockFreeStreamHandle::new_with_instance_id(
            io1,
            "127.0.0.1:49335".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
            LockFreeStreamHandle::allocate_instance_id(),
            true,
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
        handle1.shutdown();
        tokio::time::timeout(Duration::from_millis(500), task1)
            .await
            .expect("shutdown must immediately wake io_task parked on !identify_ready")
            .expect("task1 clean exit");

        // 2) Parked in stalled-write select! on a full duplex (peer not reading)
        let (io2, _peer2) = tokio::io::duplex(64);
        let (handle2, task2, _) = LockFreeStreamHandle::new(
            io2,
            "127.0.0.1:49336".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let payload = bytes::Bytes::from(vec![0xCDu8; 4096]);
        let hdr = crate::framing::try_write_actor_tell_header(1, 2, payload.len()).unwrap();
        handle2
            .write_header_and_payload_control_inline(hdr, 16, payload)
            .await
            .unwrap();
        // Give writer time to enter the stalled-write select! (past first 250ms slice)
        tokio::time::sleep(Duration::from_millis(320)).await;
        handle2.shutdown();
        tokio::time::timeout(Duration::from_millis(500), task2)
            .await
            .expect("shutdown must immediately wake io_task parked in stalled-write select!")
            .expect("task2 clean exit");
    }

    /// REMOTE-5: Stalled-write `select!` must never overwrite an already-staged
    /// `pending_cmd` or `pending_immediate_cmd` when subsequent frames arrive.
    #[tokio::test]
    async fn qa_r3_stalled_ordinary_write_never_drops_pending_cmd_or_immediate_cmd() {
        let (io, mut peer) = tokio::io::duplex(64);
        let (handle, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49337".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        let make_tell = |actor_id: u64, body: &[u8]| {
            let hdr = crate::framing::try_write_actor_tell_header(actor_id, 1, body.len()).unwrap();
            (hdr, bytes::Bytes::copy_from_slice(body))
        };

        // 0) Stall the writer mid-frame on a 512-byte tell over a 64-byte duplex.
        let (h0, p0) = make_tell(100, &[0x11u8; 512]);
        handle
            .write_header_and_payload_control_inline(h0, 16, p0)
            .await
            .unwrap();
        // Wait until writer enters the stalled-write select!
        tokio::time::sleep(Duration::from_millis(320)).await;

        // Enqueue 3 normal frames and 3 immediate frames while stalled, with pauses
        // so the stalled-write select! wakes on each one and tries to overwrite
        // `pending_cmd` / `pending_immediate_cmd` if unguarded.
        for i in 1..=3u64 {
            let (h, p) = make_tell(200 + i, &[i as u8; 8]);
            handle
                .write_header_and_payload_control_inline(h, 16, p)
                .await
                .unwrap();
            handle.write_queue.wake_consumer();
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        for i in 1..=3u64 {
            let (h, p) = make_tell(300 + i, &[10 + i as u8; 8]);
            handle
                .write_identifying_gossip_inline(h, 16, p)
                .await
                .unwrap();
            handle.immediate_write_queue.wake_consumer();
            tokio::time::sleep(Duration::from_millis(15)).await;
        }

        // Now drain ALL 7 frames from the peer side and verify none were dropped!
        let mut received_actors = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), async {
            for _ in 0..7 {
                let mut hdr = [0u8; crate::framing::ACTOR_TELL_FRAME_HEADER_LEN];
                peer.read_exact(&mut hdr).await.unwrap();
                let control = crate::framing::decode_control(hdr[..4].try_into().unwrap()).unwrap();
                assert_eq!(control.kind, crate::framing::WireKind::ActorTell);
                let actor_id = u64::from_be_bytes(hdr[4..12].try_into().unwrap());
                let body_len = control.body_len - crate::framing::ACTOR_TELL_HEADER_LEN;
                let mut body = vec![0u8; body_len];
                peer.read_exact(&mut body).await.unwrap();
                received_actors.push(actor_id);
            }
        })
        .await
        .expect("all 7 frames (stalled + 3 normal + 3 immediate) must arrive without silent drops");

        assert_eq!(received_actors[0], 100);
        // Immediate frames drain ahead of normal frames once stalled write completes,
        // and every single one of 301..=303 and 201..=203 must be present in order.
        let mut imm: Vec<u64> = received_actors
            .iter()
            .copied()
            .filter(|id| (301..=303).contains(id))
            .collect();
        let mut norm: Vec<u64> = received_actors
            .iter()
            .copied()
            .filter(|id| (201..=203).contains(id))
            .collect();
        assert_eq!(imm, vec![301, 302, 303], "no immediate frame dropped");
        assert_eq!(norm, vec![201, 202, 203], "no normal frame dropped");
        imm.clear();
        norm.clear();

        handle.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// REMOTE-5: `bounded_stream_flush` must treat an I/O error from
    /// `stream.flush()` as `AutoFlushOutcome::TearDown`, NOT `Completed`.
    #[tokio::test]
    async fn qa_r3_bounded_stream_flush_treats_io_error_as_teardown() {
        struct FailingFlushStream;
        impl AsyncWrite for FailingFlushStream {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "flush broken pipe",
                )))
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let mut s = FailingFlushStream;
        let mut write_wedged = None;
        let mut flush_wedged = None;
        let outcome = bounded_stream_flush(&mut s, &mut write_wedged, &mut flush_wedged).await;
        assert!(
            matches!(outcome, AutoFlushOutcome::TearDown),
            "bounded_stream_flush must return TearDown on flush I/O error"
        );
    }

    /// REMOTE-3 / REMOTE-5 / A3: Queue-full stream cancellation must NEVER call
    /// `signal_shutdown()` and must emit `StreamAbort` in causal order after
    /// `StreamStart` while skipping remaining queued `StreamData` chunks.
    #[tokio::test]
    async fn qa_r3_queue_full_stream_abort_never_shuts_down_connection() {
        let (io, mut peer) = tokio::io::duplex(256);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49338".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default().with_write_queue_capacity(64),
            None,
            None,
        );

        let stream_id = 17u32;
        let total_size = 100 * 64u32;
        let start_hdr = crate::framing::try_write_stream_request_start_header(
            stream_id, 1, total_size, 2, 3, 64,
        )
        .unwrap();
        writer
            .streaming_queue
            .push(StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(start_hdr),
                payload: bytes::Bytes::from(vec![0xAAu8; 64]),
            }))
            .await
            .unwrap();

        // Read StreamStart so we know it has reached the wire.
        let mut got_start = vec![0u8; start_hdr.len() + 64];
        peer.read_exact(&mut got_start).await.unwrap();
        assert_eq!(&got_start[..start_hdr.len()], &start_hdr);

        // Now fill the entire streaming_queue with StreamData chunks (large enough to
        // stall the 256-byte duplex so try_push returns Full).
        let mut chunk_idx = 1u32;
        loop {
            let hdr =
                crate::framing::try_write_stream_data_header(false, stream_id, chunk_idx, 512)
                    .unwrap();
            match writer
                .streaming_queue
                .try_push(StreamingCommand::VectoredWrite(VectoredSendItem {
                    header: InlineFrameHeader::from_array(hdr),
                    payload: bytes::Bytes::from(vec![0xBBu8; 512]),
                })) {
                Ok(()) => chunk_idx += 1,
                Err(StreamingTryPushError::Full(_)) => break,
                Err(StreamingTryPushError::Closed(_)) => panic!("queue unexpectedly closed"),
            }
        }

        // Cancel the stream while streaming_queue is 100% FULL!
        drop(StreamAbortGuard::new(&writer, stream_id));
        assert!(
            !writer.shutdown_signal.load(Ordering::Acquire),
            "cancelling a backpressured stream on a full streaming_queue must NOT shut down the connection"
        );

        // Queue a follow-up normal tell to prove the connection remains alive.
        let follow_hdr = crate::framing::try_write_actor_tell_header(99, 88, 5).unwrap();
        writer
            .write_header_and_payload_control_inline(
                follow_hdr,
                16,
                bytes::Bytes::from_static(b"alive"),
            )
            .await
            .expect("connection must remain open after stream abort");

        // Drain frames from peer: at most 1 in-flight StreamData frame (if writer had
        // already started writing it), then StreamAbort(17), then NEVER another
        // StreamData(17), and finally the follow-up ActorTell(99)!
        let mut saw_abort = false;
        let mut saw_follow = false;
        tokio::time::timeout(Duration::from_secs(3), async {
            while !saw_follow {
                let mut ctrl_bytes = [0u8; 4];
                peer.read_exact(&mut ctrl_bytes).await.unwrap();
                let control = crate::framing::decode_control(ctrl_bytes).unwrap();
                let mut body = vec![0u8; control.body_len];
                peer.read_exact(&mut body).await.unwrap();
                match control.kind {
                    crate::framing::WireKind::StreamData => {
                        let sid = u32::from_be_bytes(body[..4].try_into().unwrap());
                        assert!(
                            !saw_abort || sid != stream_id,
                            "no StreamData for aborted stream_id may follow StreamAbort"
                        );
                    }
                    crate::framing::WireKind::StreamAbort => {
                        let sid = u32::from_be_bytes(body[..4].try_into().unwrap());
                        assert_eq!(sid, stream_id);
                        assert!(!saw_abort, "StreamAbort must be emitted at most once");
                        saw_abort = true;
                    }
                    crate::framing::WireKind::ActorTell => {
                        let actor = u64::from_be_bytes(body[..8].try_into().unwrap());
                        assert_eq!(actor, 99);
                        saw_follow = true;
                    }
                    other => panic!("unexpected frame kind {other:?}"),
                }
            }
        })
        .await
        .expect("must observe StreamAbort and follow-up ActorTell");
        assert!(
            saw_abort,
            "must emit StreamAbort after StreamStart reached wire"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// REMOTE-3 / REMOTE-5: If an outbound stream is aborted BEFORE its
    /// `StreamStart` reaches the wire, the writer skips its chunks with ZERO
    /// wire traffic (neither `StreamStart` nor `StreamAbort` is sent).
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r3_unstarted_aborted_stream_emits_zero_wire_traffic() {
        let (io, mut peer) = tokio::io::duplex(1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49339".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        // Current-thread: enqueue StreamStart, StreamData, and abort BEFORE
        // yielding to the writer task, so StreamStart has NOT hit the wire yet.
        let stream_id = 33u32;
        let start_hdr =
            crate::framing::try_write_stream_request_start_header(stream_id, 1, 16, 2, 3, 8)
                .unwrap();
        let data_hdr =
            crate::framing::try_write_stream_data_header(false, stream_id, 1, 8).unwrap();
        writer
            .streaming_queue
            .try_push(StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(start_hdr),
                payload: bytes::Bytes::from_static(b"12345678"),
            }))
            .unwrap();
        writer
            .streaming_queue
            .try_push(StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(data_hdr),
                payload: bytes::Bytes::from_static(b"abcdefgh"),
            }))
            .unwrap();
        drop(StreamAbortGuard::new(&writer, stream_id));

        // Follow with a normal tell; it must be the VERY FIRST frame on the wire!
        let tell_hdr = crate::framing::try_write_actor_tell_header(77, 1, 2).unwrap();
        writer
            .write_header_and_payload_control_inline(tell_hdr, 16, bytes::Bytes::from_static(b"ok"))
            .await
            .unwrap();

        let mut ctrl_bytes = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut ctrl_bytes))
            .await
            .expect("follow-up tell must arrive")
            .unwrap();
        let control = crate::framing::decode_control(ctrl_bytes).unwrap();
        assert_eq!(
            control.kind,
            crate::framing::WireKind::ActorTell,
            "unstarted aborted stream must emit zero wire frames; got {control:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// REMOTE-5: `LeasedResponseStage::WritingTerminal` must stream terminal
    /// payloads that exceed `max_message_size - ASK_RESPONSE_HEADER_LEN` via V5
    /// `StreamResponseStart`/`StreamResponseData` instead of framing an illegal
    /// oversized inline response that tears down the peer's reader.
    #[tokio::test]
    async fn qa_r3_oversized_terminal_lease_streams_without_peer_teardown() {
        let addr: SocketAddr = "127.0.0.1:49340".parse().unwrap();
        let exit_notify = Arc::new(Notify::new());
        let slots = crate::connection_pool::reply_slots::ReplySlots::new(1, addr, exit_notify);
        let jobs = Arc::new(tokio::sync::Semaphore::new(1));
        let bytes = Arc::new(tokio::sync::Semaphore::new(1024));
        let terminal_bytes = vec![0x7Eu8; 600];
        let record = slots
            .try_reserve(
                4242,
                1024,
                Arc::new(crate::ReplyPayload::copy_from_slice(&terminal_bytes)),
                jobs.try_acquire_owned().expect("job permit"),
                bytes.try_acquire_many_owned(1024).expect("byte permit"),
            )
            .expect("reserve lease slot");
        record.cancel();

        let (mut writer_io, mut reader_io) = tokio::io::duplex(4096);
        let mut pending = PendingStreamingCommand::local(StreamingCommand::LeasedResponse(
            Box::new(LeasedResponse {
                record: record.clone(),
                stage: LeasedResponseStage::Reserved,
            }),
        ));
        let next_stream_id = AtomicU32::new(1);
        let max_message_size = 256; // 600 + 12 > 256 -> MUST stream!

        let write_task = tokio::spawn(async move {
            loop {
                let (_, complete) = write_streaming_command_slice_with_context(
                    &mut writer_io,
                    &mut pending,
                    STREAMING_THRESHOLD,
                    max_message_size,
                    &next_stream_id,
                )
                .await
                .expect("oversized terminal lease must stream cleanly");
                if complete {
                    break;
                }
            }
        });

        let ctx = ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: addr,
            session_source: addr,
            peer_id: None,
            max_message_size,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: None,
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
        };
        let mut read_state = ReadState::new();
        let mut streams = crate::protocol::StreamingState::new();
        let mut assembled = None;
        tokio::time::timeout(Duration::from_secs(2), async {
            while assembled.is_none() {
                if let Some(msg) = read_message_step(
                    &mut reader_io,
                    &mut read_state,
                    &ctx,
                    &mut streams,
                )
                .await
                .expect("peer reader must accept streamed terminal lease without MessageTooLarge")
                {
                    assembled = Some(msg);
                }
            }
        })
        .await
        .expect("streamed terminal lease must assemble");
        write_task.await.unwrap();

        match assembled.unwrap() {
            crate::handle::MessageReadResult::Response {
                correlation_id,
                payload,
            } => {
                assert_eq!(correlation_id, 4242);
                assert_eq!(payload.as_ref(), terminal_bytes.as_slice());
            }
            other => panic!("expected Response, got {other:?}"),
        }
    }

    /// REMOTE-5: `deferred_asks` must enforce a byte budget (`MAX_DEFERRED_ASK_BYTES`)
    /// alongside `DEFERRED_ASK_CAP` so large deferred asks are NACKed instead of
    /// retaining gigabytes.
    #[test]
    fn qa_r3_deferred_asks_enforce_byte_budget() {
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut deferred = std::collections::VecDeque::new();
        let mut queue = LocalStreamingQueue::new();
        // Each ask carries 16 MiB: 2 fit within 32 MiB, the 3rd must overflow to NACK.
        let make_big_ask = |corr: u32| crate::handle::MessageReadResult::Actor {
            msg_type: crate::MessageType::ActorAsk as u8,
            correlation_id: corr,
            actor_id: 1,
            type_hash: 2,
            request_id: None,
            schema_hash: None,
            payload: crate::AlignedBytes::from_pooled_slice(
                &vec![0u8; 16 * 1024 * 1024],
                pool.clone(),
            ),
        };

        park_deferred_ask(&mut deferred, make_big_ask(1), &mut queue, 0).unwrap();
        park_deferred_ask(&mut deferred, make_big_ask(2), &mut queue, 0).unwrap();
        assert_eq!(deferred.len(), 2);
        assert_eq!(queue.pending_ask_nack_count(), 0);

        park_deferred_ask(&mut deferred, make_big_ask(3), &mut queue, 0).unwrap();
        assert_eq!(
            deferred.len(),
            2,
            "3rd 16 MiB ask exceeds 32 MiB byte budget and must not be deferred"
        );
        assert_eq!(
            queue.pending_ask_nack_count(),
            1,
            "ask exceeding deferred byte budget must be NACKed"
        );
    }

    /// REMOTE-2: Once a route is committed in `write_routed_actor_ask`,
    /// steady-state concurrent asks on that route must bypass `route_bind_gate`
    /// completely instead of serializing across `.await`.
    #[tokio::test]
    async fn qa_r3_committed_route_bypasses_route_bind_gate() {
        let (io, mut peer) = tokio::io::duplex(4096);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49341".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        // First ask binds and commits route (10, 20).
        writer
            .write_routed_actor_ask(1, 10, 20, bytes::Bytes::from_static(b"first"))
            .await
            .unwrap();

        // Hold route_bind_gate (simulating another task mid-bind on a different route).
        let _gate = writer.route_bind_gate.lock().await;

        // Second ask on already-committed route (10, 20) MUST succeed immediately!
        tokio::time::timeout(
            Duration::from_millis(200),
            writer.write_routed_actor_ask(2, 10, 20, bytes::Bytes::from_static(b"second")),
        )
        .await
        .expect("committed route must bypass route_bind_gate without blocking")
        .expect("committed route write must succeed");

        // Verify peer receives RouteBind -> RoutedActorAsk(1) -> RoutedActorAsk(2).
        let mut kinds = Vec::new();
        for _ in 0..3 {
            let mut ctrl = [0u8; 4];
            peer.read_exact(&mut ctrl).await.unwrap();
            let c = crate::framing::decode_control(ctrl).unwrap();
            let mut body = vec![0u8; c.body_len];
            peer.read_exact(&mut body).await.unwrap();
            kinds.push(c.kind);
        }
        assert_eq!(
            kinds,
            vec![
                crate::framing::WireKind::RouteBind,
                crate::framing::WireKind::RoutedActorAsk,
                crate::framing::WireKind::RoutedActorAsk,
            ]
        );

        drop(_gate);
        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    #[tokio::test]
    async fn header_inline32_batches_into_single_vectored_write() {
        struct CountingVectoredIo {
            writes: Arc<std::sync::Mutex<Vec<usize>>>,
            received: Arc<std::sync::Mutex<Vec<u8>>>,
        }
        impl AsyncRead for CountingVectoredIo {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut tokio::io::ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
        }
        impl AsyncWrite for CountingVectoredIo {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                self.writes.lock().unwrap().push(1);
                self.received.lock().unwrap().extend_from_slice(buf);
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_write_vectored(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                bufs: &[std::io::IoSlice<'_>],
            ) -> Poll<std::io::Result<usize>> {
                let mut total = 0usize;
                let mut non_empty = 0usize;
                let mut received = self.received.lock().unwrap();
                for slice in bufs {
                    if !slice.is_empty() {
                        non_empty += 1;
                        received.extend_from_slice(slice);
                        total += slice.len();
                    }
                }
                self.writes.lock().unwrap().push(non_empty);
                Poll::Ready(Ok(total))
            }
            fn is_write_vectored(&self) -> bool {
                true
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let writes = Arc::new(std::sync::Mutex::new(Vec::new()));
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let io = CountingVectoredIo {
            writes: Arc::clone(&writes),
            received: Arc::clone(&received),
        };
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49342".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        let frame_count = 8usize;
        for i in 0..frame_count {
            let payload = bytes::Bytes::from(vec![0xABu8; 16]);
            let header = crate::framing::try_write_actor_ask_header(i as u32, 7, 9, payload.len())
                .expect("valid ActorAsk 32-byte header");
            writer
                .enqueue_write_nonblocking(WritePayload::HeaderInline32 { header, payload })
                .expect("HeaderInline32 enqueue must succeed");
        }

        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if received.lock().unwrap().len() == frame_count * (32 + 16) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("all HeaderInline32 frames must be written");

        let batch_sizes = writes.lock().unwrap().clone();
        assert!(
            batch_sizes.iter().any(|&chunks| chunks > 2),
            "consecutive HeaderInline32 frames must coalesce into vectored writes, got chunk counts {batch_sizes:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// REMOTE-2 / P-11: `OwnedChunks` and `write_chunks_once`/`poll_pending_ordinary`
    /// with >64 chunks and tiny partial writes must produce byte-exact output.
    #[tokio::test]
    async fn qa_r3_owned_chunks_and_ordinary_chunks_over_64_write_exact_bytes() {
        struct ShortWriter {
            max_per_write: usize,
            out: Vec<u8>,
        }
        impl AsyncWrite for ShortWriter {
            fn poll_write(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                let take = buf.len().min(self.max_per_write);
                self.out.extend_from_slice(&buf[..take]);
                Poll::Ready(Ok(take))
            }
            fn poll_write_vectored(
                mut self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                bufs: &[std::io::IoSlice<'_>],
            ) -> Poll<std::io::Result<usize>> {
                let mut budget = self.max_per_write;
                let mut written = 0usize;
                for slice in bufs {
                    if budget == 0 {
                        break;
                    }
                    let take = slice.len().min(budget);
                    self.out.extend_from_slice(&slice[..take]);
                    written += take;
                    budget -= take;
                }
                Poll::Ready(Ok(written))
            }
            fn is_write_vectored(&self) -> bool {
                true
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let chunks: Vec<bytes::Bytes> = (0..100u8)
            .map(|i| bytes::Bytes::from(vec![i; 13]))
            .collect();
        let expected: Vec<u8> = chunks.iter().flat_map(|c| c.iter().copied()).collect();

        // 1) StreamingCommand::OwnedChunks
        let mut sw1 = ShortWriter {
            max_per_write: 7,
            out: Vec::new(),
        };
        let mut pending =
            PendingStreamingCommand::local(StreamingCommand::OwnedChunks(chunks.clone()));
        loop {
            let (_, done) = write_streaming_command_slice(&mut sw1, &mut pending)
                .await
                .unwrap();
            if done {
                break;
            }
        }
        assert_eq!(sw1.out, expected);

        // 2) PendingOrdinaryWrite::Chunks via poll_pending_ordinary_nowait
        let mut sw2 = ShortWriter {
            max_per_write: 19,
            out: Vec::new(),
        };
        let mut ord = PendingOrdinaryWrite::Chunks { chunks, offset: 0 };
        loop {
            match poll_pending_ordinary_nowait(&mut sw2, &mut ord).await {
                OrdinaryWriteProgress::Complete(_) => break,
                OrdinaryWriteProgress::Partial(n) => assert!(n > 0),
                OrdinaryWriteProgress::Failed => panic!("unexpected failure"),
            }
        }
        assert_eq!(sw2.out, expected);
    }

    /// REMOTE-5: While `pending_ordinary_write` is stalled on an unread duplex
    /// past `STREAM_WRITE_SLICE_TIMEOUT` (so `stream_write_wedged_since` is
    /// armed), inbound frames from the peer must STILL be read and delivered
    /// immediately (no 29.75s read blackout).
    #[tokio::test]
    async fn qa_r3_stalled_write_processes_inbound_reads_without_29s_blackout() {
        struct CountTell(Arc<AtomicUsize>);
        impl crate::registry::ActorTellHandlerSync for CountTell {
            fn handle_actor_tell_sync(
                &self,
                _actor_id: u64,
                _type_hash: u32,
                _payload: crate::AlignedBytes,
            ) -> Result<()> {
                self.0.fetch_add(1, Ordering::Relaxed);
                Ok(())
            }
        }

        let local_addr: SocketAddr = "127.0.0.1:49342".parse().unwrap();
        let peer_addr: SocketAddr = "127.0.0.1:49343".parse().unwrap();
        let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
            local_addr,
            crate::GossipConfig {
                key_pair: Some(crate::KeyPair::new_for_testing("qa-r3-no-blackout")),
                ..Default::default()
            },
        ));
        let delivered = Arc::new(AtomicUsize::new(0));
        let handler = Arc::new(crate::registry::ActorTellHandlerSyncCell::new(Arc::new(
            CountTell(delivered.clone()),
        )));
        let (io, mut peer) = tokio::io::duplex(64);
        let ctx = ReadContext {
            registry_weak: Arc::downgrade(&registry),
            peer_addr,
            session_source: peer_addr,
            peer_id: None,
            authenticated_peer_id: None,
            max_message_size: 4096,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: Some(handler),
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
            streaming_state_handoff: None,
        };
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            peer_addr,
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(ctx),
        );

        // Stall writer on a 2048-byte outbound tell over a 64-byte duplex (peer does NOT read).
        let big_hdr = crate::framing::try_write_actor_tell_header(1, 1, 2048).unwrap();
        writer
            .write_header_and_payload_control_inline(
                big_hdr,
                16,
                bytes::Bytes::from(vec![0x55; 2048]),
            )
            .await
            .unwrap();
        // Wait past STREAM_WRITE_SLICE_TIMEOUT (250ms) so stream_write_wedged_since is set.
        tokio::time::sleep(Duration::from_millis(320)).await;

        // Now send an inbound tell from the non-reading peer; must be delivered promptly!
        let in_hdr = crate::framing::try_write_actor_tell_header(2, 2, 4).unwrap();
        peer.write_all(&in_hdr).await.unwrap();
        peer.write_all(b"ping").await.unwrap();

        tokio::time::timeout(Duration::from_millis(500), async {
            while delivered.load(Ordering::Relaxed) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("inbound tell must be delivered promptly while outbound write is stalled (no 29.75s blackout)");

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// REMOTE-3 / REMOTE-5: `abort_stream` must not push onto `write_queue` and
    /// overtake `StreamStart` still sitting in `streaming_queue`.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r3_abort_stream_does_not_overtake_queued_stream_start() {
        let (io, mut peer) = tokio::io::duplex(1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49344".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        let stream_id = 55u32;
        let start_hdr =
            crate::framing::try_write_stream_request_start_header(stream_id, 1, 32, 2, 3, 16)
                .unwrap();
        writer
            .streaming_queue
            .try_push(StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(start_hdr),
                payload: bytes::Bytes::from(vec![0x11u8; 16]),
            }))
            .unwrap();
        writer.abort_stream(stream_id, 7).await.unwrap();

        let follow_hdr = crate::framing::try_write_actor_tell_header(88, 1, 2).unwrap();
        writer
            .write_header_and_payload_control_inline(
                follow_hdr,
                16,
                bytes::Bytes::from_static(b"ok"),
            )
            .await
            .unwrap();

        // Since StreamStart had not yet hit the wire, neither StreamAbort nor
        // StreamStart should be sent ahead of the follow-up tell.
        let mut ctrl = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut ctrl))
            .await
            .expect("follow-up tell must arrive")
            .unwrap();
        let decoded = crate::framing::decode_control(ctrl).unwrap();
        assert_eq!(
            decoded.kind,
            crate::framing::WireKind::ActorTell,
            "abort_stream must never overtake queued StreamStart onto the wire, got {decoded:?}"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// PR #265 [P1]: Once a stream has started on the wire (`StreamStart`
    /// written), recording an abort must skip any unstarted pending `StreamData`
    /// chunk (offset == 0) instead of writing it before `StreamAbort`, while
    /// still emitting the `StreamAbort` frame immediately afterward.
    #[tokio::test]
    async fn qa_r3_pending_stream_data_is_skipped_when_aborted_after_start_on_wire() {
        // 1) Direct unit check on OutboundStreamTracker: chunk 0 started on
        // wire, chunk 1 is an unstarted pending StreamData command, abort is
        // recorded -> chunk 1 MUST be skipped and StreamAbort MUST be emitted.
        let aborted = AbortedStreams::new();
        let mut tracker = OutboundStreamTracker::new();
        let stream_id = 71u32;
        let start_cmd = StreamingCommand::VectoredWrite(VectoredSendItem {
            header: InlineFrameHeader::from_array(
                crate::framing::try_write_stream_request_start_header(stream_id, 1, 32, 2, 3, 16)
                    .unwrap(),
            ),
            payload: bytes::Bytes::from(vec![0x11u8; 16]),
        });
        let data_cmd = StreamingCommand::VectoredWrite(VectoredSendItem {
            header: InlineFrameHeader::from_array(
                crate::framing::try_write_stream_data_header(false, stream_id, 1, 16).unwrap(),
            ),
            payload: bytes::Bytes::from(vec![0x22u8; 16]),
        });

        // Mark chunk 0 as written to the wire (16 of 32 bytes remaining).
        tracker.note_wire_chunk_progress(&start_cmd, 44, true);
        assert!(aborted.record(stream_id, 9));

        assert_eq!(
            tracker.should_skip_queued_command(&aborted, &data_cmd),
            Ok(true),
            "unstarted pending StreamData for an aborted started stream must be skipped"
        );
        assert_eq!(
            tracker.take_ready_wire_abort(&aborted),
            Ok(Some((stream_id, 9))),
            "StreamAbort must still be emitted after skipping pending StreamData"
        );
        assert_eq!(
            tracker.should_skip_queued_command(&aborted, &data_cmd),
            Ok(true),
            "any further StreamData chunks for the aborted stream must stay suppressed"
        );

        // 2) End-to-end IO task check: stall an ordinary frame after chunk 0
        // reaches the wire so chunk 1 sits as an unstarted pending StreamData
        // command while the abort is recorded, then unblock and verify chunk 1
        // is NEVER written and StreamAbort IS written.
        let (io, mut peer) = tokio::io::duplex(64);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49345".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        writer.streaming_queue.push(start_cmd).await.unwrap();
        let mut got_start = vec![0u8; crate::framing::STREAM_REQUEST_START_FRAME_HEADER_LEN + 16];
        peer.read_exact(&mut got_start).await.unwrap();

        // Stall an ordinary write on the 64-byte duplex so `pending_ordinary_write`
        // blocks new stream writes while chunk 1 is queued and then aborted.
        let blocker_hdr = crate::framing::try_write_actor_tell_header(50, 1, 512).unwrap();
        writer
            .write_header_and_payload_control_inline(
                blocker_hdr,
                16,
                bytes::Bytes::from(vec![0xEEu8; 512]),
            )
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;

        writer.streaming_queue.push(data_cmd).await.unwrap();
        drop(StreamAbortGuard::new(&writer, stream_id));

        // Drain blocker tell + StreamAbort; StreamData(chunk 1) must NEVER appear!
        let mut saw_abort = false;
        tokio::time::timeout(Duration::from_secs(3), async {
            while !saw_abort {
                let mut ctrl = [0u8; 4];
                peer.read_exact(&mut ctrl).await.unwrap();
                let decoded = crate::framing::decode_control(ctrl).unwrap();
                let mut body = vec![0u8; decoded.body_len];
                peer.read_exact(&mut body).await.unwrap();
                match decoded.kind {
                    crate::framing::WireKind::ActorTell => {}
                    crate::framing::WireKind::StreamData => {
                        panic!("unstarted pending StreamData must not be written after abort");
                    }
                    crate::framing::WireKind::StreamAbort => {
                        let sid = u32::from_be_bytes(body[..4].try_into().unwrap());
                        assert_eq!(sid, stream_id);
                        saw_abort = true;
                    }
                    other => panic!("unexpected frame kind {other:?}"),
                }
            }
        })
        .await
        .expect("StreamAbort must be emitted promptly after unblocking");

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// PR #265 [P2]: When the bounded `aborted_streams` table reaches capacity
    /// (256 entries), `try_abort_stream` (`StreamAbortGuard::drop`) must NOT
    /// silently drop the abort — it must deterministically retire the
    /// connection so the peer tears down all partial reassemblies immediately.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r3_aborted_streams_overflow_retires_connection_instead_of_dropping_abort() {
        let (io, _peer) = tokio::io::duplex(256);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49346".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        // Fill the bounded out-of-band abort table to capacity before the
        // current-thread writer task is polled.
        for id in 0..MAX_ABORTED_STREAMS_CAP as u32 {
            assert!(
                writer.aborted_streams.record(id + 1, 1),
                "entry {id} must fit within MAX_ABORTED_STREAMS_CAP"
            );
        }
        assert!(
            !writer.shutdown_signal.load(Ordering::Acquire),
            "filling table to capacity without overflow must not retire connection"
        );

        // The 257th drop-safe abort overflows the bounded table and must
        // deterministically retire the connection rather than dropping silently.
        drop(StreamAbortGuard::new(
            &writer,
            (MAX_ABORTED_STREAMS_CAP as u32) + 1,
        ));
        assert!(
            writer.shutdown_signal.load(Ordering::Acquire),
            "aborted_streams overflow in StreamAbortGuard::drop must retire the connection"
        );

        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("retired IO task must exit promptly on aborted_streams overflow")
            .expect("IO task exits cleanly");
    }

    /// PR #265 [P1]: `OutboundStreamTracker::suppress` must NEVER evict an
    /// older suppressed stream ID while queued `StreamData` commands for that
    /// stream remain in `streaming_queue`. Exceeding `MAX_ABORTED_STREAMS_CAP`
    /// while queued chunks remain must fail closed (retire the connection) so
    /// no orphaned `StreamData` without a `StreamStart` can ever hit the wire.
    #[tokio::test]
    async fn qa_r3_suppression_table_overflow_fails_closed_instead_of_sending_orphaned_stream_data()
    {
        let (io, mut peer) = tokio::io::duplex(64);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49347".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        let make_start = |stream_id: u32, payload_len: usize| {
            StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(
                    crate::framing::try_write_stream_request_start_header(
                        stream_id,
                        1,
                        (payload_len + 16) as u32,
                        2,
                        3,
                        payload_len,
                    )
                    .unwrap(),
                ),
                payload: bytes::Bytes::from(vec![0x11u8; payload_len]),
            })
        };
        let make_data = |stream_id: u32| {
            StreamingCommand::VectoredWrite(VectoredSendItem {
                header: InlineFrameHeader::from_array(
                    crate::framing::try_write_stream_data_header(false, stream_id, 1, 16).unwrap(),
                ),
                payload: bytes::Bytes::from(vec![0x22u8; 16]),
            })
        };

        // 1) Queue 200 aborted StreamStarts followed by a live blocker StreamStart
        // (payload 512B on a 64B duplex so it stalls mid-frame before reaching
        // the tail of streaming_queue), then 57 more StreamStarts, then an
        // orphaned StreamData chunk for stream 1 at the tail.
        let batch1_count = 200u32;
        let total_aborted = (MAX_ABORTED_STREAMS_CAP as u32) + 1; // 257
        let blocker_stream_id = 9_999u32;

        for id in 1..=batch1_count {
            assert!(writer.aborted_streams.record(id, 1));
            writer
                .streaming_queue
                .push(make_start(id, 16))
                .await
                .unwrap();
        }
        writer
            .streaming_queue
            .push(make_start(blocker_stream_id, 512))
            .await
            .unwrap();
        for id in (batch1_count + 1)..=total_aborted {
            writer
                .streaming_queue
                .push(make_start(id, 16))
                .await
                .unwrap();
        }
        writer.streaming_queue.push(make_data(1)).await.unwrap();

        // 2) Read the blocker StreamStart header (4B control) so we know the IO
        // task has already absorbed and suppressed streams 1..=200 (draining
        // aborted_streams back to 0) while keeping streaming_queue non-empty.
        let mut ctrl = [0u8; 4];
        tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut ctrl))
            .await
            .expect("blocker StreamStart header must arrive")
            .unwrap();
        let decoded = crate::framing::decode_control(ctrl).unwrap();
        assert_eq!(decoded.kind, crate::framing::WireKind::StreamStart);

        // 3) Abort the remaining 57 streams (fits easily in aborted_streams)
        // and finish draining the blocker frame so the IO task processes
        // streams 201..=257 while StreamData(1) is still queued behind them.
        for id in (batch1_count + 1)..=total_aborted {
            assert!(
                writer.aborted_streams.record(id, 1),
                "batch 2 abort {id} must fit in aborted_streams"
            );
        }
        let mut blocker_body = vec![0u8; decoded.body_len];
        tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut blocker_body))
            .await
            .expect("blocker StreamStart body must drain")
            .unwrap();

        // 4) Suppression table overflow on stream 257 MUST fail closed (retire
        // the connection) so the peer observes clean EOF and NEVER receives
        // an orphaned StreamData frame for stream 1.
        let mut next = [0u8; 4];
        let read_res = tokio::time::timeout(Duration::from_secs(2), peer.read(&mut next))
            .await
            .expect("peer must observe EOF promptly on suppression overflow")
            .unwrap();
        assert_eq!(
            read_res, 0,
            "suppression overflow must close connection without emitting orphaned StreamData, got {read_res} bytes ({next:02x?})"
        );

        tokio::time::timeout(Duration::from_secs(2), task)
            .await
            .expect("IO task must exit promptly on suppression table overflow")
            .expect("IO task exits cleanly");
    }

    /// PR #265 [P2]: Even when `deferred` (`slot`) is empty and the NACK queue
    /// is full (`PENDING_ASK_NACK_CAP`), `park_deferred_ask` must enforce
    /// `MAX_DEFERRED_ASK_BYTES` unconditionally instead of bypassing the byte
    /// cap for a single oversized ask.
    #[test]
    fn qa_r3_deferred_ask_hold_slot_enforces_byte_cap_when_empty() {
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut deferred = std::collections::VecDeque::new();
        let mut queue = LocalStreamingQueue::new();

        // Saturate the NACK queue to PENDING_ASK_NACK_CAP so the NACK path
        // cannot absorb the oversized ask.
        for corr in 1..=(PENDING_ASK_NACK_CAP as u32) {
            queue
                .queue_ask_nack(crate::framing::write_ask_nack_header(
                    corr,
                    crate::framing::AskNackReason::Backpressure,
                ))
                .unwrap();
        }
        assert!(!queue.has_room_for_ask_nack_occupying(0));
        assert!(deferred.is_empty());

        let oversized_ask = crate::handle::MessageReadResult::Actor {
            msg_type: crate::MessageType::ActorAsk as u8,
            correlation_id: 99_999,
            actor_id: 1,
            type_hash: 2,
            request_id: None,
            schema_hash: None,
            payload: crate::AlignedBytes::from_pooled_slice(
                &vec![0xABu8; MAX_DEFERRED_ASK_BYTES + 1],
                pool,
            ),
        };

        let err = park_deferred_ask(&mut deferred, oversized_ask, &mut queue, 0)
            .expect_err("oversized ask (> MAX_DEFERRED_ASK_BYTES) must fail closed even when deferred slot is empty");
        assert!(
            is_ask_capacity_violation(&err),
            "expected ask capacity violation, got {err:?}"
        );
        assert!(
            deferred.is_empty(),
            "oversized ask must not be buffered in deferred hold slot"
        );
        assert_eq!(queue.pending_ask_nack_count(), PENDING_ASK_NACK_CAP);
    }

    /// PR #265 [P1]: An abort recorded while `streaming_queue` is empty must
    /// NOT be pruned on empty-queue turns before the stream's `StreamStart`
    /// arrives, and suppression must likewise survive empty-queue gaps between
    /// `StreamStart` and `StreamData`. Neither frame may hit the wire.
    #[tokio::test]
    async fn qa_r3_pending_abort_survives_empty_queue_before_stream_start_and_data() {
        let (io, mut peer) = tokio::io::duplex(4096);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49348".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        let stream_id = 4242u32;

        // 1) Record abort while streaming_queue is completely empty.
        writer.abort_stream(stream_id, 7).await.unwrap();

        // Force the IO task through empty-queue pre-park turns (absorbing
        // aborted_streams while streaming_queue is empty) by exchanging a
        // probe tell after a brief pause for the pre-park drain to run.
        tokio::time::sleep(Duration::from_millis(30)).await;
        let send_probe = |corr: u32| {
            let hdr = crate::framing::try_write_actor_tell_header(corr as u64, 1, 2).unwrap();
            writer.write_header_and_payload_control_inline(
                hdr,
                16,
                bytes::Bytes::from_static(b"ok"),
            )
        };
        async fn read_expect_tell(peer: &mut tokio::io::DuplexStream) {
            let mut ctrl = [0u8; 4];
            tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut ctrl))
                .await
                .expect("probe tell header must arrive")
                .unwrap();
            let decoded = crate::framing::decode_control(ctrl).unwrap();
            assert_eq!(
                decoded.kind,
                crate::framing::WireKind::ActorTell,
                "aborted stream must never emit {:?} onto the wire",
                decoded.kind
            );
            let mut body = vec![0u8; decoded.body_len];
            tokio::time::timeout(Duration::from_secs(2), peer.read_exact(&mut body))
                .await
                .expect("probe tell body must arrive")
                .unwrap();
        }

        send_probe(1).await.unwrap();
        read_expect_tell(&mut peer).await;
        tokio::time::sleep(Duration::from_millis(30)).await;

        // 2) Now StreamStart arrives after empty-queue turns -> must be suppressed.
        let start_cmd = StreamingCommand::VectoredWrite(VectoredSendItem {
            header: InlineFrameHeader::from_array(
                crate::framing::try_write_stream_request_start_header(stream_id, 1, 32, 2, 3, 16)
                    .unwrap(),
            ),
            payload: bytes::Bytes::from(vec![0x11u8; 16]),
        });
        writer.streaming_queue.push(start_cmd).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        send_probe(2).await.unwrap();
        read_expect_tell(&mut peer).await;
        tokio::time::sleep(Duration::from_millis(30)).await;

        // 3) Now StreamData arrives after another empty-queue gap -> must ALSO
        // stay suppressed (never emitted as orphaned StreamData).
        let data_cmd = StreamingCommand::VectoredWrite(VectoredSendItem {
            header: InlineFrameHeader::from_array(
                crate::framing::try_write_stream_data_header(false, stream_id, 1, 16).unwrap(),
            ),
            payload: bytes::Bytes::from(vec![0x22u8; 16]),
        });
        writer.streaming_queue.push(data_cmd).await.unwrap();
        tokio::time::sleep(Duration::from_millis(30)).await;
        send_probe(3).await.unwrap();
        read_expect_tell(&mut peer).await;

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// REMOTE-P0-4: Aborting `io_task` synchronously BEFORE its first poll
    /// (e.g. during simultaneous-dial tie-break rejection on a `current_thread`
    /// runtime) must STILL run `StreamIoExitGuard::drop`, releasing the
    /// `Verified` address-ownership claim and closing/reclaiming queues and
    /// `ReplySlots` without deadlocking waiters.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r1_pre_first_poll_abort_tasks_runs_exit_guard_and_reclaims_resources() {
        let local_addr: SocketAddr = "127.0.0.1:49401".parse().unwrap();
        let peer_addr: SocketAddr = "127.0.0.1:49402".parse().unwrap();
        let session_source: SocketAddr = "127.0.0.1:59402".parse().unwrap();
        let config = crate::GossipConfig {
            key_pair: Some(crate::KeyPair::new_for_testing("qa-r1-pre-poll-local")),
            ..Default::default()
        };
        let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(
            local_addr, config,
        ));
        let peer_kp = crate::KeyPair::new_for_testing("qa-r1-pre-poll-peer");
        let peer_id = peer_kp.peer_id();
        let peer_node_id = crate::GossipNodeId::from_bytes(&peer_kp.public_key_bytes()).unwrap();
        let instance_id = LockFreeStreamHandle::allocate_instance_id();

        let (_outcome, receipt) = registry
            .add_connection_scoped_peer_claim_with_instance(
                peer_addr,
                peer_node_id,
                crate::addr_ownership::ClaimKind::Verified,
                session_source,
                Some(instance_id),
            )
            .await;
        assert!(receipt.is_some(), "Verified claim must be registered");
        assert_eq!(
            registry.registry_owner.routes_to(&peer_addr),
            Some(peer_id.clone())
        );

        let (io, _peer_io) = tokio::io::duplex(4096);
        let read_ctx = ReadContext {
            authenticated_peer_id: Some(Arc::new(peer_id.clone())),
            streaming_state_handoff: None,
            registry_weak: Arc::downgrade(&registry),
            peer_addr,
            session_source,
            peer_id: Some(peer_id),
            max_message_size: MASTER_BUFFER_SIZE,
            expected_schema_hash: None,
            aligned_pool: registry.connection_pool.aligned_bytes_pool(),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: None,
            tell_handler_sync: None,
            tell_handler_sync_context: None,
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
        };
        let (stream_handle, writer_task, _) = LockFreeStreamHandle::new_with_instance_id(
            io,
            peer_addr,
            ChannelId::TellAsk,
            BufferConfig::default().with_write_queue_capacity(128),
            None,
            Some(read_ctx),
            instance_id,
            false,
        );
        let stream_handle = Arc::new(stream_handle);

        // Reserve a ReplySlot BEFORE `io_task` has ever been polled.
        let jobs = Arc::new(tokio::sync::Semaphore::new(1));
        let bytes = Arc::new(tokio::sync::Semaphore::new(1024));
        let record = stream_handle
            .reply_slots()
            .try_reserve(
                77,
                128,
                Arc::new(crate::ReplyPayload::from_static(b"closed")),
                jobs.clone().try_acquire_owned().unwrap(),
                bytes.clone().try_acquire_many_owned(128).unwrap(),
            )
            .expect("reserve reply slot");

        let mut conn = LockFreeConnection::new(peer_addr, ConnectionDirection::Outbound);
        conn.stream_handle = Some(stream_handle.clone());
        conn.task_tracker.set_writer(writer_task.abort_handle());

        // Abort synchronously BEFORE yielding: `io_task` has NEVER been polled.
        conn.abort_tasks();
        assert!(stream_handle.exit_flag.load(Ordering::Acquire));
        assert!(stream_handle.write_queue.is_closed());
        assert!(stream_handle.immediate_write_queue.is_closed());
        assert!(stream_handle.streaming_queue.is_closed());

        // Dropping the unpolled task runs `StreamIoExitGuard::drop`.
        let _ = writer_task.await;

        // ReplySlot waiter must resolve promptly and release permits (no deadlock).
        let wait_res = tokio::time::timeout(Duration::from_secs(2), record.wait_complete())
            .await
            .expect("ReplyRecord::wait_complete must not hang after pre-first-poll abort");
        assert!(wait_res.is_err());
        assert_eq!(jobs.available_permits(), 1);
        assert_eq!(bytes.available_permits(), 1024);

        // Verified address-ownership claim must be released by `StreamIoExitGuard::drop`.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while registry.registry_owner.routes_to(&peer_addr).is_some() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "Verified address-ownership claim leaked after pre-first-poll abort_tasks()"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    /// SWIM-P0-1: Cumulative stream cancellations > `MAX_ABORTED_STREAMS_CAP`
    /// (256) over the life of a persistent connection must retire completed
    /// suppression entries instead of triggering `SuppressionTableOverflow`.
    #[tokio::test]
    async fn qa_r1_more_than_256_cumulative_stream_cancellations_do_not_kill_connection() {
        let (io, mut peer) = tokio::io::duplex(64 * 1024);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49403".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        // Drain the peer side concurrently so any StreamStart/StreamAbort
        // frames that reach the wire before cancellation never stall the
        // 64 KiB duplex buffer, then wait for the final "live" ActorTell.
        let peer_reader = tokio::spawn(async move {
            loop {
                let mut ctrl = [0u8; 4];
                peer.read_exact(&mut ctrl).await.unwrap();
                let decoded = crate::framing::decode_control(ctrl).unwrap();
                let mut body = vec![0u8; decoded.body_len];
                peer.read_exact(&mut body).await.unwrap();
                if decoded.kind == crate::framing::WireKind::ActorTell {
                    assert_eq!(&body[12..], b"live");
                    return;
                }
            }
        });

        let total_cancellations = (MAX_ABORTED_STREAMS_CAP as u32) + 64; // 320 > 256
        for i in 0..total_cancellations {
            let stream_id = i * 2 + 1;
            let start_hdr = crate::framing::try_write_stream_request_start_header(
                stream_id, 1, 32_768, 2, 3, 16_384,
            )
            .unwrap();
            writer
                .streaming_queue
                .push(StreamingCommand::VectoredWrite(VectoredSendItem {
                    header: InlineFrameHeader::from_array(start_hdr),
                    payload: bytes::Bytes::from(vec![0x11u8; 16_384]),
                }))
                .await
                .expect("connection must stay open across >256 cumulative stream cancellations");
            // Simulate StreamAbortGuard::drop (producer cancelled mid-stream).
            drop(StreamAbortGuard::new(&writer, stream_id));

            if i % 32 == 31 {
                // Allow IO task to drain and retire the batch.
                let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
                while writer.streaming_queue.has_pending() {
                    assert!(tokio::time::Instant::now() < deadline);
                    tokio::task::yield_now().await;
                }
            }
        }

        let follow_hdr = crate::framing::try_write_actor_tell_header(999, 7, 4).unwrap();
        writer
            .write_header_and_payload_control_inline(
                follow_hdr,
                16,
                bytes::Bytes::from_static(b"live"),
            )
            .await
            .expect("connection must remain writable after >256 stream cancellations");

        tokio::time::timeout(Duration::from_secs(5), peer_reader)
            .await
            .expect("follow-up ActorTell must arrive after >256 cumulative stream cancellations")
            .expect("peer reader task must not panic");

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// SWIM-P0-1: `try_tell_control_actor_frame` must succeed when ordinary
    /// `write_queue` is completely saturated, reject frames > 64 KiB, and
    /// preempt queued `leftover_commands` at frame boundaries under TCP
    /// backpressure.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r1_control_frame_bypasses_full_write_queue_and_preempts_leftover_commands() {
        let addr: SocketAddr = "127.0.0.1:49404".parse().unwrap();
        let (io, mut peer) = tokio::io::duplex(256);
        let (stream_handle, task, _) = LockFreeStreamHandle::new(
            io,
            addr,
            ChannelId::TellAsk,
            BufferConfig::default().with_write_queue_capacity(128),
            None,
            None,
        );
        let conn: ConnectionHandle<()> = ConnectionHandle::new_stream(
            addr,
            ConnectionDirection::Outbound,
            Arc::new(stream_handle),
            CorrelationTracker::new(),
        );

        // 1) Oversize control frame (> 64 KiB) is rejected locally.
        let oversize_err = conn
            .try_tell_control_actor_frame(
                1,
                1,
                bytes::Bytes::from(vec![0u8; MAX_CONTROL_ACTOR_FRAME_BYTES + 1]),
            )
            .expect_err("control frame > 64 KiB must be rejected");
        assert!(matches!(oversize_err, GossipError::MessageTooLarge { .. }));

        // 2) Saturate ordinary `write_queue` completely before `io_task` runs.
        let big_payload = bytes::Bytes::from(vec![0x55u8; 2048]);
        let mut ordinary_count = 0usize;
        while conn
            .try_tell_actor_frame(100 + ordinary_count as u64, 1, big_payload.clone())
            .is_ok()
        {
            ordinary_count += 1;
        }
        assert!(ordinary_count >= 128, "ordinary write_queue must be full");
        assert!(matches!(
            conn.try_tell_actor_frame(9999, 1, big_payload.clone()),
            Err(GossipError::WriteQueueFull)
        ));

        // 3) Let `io_task` pop its first batch of ordinary frames, hit partial
        // write on frame #0 (2048B on a 256B duplex), and park the remaining
        // frames of the batch into `leftover_commands`.
        tokio::time::sleep(Duration::from_millis(20)).await;

        // 4) Enqueue a SWIM control frame while ordinary `write_queue` is
        // saturated AND `leftover_commands` holds the rest of the batch.
        conn.try_tell_control_actor_frame(777, 42, bytes::Bytes::from_static(b"swim-ping"))
            .expect("control lane must succeed even when ordinary write_queue is full");

        // 5) Drain frames on the peer: frame #0 (already partially on the wire)
        // finishes first, and the control frame (actor 777) MUST preempt the
        // remaining frames in `leftover_commands` and arrive second!
        let mut seen_actors = Vec::new();
        tokio::time::timeout(Duration::from_secs(3), async {
            for _ in 0..2 {
                let mut ctrl = [0u8; 4];
                peer.read_exact(&mut ctrl).await.unwrap();
                let decoded = crate::framing::decode_control(ctrl).unwrap();
                assert_eq!(decoded.kind, crate::framing::WireKind::ActorTell);
                let mut body = vec![0u8; decoded.body_len];
                peer.read_exact(&mut body).await.unwrap();
                let actor_id = u64::from_be_bytes(body[..8].try_into().unwrap());
                seen_actors.push(actor_id);
            }
        })
        .await
        .expect("first two frames must arrive promptly");

        assert_eq!(
            seen_actors[0], 100,
            "frame #0 was already partially written on the wire"
        );
        assert_eq!(
            seen_actors[1], 777,
            "control frame must preempt leftover_commands and arrive immediately after frame #0, got {seen_actors:?}"
        );

        conn.stream_handle().unwrap().shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    /// REM-POOL-P1-05: Steady-state outbound write batches must NOT broadcast
    /// on `exit_notify` (so parked `wait_for_exit()` tasks are not woken per
    /// write batch), while `wait_until_bytes_written` still wakes promptly.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r1_steady_state_writes_do_not_wake_exit_notify() {
        let (io, mut peer) = tokio::io::duplex(4096);
        let (writer, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49405".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );

        let exit_wait = writer.exit_notify.notified();
        tokio::pin!(exit_wait);
        exit_wait.as_mut().enable();

        let hdr = crate::framing::try_write_actor_tell_header(1, 2, 5).unwrap();
        writer
            .write_header_and_payload_control_inline(hdr, 16, bytes::Bytes::from_static(b"hello"))
            .await
            .unwrap();
        writer
            .wait_until_bytes_written(21)
            .await
            .expect("wait_until_bytes_written must wake promptly via bytes_written_notify");

        let mut buf = [0u8; 21];
        peer.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf[16..], b"hello");

        assert!(
            futures::poll!(exit_wait.as_mut()).is_pending(),
            "steady-state write batch must not wake exit_notify waiters"
        );

        writer.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
        assert!(
            futures::poll!(exit_wait.as_mut()).is_ready(),
            "true lifecycle exit must still wake exit_notify waiters"
        );
    }
}

#[cfg(test)]
mod stream_writer_lease_tests;
