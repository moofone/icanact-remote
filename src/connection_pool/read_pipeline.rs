/// R-6: one-shot handoff of the accept path's first-frame `StreamingState` to
/// this connection's IO task. See `ReadContext::streaming_state_handoff`.
pub(crate) struct StreamingStateHandoff {
    pub(crate) cell: std::sync::Mutex<Option<crate::protocol::StreamingState>>,
    pub(crate) ready: tokio::sync::Notify,
}

#[derive(Clone)]
#[doc(hidden)]
pub struct ReadContext {
    pub(crate) registry_weak: std::sync::Weak<GossipRegistry>,
    pub(crate) peer_addr: SocketAddr,
    /// R-11: this exact connection's own session discriminator, unique per
    /// physical connection.
    ///
    /// For inbound connections this equals `peer_addr` (the remote client's
    /// ephemeral source port, already unique per connection). For outbound
    /// connections it is THIS socket's own local ephemeral port, not the
    /// dial target -- the dial target (`peer_addr` for an outbound
    /// connection) is the peer's fixed listening port and is identical for
    /// every connection we ever make to it, so it cannot distinguish a
    /// redial's new connection from an old one still draining. Threaded
    /// through to `merge_full_sync_from` so the R-11 restart-sequence
    /// exemption can only ever be armed or consumed by the connection that
    /// established it.
    pub(crate) session_source: SocketAddr,
    /// Best-effort peer identity for this connection.
    ///
    /// This is used to avoid mis-attributing disconnects from stale/duplicate
    /// connections (for example tie-breaker drops during simultaneous dial).
    pub(crate) peer_id: Option<crate::PeerId>,
    /// Identity this exact physical connection cryptographically proved
    /// (derived from its own TLS peer certificate), or `None` when the
    /// session proved none (plaintext, or no usable certificate).
    ///
    /// Unlike `peer_id` this is never filled from address caches or
    /// configuration, so it is safe to attribute replies to. Replies completed
    /// by this connection's read pipeline snapshot it into the correlation slot
    /// (`CorrelationTracker::complete_attributed`).
    pub(crate) authenticated_peer_id: Option<Arc<crate::PeerId>>,
    pub(crate) max_message_size: usize,
    pub(crate) expected_schema_hash: Option<u64>,
    pub(crate) aligned_pool: Arc<crate::AlignedBytesPool>,
    /// Route bindings are scoped to this exact transport connection.
    pub(crate) inbound_routes: Arc<crate::route_interning::RouteTable>,
    pub(crate) response_correlation: Option<Arc<CorrelationTracker>>,
    pub(crate) response_writer: Option<Arc<crate::ask_responder::ResponseWriter>>,
    pub(crate) tell_handler_sync: Option<Arc<crate::registry::ActorTellHandlerSyncCell>>,
    pub(crate) tell_handler_sync_context:
        Option<Arc<crate::registry::ActorTellHandlerSyncContextCell>>,
    pub(crate) ask_immediate_handler_sync:
        Option<Arc<crate::registry::ActorAskImmediateHandlerSyncCell>>,
    pub(crate) ask_handler_sync: Option<Arc<crate::registry::ActorAskHandlerSyncCell>>,
    pub(crate) sync_actor_handler: Option<Arc<crate::registry::ActorMessageHandlerSyncCell>>,
    /// R-6: one-shot handoff of the accept path's first-frame `StreamingState`
    /// to this connection's IO task, so a multi-chunk `StreamStart` arriving as
    /// the connection's first frame is not split across two separate states
    /// (which would tear the connection down on the follow-up chunk). The IO
    /// task awaits `ready` and takes the state before its read loop; the accept
    /// path fills `cell` and notifies once it has processed the first frame.
    /// `None` on outbound connections and in tests (no separate first-frame
    /// read).
    pub(crate) streaming_state_handoff: Option<Arc<StreamingStateHandoff>>,
}

#[cfg(test)]
mod read_pipeline_tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use tokio::io::AsyncWriteExt;

    /// The direct-response stream-id allocator is process-global; serialize the
    /// tests that swap/observe it so they cannot race each other under parallel
    /// test execution.
    fn allocator_test_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: std::sync::OnceLock<std::sync::Mutex<()>> = std::sync::OnceLock::new();
        LOCK.get_or_init(|| std::sync::Mutex::new(()))
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    #[tokio::test]
    async fn zero_length_frame_is_rejected_before_body_read() {
        let (mut writer, mut reader) = tokio::io::duplex(crate::framing::LENGTH_PREFIX_LEN);
        writer.write_all(&0u32.to_be_bytes()).await.unwrap();

        let ctx = super::ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: "127.0.0.1:9000".parse().unwrap(),
            session_source: "127.0.0.1:9000".parse().unwrap(),
            peer_id: None,
            max_message_size: 1024,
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

        let error = super::read_message_step(
            &mut reader,
            &mut super::ReadState::new(),
            &ctx,
            &mut crate::protocol::StreamingState::new(),
        )
        .await
        .expect_err("zero-length frames must be rejected before entering ReadBody");
        assert!(
            matches!(error, crate::GossipError::Network(ref io) if io.kind() == std::io::ErrorKind::InvalidData)
        );
    }

    /// `RawTell` is the one kind whose body has no fixed header, so a frame
    /// that is only the control word (an empty raw tell) is valid and must be
    /// delivered as an empty raw payload, leaving the reader ready for the
    /// next frame.
    #[tokio::test]
    async fn zero_length_raw_tell_is_delivered_and_reader_stays_in_sync() {
        let (mut writer, mut reader) = tokio::io::duplex(64);
        let mut wire =
            crate::framing::encode_control(crate::framing::WireKind::RawTell, 0).to_vec();
        wire.extend_from_slice(&crate::framing::encode_control(
            crate::framing::WireKind::RawTell,
            3,
        ));
        wire.extend_from_slice(b"abc");
        writer.write_all(&wire).await.unwrap();

        let ctx = super::ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: "127.0.0.1:9000".parse().unwrap(),
            session_source: "127.0.0.1:9000".parse().unwrap(),
            peer_id: None,
            max_message_size: 1024,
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
        let mut state = super::ReadState::new();
        let mut streaming = crate::protocol::StreamingState::new();
        let mut delivered = Vec::new();
        while delivered.len() < 2 {
            if let Some(crate::handle::MessageReadResult::Raw(payload)) =
                super::read_message_step(&mut reader, &mut state, &ctx, &mut streaming)
                    .await
                    .expect("raw tells must parse")
            {
                delivered.push(payload);
            }
        }
        assert_eq!(delivered[0].as_ref(), b"");
        assert_eq!(delivered[1].as_ref(), b"abc");
    }

    #[tokio::test]
    async fn stream_abort_uses_complete_frame_path_without_reservation() {
        let frame = crate::framing::write_stream_abort_header(7, 9);
        let (mut writer, mut reader) = tokio::io::duplex(frame.len());
        writer.write_all(&frame).await.unwrap();
        let ctx = super::ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: "127.0.0.1:9001".parse().unwrap(),
            session_source: "127.0.0.1:9001".parse().unwrap(),
            peer_id: None,
            max_message_size: 1024,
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
        let mut state = super::ReadState::new();
        let mut streams = crate::protocol::StreamingState::new();
        let _ = super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
            .await
            .unwrap();
        let result = super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
            .await
            .unwrap()
            .expect("StreamAbort must produce a result");
        assert!(matches!(
            result,
            crate::handle::MessageReadResult::StreamAbort {
                stream_id: 7,
                reason: 9
            }
        ));
    }

    #[test]
    fn direct_response_stream_ids_restart_after_wrap() {
        let _g = allocator_test_lock();
        // R-5: even partition — the max even id (u32::MAX - 1) wraps back to 2,
        // never colliding with the per-handle allocator's odd ids.
        let previous = super::NEXT_DIRECT_RESPONSE_STREAM_ID.swap(u32::MAX - 1, Ordering::SeqCst);
        assert_eq!(
            super::allocate_direct_response_stream_id().unwrap(),
            u32::MAX - 1
        );
        assert_eq!(super::allocate_direct_response_stream_id().unwrap(), 2);
        super::NEXT_DIRECT_RESPONSE_STREAM_ID.store(previous, Ordering::SeqCst);
    }

    /// R-5: direct-response stream ids occupy the even partition (disjoint from
    /// the per-handle stream allocator's odd ids), so they can never collide on
    /// `stream_id` with a handle-initiated stream on the same connection.
    #[test]
    fn qa_r5_direct_response_stream_ids_are_even() {
        let _g = allocator_test_lock();
        let previous = super::NEXT_DIRECT_RESPONSE_STREAM_ID.swap(2, Ordering::SeqCst);
        let mut ids = std::collections::HashSet::new();
        for _ in 0..10_000 {
            let id = super::allocate_direct_response_stream_id().unwrap();
            assert!(
                id != 0 && id % 2 == 0,
                "direct-response stream id must be even and nonzero, got {id}"
            );
            assert!(ids.insert(id), "direct-response stream id reused: {id}");
        }
        super::NEXT_DIRECT_RESPONSE_STREAM_ID.store(previous, Ordering::SeqCst);
    }

    /// Drives `read_message_step` until it yields a complete frame, without
    /// hard-coding how many internal state-machine steps that takes (a
    /// discard transition consumes zero bytes on the step that starts it, so
    /// callers should not assume a fixed step count per frame).
    async fn read_next_frame<S>(
        stream: &mut S,
        state: &mut super::ReadState,
        ctx: &super::ReadContext,
        streams: &mut crate::protocol::StreamingState,
    ) -> crate::Result<crate::handle::MessageReadResult>
    where
        S: tokio::io::AsyncRead + Unpin,
    {
        for _ in 0..16 {
            if let Some(result) = super::read_message_step(stream, state, ctx, streams).await? {
                return Ok(result);
            }
        }
        panic!("read_next_frame: no complete frame after 16 steps");
    }

    fn test_read_context(port: u16) -> super::ReadContext {
        super::ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: format!("127.0.0.1:{port}").parse().unwrap(),
            session_source: format!("127.0.0.1:{port}").parse().unwrap(),
            peer_id: None,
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
        }
    }

    /// End-to-end: a stream that keeps making progress runs straight through
    /// reaper ticks that -- under the old age-since-start cap -- would have
    /// killed it mid-flight, assembles byte-exact, and the connection keeps
    /// working immediately afterward (a following frame reads cleanly).
    #[tokio::test]
    async fn slow_progressing_stream_survives_reaper_ticks_and_connection_keeps_working() {
        const STRIDE: usize = crate::protocol::MIN_V5_MULTI_CHUNK_STRIDE;
        const CHUNKS: u32 = 4;
        let stream_id = 41u32;
        let total_size = STRIDE as u32 * CHUNKS;

        let (mut writer, mut reader) = tokio::io::duplex(STRIDE * 2);
        let mut ctx = test_read_context(9100);
        ctx.max_message_size = STRIDE * 2;
        let mut state = super::ReadState::new();
        let mut streams = crate::protocol::StreamingState::new();

        // A modest idle bound is enough: every chunk in this test lands
        // within microseconds of the previous one (no real sleeping), so
        // `record_v5_chunk_progress` keeps `last_activity` far inside this
        // window on every tick -- the assertion below is meaningful because
        // the old policy reaped on total age regardless of that fact, not
        // because this bound is unrealistically generous.
        let idle_timeout = std::time::Duration::from_millis(20);

        let start_header = crate::framing::try_write_stream_request_start_header(
            stream_id, 0, total_size, 7, 3, STRIDE,
        )
        .unwrap();
        writer.write_all(&start_header).await.unwrap();
        writer.write_all(&[0xA0u8; STRIDE]).await.unwrap();

        // ReadLen -> ReadStreamMeta -> ReadStreamPayload (reserve + first chunk).
        assert!(
            super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                .await
                .unwrap()
                .is_none()
        );
        let first_result = super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
            .await
            .unwrap();
        assert!(
            first_result.is_none(),
            "a 1-of-4 chunk stream is not complete"
        );

        let mut expected = Vec::new();
        expected.extend_from_slice(&[0xA0u8; STRIDE]);

        let mut final_result = None;
        for idx in 1..CHUNKS {
            // Simulate a reaper tick landing between every chunk. Real bytes
            // just landed (the previous chunk's commit and this loop's own
            // progress), so `record_v5_chunk_progress` keeps the stream out
            // of reach of even this maximally aggressive idle bound. The
            // rate window is wide enough that this test's real-time span
            // never crosses it -- it exercises the idle bound only.
            let _ =
                streams.cleanup_stale_with(idle_timeout, std::time::Duration::from_secs(3600), 1);
            assert_eq!(
                streams.active_stream_count(),
                1,
                "a stream that is still progressing must survive a reaper tick"
            );

            let payload = [0xA0u8 + idx as u8; STRIDE];
            let data_header =
                crate::framing::try_write_stream_data_header(false, stream_id, idx, STRIDE)
                    .unwrap();
            writer.write_all(&data_header).await.unwrap();
            writer.write_all(&payload).await.unwrap();
            expected.extend_from_slice(&payload);

            assert!(
                super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert!(
                super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                    .await
                    .unwrap()
                    .is_none()
            );
            final_result = super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                .await
                .unwrap();
        }

        let result = final_result.expect("the last chunk must complete the stream");
        match result {
            crate::handle::MessageReadResult::Actor {
                payload,
                actor_id,
                type_hash,
                ..
            } => {
                assert_eq!(payload.as_ref(), expected.as_slice());
                assert_eq!(actor_id, 7);
                assert_eq!(type_hash, 3);
            }
            other => panic!("expected an assembled Actor message, got {other:?}"),
        }

        // The connection must still work: a completely unrelated frame reads
        // cleanly right after.
        let abort = crate::framing::write_stream_abort_header(999, 4);
        writer.write_all(&abort).await.unwrap();
        let _ = super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
            .await
            .unwrap();
        let abort_result = super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
            .await
            .unwrap()
            .expect("a frame following a completed stream must still parse");
        assert!(matches!(
            abort_result,
            crate::handle::MessageReadResult::StreamAbort {
                stream_id: 999,
                reason: 4
            }
        ));
    }

    /// If a stream genuinely must be reaped while its chunk reservation is
    /// still live mid-read, that must discard only the one in-flight chunk,
    /// never tear the connection down. This is the exact race #151/ffebf77
    /// established the pattern for: drain the frame's remaining bytes into
    /// scratch instead of surfacing a fatal "stream vanished" error.
    ///
    /// Also covers a review finding: the reap tombstone is built from
    /// `InProgressStream::received_chunks`, which only gets a bit set on
    /// *commit* -- and a chunk that was reserved (mid-read) at the moment of
    /// the reap was never committed, so the tombstone's bitmap does not
    /// include it. Draining that chunk's remainder here is its only
    /// remaining chance to be marked received; without that, this being the
    /// stream's one and only chunk means the tombstone can never become
    /// complete and leaks forever (the peer would have to reuse this exact
    /// `stream_id` to clear it). Asserts the tombstone is gone once the
    /// discard finishes.
    #[tokio::test]
    async fn stream_reaped_mid_read_discards_the_chunk_without_a_connection_teardown() {
        let stream_id = 51u32;
        let total_size = 16u32;

        let (mut writer, mut reader) = tokio::io::duplex(4096);
        let ctx = test_read_context(9101);
        let mut state = super::ReadState::new();
        let mut streams = crate::protocol::StreamingState::new();

        let start_header = crate::framing::try_write_stream_request_start_header(
            stream_id,
            0,
            total_size,
            1,
            2,
            total_size as usize,
        )
        .unwrap();
        writer.write_all(&start_header).await.unwrap();
        // Only part of the single declared chunk arrives; the rest trickles
        // in later, after the stream has already been reaped out from under
        // the live reservation.
        writer.write_all(&[0xEEu8; 4]).await.unwrap();

        assert!(
            super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                .await
                .unwrap()
                .is_none()
        );
        // Partial read: 4 of 16 bytes land, leaving the reservation live and
        // the read state parked mid-chunk.
        assert!(
            super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(streams.active_stream_count(), 1);

        // Force the reap: any elapsed time at all exceeds a zero idle bound,
        // deterministically reaping the stream without a real sleep.
        let _ = streams.cleanup_stale_with(
            std::time::Duration::from_millis(0),
            std::time::Duration::from_secs(3600),
            1,
        );
        assert_eq!(
            streams.active_stream_count(),
            0,
            "the stream must have been reaped out from under the live reservation"
        );
        assert_eq!(
            streams.rejected_stream_count(),
            1,
            "the reap must have tombstoned the stream so its trailing bytes are a clean discard"
        );

        // The remainder of the chunk arrives, unaware the stream is gone.
        // The very next step only transitions ReadStreamPayload into the
        // discard state (it consumes zero bytes doing so), so this step
        // alone must not error and must not yet produce a frame.
        writer.write_all(&[0xEEu8; 12]).await.unwrap();
        let result = super::read_message_step(&mut reader, &mut state, &ctx, &mut streams).await;
        assert!(
            result.is_ok(),
            "a reap racing a live reservation must not be a fatal connection error: {result:?}"
        );
        assert!(result.unwrap().is_none());
        assert!(matches!(
            state,
            super::ReadState::DiscardStreamPayload { .. }
        ));

        // The discard must consume exactly the remaining bytes, restoring
        // frame sync: a following, unrelated frame still reads cleanly.
        let abort = crate::framing::write_stream_abort_header(777, 2);
        writer.write_all(&abort).await.unwrap();
        let abort_result = read_next_frame(&mut reader, &mut state, &ctx, &mut streams)
            .await
            .expect("connection must keep working after a discarded chunk");
        assert!(matches!(
            abort_result,
            crate::handle::MessageReadResult::StreamAbort {
                stream_id: 777,
                reason: 2
            }
        ));

        // The discarded chunk was this stream's only one: draining its
        // remainder must have marked it received and completed the
        // tombstone, removing it -- not left it to leak forever with no
        // more traffic ever able to clear it.
        assert_eq!(
            streams.rejected_stream_count(),
            0,
            "the tombstone for a fully-drained, single-chunk reap must not survive -- draining \
             a chunk's remainder is its only chance to be marked received, since it was already \
             reserved (not a fresh StreamData frame) before the reap happened"
        );
    }

    #[derive(Clone, Copy, Debug)]
    enum ReadMode {
        PollBlocking,
        PollNonBlocking,
        Nonblocking,
    }

    const READ_MODES: [ReadMode; 3] = [
        ReadMode::PollBlocking,
        ReadMode::PollNonBlocking,
        ReadMode::Nonblocking,
    ];

    async fn step_in_mode<S>(
        mode: ReadMode,
        stream: &mut S,
        state: &mut super::ReadState,
        ctx: &super::ReadContext,
        streams: &mut crate::protocol::StreamingState,
    ) -> crate::Result<super::ReadPollResult>
    where
        S: tokio::io::AsyncRead + Unpin,
    {
        match mode {
            ReadMode::PollBlocking => {
                super::read_message_step_poll(stream, state, ctx, streams, true).await
            }
            ReadMode::PollNonBlocking => {
                super::read_message_step_poll(stream, state, ctx, streams, false).await
            }
            ReadMode::Nonblocking => {
                super::read_message_step_nonblocking(stream, state, ctx, streams).await
            }
        }
    }

    /// Drives the parser until it errors, returning how many complete frames
    /// were parsed first. The peer side is already closed, so every read is
    /// immediately ready.
    async fn drain_until_error<S>(
        mode: ReadMode,
        stream: &mut S,
        state: &mut super::ReadState,
        ctx: &super::ReadContext,
        streams: &mut crate::protocol::StreamingState,
    ) -> (usize, crate::GossipError)
    where
        S: tokio::io::AsyncRead + Unpin,
    {
        let mut frames = 0;
        for _ in 0..64 {
            match step_in_mode(mode, stream, state, ctx, streams).await {
                Ok(step) => frames += usize::from(step.result.is_some()),
                Err(error) => return (frames, error),
            }
        }
        panic!("parser never reported the closed stream ({mode:?})");
    }

    async fn closed_after(bytes: &[u8]) -> tokio::io::DuplexStream {
        let (mut writer, reader) = tokio::io::duplex(8192);
        writer.write_all(bytes).await.unwrap();
        drop(writer);
        reader
    }

    #[tokio::test]
    async fn fragmented_actor_frame_resumes_after_cancelled_reads_in_every_mode() {
        for mode in READ_MODES {
            let (mut peer, mut reader) = tokio::io::duplex(8192);
            let ctx = test_read_context(9209);
            let mut state = super::ReadState::new();
            let mut streams = crate::protocol::StreamingState::new();
            let mut frame = crate::framing::write_actor_ask_header(19, 23, 29, 4).to_vec();
            frame.extend_from_slice(b"data");
            let mut completed = 0;
            for byte in frame {
                // Cancel a genuinely waiting read at every fragment boundary.
                let mut waiting = Box::pin(super::read_message_step_poll(
                    &mut reader,
                    &mut state,
                    &ctx,
                    &mut streams,
                    true,
                ));
                assert!(futures::poll!(waiting.as_mut()).is_pending());
                drop(waiting);
                if !matches!(mode, ReadMode::PollBlocking) {
                    let idle = tokio::time::timeout(
                        std::time::Duration::from_secs(1),
                        step_in_mode(mode, &mut reader, &mut state, &ctx, &mut streams),
                    )
                    .await
                    .expect("busy nonblocking reader must not wait")
                    .unwrap();
                    assert!(!idle.progressed && idle.result.is_none());
                }
                peer.write_all(&[byte]).await.unwrap();
                let step = step_in_mode(mode, &mut reader, &mut state, &ctx, &mut streams)
                    .await
                    .unwrap();
                assert!(step.progressed);
                if let Some(result) = step.result {
                    match result {
                        crate::handle::MessageReadResult::Actor {
                            correlation_id,
                            actor_id,
                            type_hash,
                            payload,
                            ..
                        } => {
                            assert_eq!((correlation_id, actor_id, type_hash), (19, 23, 29));
                            assert_eq!(payload.as_ref(), b"data");
                            completed += 1;
                        }
                        other => panic!("unexpected parsed frame: {other:?}"),
                    }
                }
            }
            assert_eq!(completed, 1);
        }
    }

    fn assert_truncation(error: &crate::GossipError, what: &str) {
        assert!(
            !super::is_orderly_peer_close(error),
            "EOF during {what} must stay a diagnosable truncation, got {error:?}"
        );
        assert!(
            matches!(error, crate::GossipError::Network(io) if io.kind() == std::io::ErrorKind::UnexpectedEof),
            "EOF during {what} must remain UnexpectedEof, got {error:?}"
        );
    }

    #[tokio::test]
    async fn framed_reads_expose_initialized_storage_in_every_mode() {
        let frame = crate::framing::write_stream_abort_header(7, 9);
        for mode in READ_MODES {
            let ctx = test_read_context(9199);
            for bytes in [frame.to_vec(), frame[..frame.len() - 1].to_vec()] {
                let complete = bytes.len() == frame.len();
                let mut reader = crate::aligned::InitializedReadProbe::new(bytes);
                let (frames, error) = drain_until_error(
                    mode,
                    &mut reader,
                    &mut super::ReadState::new(),
                    &ctx,
                    &mut crate::protocol::StreamingState::new(),
                )
                .await;
                assert_eq!(frames, usize::from(complete));
                if complete {
                    assert!(super::is_orderly_peer_close(&error));
                } else {
                    assert_truncation(&error, "body");
                }
            }
        }
    }

    #[tokio::test]
    async fn eof_between_frames_is_an_orderly_peer_close_in_every_read_mode() {
        let frame = crate::framing::write_stream_abort_header(7, 9);
        for mode in READ_MODES {
            let mut reader = closed_after(&frame).await;
            let ctx = test_read_context(9200);
            let (frames, error) = drain_until_error(
                mode,
                &mut reader,
                &mut super::ReadState::new(),
                &ctx,
                &mut crate::protocol::StreamingState::new(),
            )
            .await;
            assert_eq!(
                frames, 1,
                "the complete frame is delivered first ({mode:?})"
            );
            assert!(
                super::is_orderly_peer_close(&error),
                "EOF with zero prefix bytes consumed is an orderly close ({mode:?}): {error:?}"
            );
            assert!(
                matches!(&error, crate::GossipError::Network(io) if io.kind() == std::io::ErrorKind::UnexpectedEof),
                "orderly close keeps the EOF kind for existing callers ({mode:?})"
            );
        }
    }

    #[tokio::test]
    async fn eof_with_no_bytes_at_all_is_an_orderly_peer_close() {
        for mode in READ_MODES {
            let mut reader = closed_after(&[]).await;
            let (frames, error) = drain_until_error(
                mode,
                &mut reader,
                &mut super::ReadState::new(),
                &test_read_context(9201),
                &mut crate::protocol::StreamingState::new(),
            )
            .await;
            assert_eq!(frames, 0);
            assert!(super::is_orderly_peer_close(&error), "{mode:?}: {error:?}");
        }
    }

    #[tokio::test]
    async fn eof_after_partial_length_prefix_is_truncation_in_every_read_mode() {
        let frame = crate::framing::write_stream_abort_header(7, 9);
        for mode in READ_MODES {
            let mut reader = closed_after(&frame[..2]).await;
            let (_, error) = drain_until_error(
                mode,
                &mut reader,
                &mut super::ReadState::new(),
                &test_read_context(9202),
                &mut crate::protocol::StreamingState::new(),
            )
            .await;
            assert_truncation(&error, &format!("the length prefix ({mode:?})"));
        }
    }

    #[tokio::test]
    async fn eof_after_partial_frame_body_is_truncation_in_every_read_mode() {
        let frame = crate::framing::write_stream_abort_header(7, 9);
        assert!(frame.len() > crate::framing::LENGTH_PREFIX_LEN);
        for mode in READ_MODES {
            let mut reader = closed_after(&frame[..frame.len() - 1]).await;
            let (frames, error) = drain_until_error(
                mode,
                &mut reader,
                &mut super::ReadState::new(),
                &test_read_context(9203),
                &mut crate::protocol::StreamingState::new(),
            )
            .await;
            assert_eq!(frames, 0);
            assert_truncation(&error, &format!("the frame body ({mode:?})"));
        }
    }

    #[tokio::test]
    async fn eof_during_stream_metadata_is_truncation_in_every_read_mode() {
        let header =
            crate::framing::try_write_stream_request_start_header(41, 0, 8, 7, 3, 8).unwrap();
        for mode in READ_MODES {
            let mut reader = closed_after(&header[..header.len() - 1]).await;
            let (_, error) = drain_until_error(
                mode,
                &mut reader,
                &mut super::ReadState::new(),
                &test_read_context(9204),
                &mut crate::protocol::StreamingState::new(),
            )
            .await;
            assert_truncation(&error, &format!("stream metadata ({mode:?})"));
        }
    }

    #[tokio::test]
    async fn eof_during_stream_payload_is_truncation_in_every_read_mode() {
        let header =
            crate::framing::try_write_stream_request_start_header(41, 0, 8, 7, 3, 8).unwrap();
        for mode in READ_MODES {
            let mut bytes = header.to_vec();
            bytes.extend_from_slice(&[0xAB; 3]);
            let mut reader = closed_after(&bytes).await;
            let (_, error) = drain_until_error(
                mode,
                &mut reader,
                &mut super::ReadState::new(),
                &test_read_context(9205),
                &mut crate::protocol::StreamingState::new(),
            )
            .await;
            assert_truncation(&error, &format!("stream payload ({mode:?})"));
        }
    }

    #[tokio::test]
    async fn eof_while_discarding_rejected_stream_payload_is_truncation() {
        let ctx = test_read_context(9206);
        let mut state = super::ReadState::new();
        let mut streams = crate::protocol::StreamingState::new();
        let (mut writer, mut reader) = tokio::io::duplex(4096);
        let header =
            crate::framing::try_write_stream_request_start_header(51, 0, 16, 1, 2, 16).unwrap();
        writer.write_all(&header).await.unwrap();
        writer.write_all(&[0xEE; 4]).await.unwrap();
        for _ in 0..3 {
            assert!(
                super::read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        let _ = streams.cleanup_stale_with(
            std::time::Duration::from_millis(0),
            std::time::Duration::from_secs(3600),
            1,
        );
        writer.write_all(&[0xEE; 4]).await.unwrap();
        drop(writer);
        let (_, error) = drain_until_error(
            ReadMode::PollBlocking,
            &mut reader,
            &mut state,
            &ctx,
            &mut streams,
        )
        .await;
        assert!(matches!(
            state,
            super::ReadState::DiscardStreamPayload { .. }
        ));
        assert_truncation(&error, "the discard of a rejected stream payload");
    }
}

/// Marker payload of the `io::Error` produced when the peer's orderly close
/// (a TLS `close_notify`, surfaced by the stream as `Ok(0)`) is observed
/// exactly between frames. Truncation at any other point keeps a plain
/// `UnexpectedEof`, so callers can tell an expected close from a failure with
/// [`is_orderly_peer_close`].
#[derive(Debug)]
pub(crate) struct OrderlyPeerClose;

impl std::fmt::Display for OrderlyPeerClose {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("peer closed the connection between frames")
    }
}

impl std::error::Error for OrderlyPeerClose {}

/// True only for the between-frames orderly close (see [`OrderlyPeerClose`]).
pub(crate) fn is_orderly_peer_close(error: &GossipError) -> bool {
    matches!(
        error,
        GossipError::Network(io)
            if io.get_ref().is_some_and(|inner| inner.is::<OrderlyPeerClose>())
    )
}

/// EOF seen while waiting for a frame's length prefix. Only zero consumed
/// prefix bytes is an orderly close; a partial prefix is a truncated frame.
pub(crate) fn eof_in_length_prefix(prefix_bytes_read: usize) -> GossipError {
    if prefix_bytes_read == 0 {
        GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            OrderlyPeerClose,
        ))
    } else {
        GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "connection closed",
        ))
    }
}

/// Initial receive buffer cap for large non-stream frames (`C-06c`).
/// Frames up to 64 KiB allocate their exact pooled buffer immediately;
/// larger frames start at 64 KiB and grow incrementally as socket bytes
/// actually arrive, defeating 4-byte-header allocation amplification.
const INCREMENTAL_READ_INITIAL_CAP: usize = 64 * 1024;

struct IncrementalAlignedBuffer {
    buffer: crate::aligned::AlignedBuffer,
    pool: Arc<crate::AlignedBytesPool>,
}

impl Drop for IncrementalAlignedBuffer {
    fn drop(&mut self) {
        if self.buffer.capacity() > 0 {
            let buffer = std::mem::take(&mut self.buffer);
            self.pool.return_buffer(buffer);
        }
    }
}

enum ReadBodyBuffer {
    Direct(crate::PooledAlignedBuffer),
    Incremental(IncrementalAlignedBuffer),
}

impl ReadBodyBuffer {
    fn new(total_len: usize, pool: Arc<crate::AlignedBytesPool>) -> Self {
        if total_len <= INCREMENTAL_READ_INITIAL_CAP {
            Self::Direct(crate::PooledAlignedBuffer::with_len(total_len, pool))
        } else {
            let initial_len = INCREMENTAL_READ_INITIAL_CAP.min(total_len);
            let mut buffer = pool.get_buffer(initial_len);
            if buffer.len() != initial_len {
                buffer.resize(initial_len, 0);
            }
            Self::Incremental(IncrementalAlignedBuffer { buffer, pool })
        }
    }

    fn ensure_len_for_read(&mut self, offset: usize, total_len: usize) {
        if let Self::Incremental(inc) = self
            && offset >= inc.buffer.len()
            && inc.buffer.len() < total_len
        {
            let doubled = inc
                .buffer
                .len()
                .saturating_mul(2)
                .max(INCREMENTAL_READ_INITIAL_CAP);
            let next_len = doubled
                .min(total_len)
                .max(offset.saturating_add(1).min(total_len));
            inc.buffer.resize(next_len, 0);
        }
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        match self {
            Self::Direct(buf) => buf.as_mut_slice(),
            Self::Incremental(inc) => inc.buffer.as_mut_slice(),
        }
    }

    fn into_pooled(self) -> crate::PooledAlignedBuffer {
        match self {
            Self::Direct(buf) => buf,
            Self::Incremental(inc) => {
                let pooled =
                    crate::PooledAlignedBuffer::from_slice(inc.buffer.as_ref(), inc.pool.clone());
                drop(inc);
                pooled
            }
        }
    }
}

impl AsRef<[u8]> for ReadBodyBuffer {
    fn as_ref(&self) -> &[u8] {
        match self {
            Self::Direct(buf) => buf.as_ref(),
            Self::Incremental(inc) => inc.buffer.as_ref(),
        }
    }
}

enum ReadState {
    ReadLen {
        buf: [u8; crate::framing::LENGTH_PREFIX_LEN],
        read: usize,
    },
    ReadBody {
        msg_len: usize,
        buffer: ReadBodyBuffer,
        read: usize,
    },
    /// V5 stream metadata is read into a small fixed stack buffer before a
    /// final assembly range is reserved. This avoids a temporary chunk-sized
    /// frame allocation.
    ReadStreamMeta {
        kind: crate::framing::WireKind,
        body_len: usize,
        meta: [u8; crate::framing::STREAM_REQUEST_START_HEADER_LEN],
        meta_len: usize,
        read: usize,
    },
    /// The TLS reader writes directly into the reservation held by
    /// `StreamingState`; the bitmap is committed only at frame completion.
    ReadStreamPayload {
        reservation: crate::protocol::StreamChunkReservation,
        read: usize,
    },
    /// Payload of a stream rejected for bounded resource pressure, or the
    /// unread tail of a chunk whose owning stream was reaped mid-read.
    /// Consume it into a fixed scratch buffer to keep framing aligned
    /// without allocating.
    DiscardStreamPayload {
        remaining: usize,
        scratch: Box<[u8; 8192]>,
        /// `(stream_id, chunk_index)` to mark received, once `remaining`
        /// reaches zero, on the tombstone this discard's bytes belong to --
        /// see `discard_remainder_of_reservation`. `None` for a
        /// resource-pressure-rejected `StreamStart`'s inline first chunk,
        /// whose tombstone already accounted for it at construction (see
        /// `RejectedStreamTombstone::rejected`).
        on_complete_mark_received: Option<(u64, usize)>,
    },
}

// Direct responses are emitted by the IO owner rather than a public
// `LockFreeStreamHandle` method. R-5: request and response streams share one
// reassembly map keyed by `stream_id` alone (no direction bit), so this
// counter takes the EVEN partition (2, 4, 6, ...) — disjoint from each
// per-handle `LockFreeStreamHandle` allocator's ODD ids — and a direct
// streaming response can never collide with a handle-initiated stream on the
// same connection (a collision keys two live streams to one id and tears the
// connection down as a duplicate start). Reserve zero; wrap the max even id
// back to 2 instead of poisoning every connection.
static NEXT_DIRECT_RESPONSE_STREAM_ID: AtomicU32 = AtomicU32::new(2);

fn allocate_direct_response_stream_id() -> Result<u32> {
    loop {
        let id = NEXT_DIRECT_RESPONSE_STREAM_ID.load(Ordering::Relaxed);
        // Even partition (R-5): step 2, wrapping the max even id (u32::MAX - 1)
        // back to 2. `id` is always even and nonzero, so the odd half stays free
        // for the per-handle stream allocator.
        let next = if id >= u32::MAX - 1 { 2 } else { id + 2 };
        if NEXT_DIRECT_RESPONSE_STREAM_ID
            .compare_exchange_weak(id, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return Ok(id);
        }
    }
}

fn stream_meta_len(kind: crate::framing::WireKind) -> Option<usize> {
    match kind {
        crate::framing::WireKind::StreamStart => {
            Some(crate::framing::STREAM_REQUEST_START_HEADER_LEN)
        }
        crate::framing::WireKind::StreamResponseStart => {
            Some(crate::framing::STREAM_RESPONSE_START_HEADER_LEN)
        }
        crate::framing::WireKind::StreamData | crate::framing::WireKind::StreamResponseData => {
            Some(crate::framing::STREAM_DATA_HEADER_LEN)
        }
        _ => None,
    }
}

fn completed_v5_stream_result(
    completed: crate::protocol::CompletedV5Stream,
) -> crate::handle::MessageReadResult {
    if completed.is_response {
        crate::handle::MessageReadResult::Response {
            correlation_id: completed.correlation_id,
            payload: completed.payload,
        }
    } else {
        crate::handle::MessageReadResult::Actor {
            msg_type: if completed.correlation_id == 0 {
                crate::MessageType::ActorTell as u8
            } else {
                crate::MessageType::ActorAsk as u8
            },
            correlation_id: completed.correlation_id,
            actor_id: completed.actor_id,
            type_hash: completed.type_hash,
            request_id: None,
            schema_hash: None,
            payload: completed.payload,
        }
    }
}

fn reserve_v5_stream_payload(
    kind: crate::framing::WireKind,
    body_len: usize,
    meta: &[u8],
    streaming_state: &mut crate::protocol::StreamingState,
    pool: Arc<crate::AlignedBytesPool>,
    max_message_size: usize,
) -> Result<Option<crate::protocol::StreamChunkReservation>> {
    let meta_len = stream_meta_len(kind).expect("stream kind has metadata");
    let payload_len = body_len.checked_sub(meta_len).ok_or_else(|| {
        GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "truncated V5 stream metadata",
        ))
    })?;
    match kind {
        crate::framing::WireKind::StreamStart => {
            let stream_id = u32::from_be_bytes(meta[..4].try_into().unwrap()) as u64;
            let correlation_id = u32::from_be_bytes(meta[4..8].try_into().unwrap());
            let total_size = u32::from_be_bytes(meta[8..12].try_into().unwrap()) as u64;
            let actor_id = u64::from_be_bytes(meta[12..20].try_into().unwrap());
            let type_hash = u32::from_be_bytes(meta[20..24].try_into().unwrap());
            streaming_state.begin_v5_stream_or_discard_with_max_message_size(
                crate::StreamHeader {
                    stream_id,
                    total_size,
                    chunk_size: payload_len as u32,
                    chunk_index: 0,
                    type_hash,
                    actor_id,
                },
                correlation_id,
                pool,
                false,
                payload_len,
                max_message_size,
            )
        }
        crate::framing::WireKind::StreamResponseStart => {
            let stream_id = u32::from_be_bytes(meta[..4].try_into().unwrap()) as u64;
            let correlation_id = u32::from_be_bytes(meta[4..8].try_into().unwrap());
            let total_size = u32::from_be_bytes(meta[8..12].try_into().unwrap()) as u64;
            streaming_state.begin_v5_stream_or_discard_with_max_message_size(
                crate::StreamHeader {
                    stream_id,
                    total_size,
                    chunk_size: payload_len as u32,
                    chunk_index: 0,
                    type_hash: 0,
                    actor_id: 0,
                },
                correlation_id,
                pool,
                true,
                payload_len,
                max_message_size,
            )
        }
        crate::framing::WireKind::StreamData | crate::framing::WireKind::StreamResponseData => {
            let stream_id = u32::from_be_bytes(meta[..4].try_into().unwrap()) as u64;
            let chunk_index = u32::from_be_bytes(meta[4..8].try_into().unwrap());
            streaming_state.reserve_v5_chunk_or_discard(stream_id, chunk_index, payload_len)
        }
        _ => unreachable!("non-stream kind passed to direct stream reservation"),
    }
}

fn stream_payload_state(
    reservation: Option<crate::protocol::StreamChunkReservation>,
    body_len: usize,
    meta_len: usize,
) -> ReadState {
    match reservation {
        Some(reservation) if reservation.is_empty() => ReadState::new(),
        Some(reservation) => ReadState::ReadStreamPayload {
            reservation,
            read: 0,
        },
        None => ReadState::DiscardStreamPayload {
            remaining: body_len - meta_len,
            scratch: Box::new([0; 8192]),
            on_complete_mark_received: None,
        },
    }
}

/// Builds the state to drain the unread remainder of a chunk whose owning
/// stream was reaped while its reservation was still live (see
/// `crate::protocol::is_stream_reaped_error`). The stream's backing buffer
/// is already gone once reaped, so the remaining bytes are read into scratch
/// and thrown away, exactly like a resource-pressure rejection -- this keeps
/// the connection's framing intact without resurrecting or writing into
/// freed stream state.
fn discard_remainder_of_reservation(
    reservation: crate::protocol::StreamChunkReservation,
    read: usize,
) -> ReadState {
    ReadState::DiscardStreamPayload {
        remaining: reservation.len() - read,
        scratch: Box::new([0; 8192]),
        // This chunk was already reserved (and partially read) against the
        // stream's own buffer before the reap tombstoned it -- unlike a
        // fresh StreamData frame for an already-tombstoned id, nothing else
        // will ever mark it received. Draining these bytes is this chunk's
        // only remaining opportunity to do so.
        on_complete_mark_received: Some((reservation.stream_id(), reservation.chunk_index())),
    }
}

/// Marks a `DiscardStreamPayload`'s carried `(stream_id, chunk_index)` as
/// received, if it has one, once its bytes have been fully drained off the
/// wire (including the case where it was already fully drained on entry --
/// see the two call sites below). A no-op for a discard that never carried
/// one (a resource-pressure-rejected `StreamStart`'s inline first chunk,
/// already accounted for at tombstone construction).
fn finish_discarding_reservation(
    streaming_state: &mut crate::protocol::StreamingState,
    on_complete_mark_received: Option<(u64, usize)>,
) {
    if let Some((stream_id, chunk_index)) = on_complete_mark_received {
        streaming_state.mark_reap_discarded_chunk_received(stream_id, chunk_index);
    }
}

#[inline]
fn reject_zero_length_frame() -> GossipError {
    GossipError::Network(std::io::Error::new(
        std::io::ErrorKind::InvalidData,
        "zero-length frame is invalid",
    ))
}

impl ReadState {
    fn new() -> Self {
        Self::ReadLen {
            buf: [0u8; crate::framing::LENGTH_PREFIX_LEN],
            read: 0,
        }
    }
}

#[cfg(test)]
async fn read_message_step<S>(
    stream: &mut S,
    state: &mut ReadState,
    ctx: &ReadContext,
    streaming_state: &mut crate::protocol::StreamingState,
) -> Result<Option<crate::handle::MessageReadResult>>
where
    S: AsyncRead + Unpin,
{
    // Tests drive the production poll path; this wrapper only adapts the
    // result type so existing regressions keep their assertions.
    let poll = read_message_step_poll(stream, state, ctx, streaming_state, true).await?;
    Ok(poll.result)
}

struct ReadPollResult {
    result: Option<crate::handle::MessageReadResult>,
    progressed: bool,
}

fn poll_read_once<S>(stream: &mut S, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<Result<usize>>
where
    S: AsyncRead + Unpin,
{
    let mut read_buf = ReadBuf::new(buf);
    match Pin::new(stream).poll_read(cx, &mut read_buf) {
        Poll::Pending => Poll::Pending,
        Poll::Ready(Ok(())) => Poll::Ready(Ok(read_buf.filled().len())),
        Poll::Ready(Err(e)) => Poll::Ready(Err(GossipError::Network(e))),
    }
}

fn poll_read_message_step<S>(
    stream: &mut S,
    state: &mut ReadState,
    ctx: &ReadContext,
    streaming_state: &mut crate::protocol::StreamingState,
    block_on_pending: bool,
    cx: &mut Context<'_>,
) -> Poll<Result<ReadPollResult>>
where
    S: AsyncRead + Unpin,
{
    match state {
        ReadState::ReadLen { buf, read } => {
            let target = &mut buf[*read..];
            if target.is_empty() {
                return Poll::Ready(Ok(ReadPollResult {
                    result: None,
                    progressed: false,
                }));
            }
            match poll_read_once(stream, cx, target) {
                Poll::Pending => {
                    if block_on_pending {
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok(ReadPollResult {
                            result: None,
                            progressed: false,
                        }))
                    }
                }
                Poll::Ready(Ok(0)) => Poll::Ready(Err(eof_in_length_prefix(*read))),
                Poll::Ready(Ok(n)) => {
                    *read += n;
                    if *read < crate::framing::LENGTH_PREFIX_LEN {
                        return Poll::Ready(Ok(ReadPollResult {
                            result: None,
                            progressed: true,
                        }));
                    }

                    let control = crate::framing::decode_control(*buf).ok_or_else(|| {
                        crate::GossipError::Network(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "unknown V5 wire kind",
                        ))
                    })?;
                    let msg_len = control.body_len;
                    // `RawTell` is the only kind whose body is entirely caller
                    // bytes (no structured header), so an empty body is a
                    // legitimate zero-byte tell. Every other kind carries at
                    // least a fixed header, so a zero-length body is invalid.
                    if msg_len == 0 && control.kind != crate::framing::WireKind::RawTell {
                        return Poll::Ready(Err(reject_zero_length_frame()));
                    }
                    if msg_len > ctx.max_message_size {
                        return Poll::Ready(Err(GossipError::MessageTooLarge {
                            size: msg_len,
                            max: ctx.max_message_size,
                        }));
                    }

                    if let Some(meta_len) = stream_meta_len(control.kind) {
                        if msg_len < meta_len {
                            return Poll::Ready(Err(GossipError::Network(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "truncated V5 stream metadata",
                            ))));
                        }
                        *state = ReadState::ReadStreamMeta {
                            kind: control.kind,
                            body_len: msg_len,
                            meta: [0; crate::framing::STREAM_REQUEST_START_HEADER_LEN],
                            meta_len,
                            read: 0,
                        };
                        return Poll::Ready(Ok(ReadPollResult {
                            result: None,
                            progressed: true,
                        }));
                    }
                    let total_len = msg_len + crate::framing::LENGTH_PREFIX_LEN;
                    let mut buffer = ReadBodyBuffer::new(total_len, ctx.aligned_pool.clone());
                    buffer.as_mut_slice()[..crate::framing::LENGTH_PREFIX_LEN].copy_from_slice(buf);

                    if msg_len == 0 {
                        // Zero-byte `RawTell`: the frame is just the control
                        // word, so there is no body to read.
                        *state = ReadState::new();
                        let result = crate::handle::parse_message_from_pooled_buffer_with_routes(
                            buffer.into_pooled(),
                            0,
                            Some(&ctx.inbound_routes),
                        )?;
                        return Poll::Ready(Ok(ReadPollResult {
                            result: Some(result),
                            progressed: true,
                        }));
                    }

                    *state = ReadState::ReadBody {
                        msg_len,
                        buffer,
                        read: 0,
                    };
                    Poll::Ready(Ok(ReadPollResult {
                        result: None,
                        progressed: true,
                    }))
                }
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            }
        }
        ReadState::ReadBody {
            msg_len,
            buffer,
            read,
        } => {
            let offset = crate::framing::LENGTH_PREFIX_LEN + *read;
            let end = crate::framing::LENGTH_PREFIX_LEN + *msg_len;
            buffer.ensure_len_for_read(offset, end);
            let cur_end = end.min(buffer.as_ref().len());
            let target = &mut buffer.as_mut_slice()[offset..cur_end];
            if target.is_empty() {
                return Poll::Ready(Ok(ReadPollResult {
                    result: None,
                    progressed: false,
                }));
            }
            match poll_read_once(stream, cx, target) {
                Poll::Pending => {
                    if block_on_pending {
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok(ReadPollResult {
                            result: None,
                            progressed: false,
                        }))
                    }
                }
                Poll::Ready(Ok(0)) => Poll::Ready(Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "connection closed",
                )))),
                Poll::Ready(Ok(n)) => {
                    *read += n;
                    if *read < *msg_len {
                        return Poll::Ready(Ok(ReadPollResult {
                            result: None,
                            progressed: true,
                        }));
                    }

                    let (msg_len, buffer) = match std::mem::replace(state, ReadState::new()) {
                        ReadState::ReadBody {
                            msg_len, buffer, ..
                        } => (msg_len, buffer),
                        _ => unreachable!("read state must be ReadBody when complete"),
                    };

                    let result = crate::handle::parse_message_from_pooled_buffer_with_routes(
                        buffer.into_pooled(),
                        msg_len,
                        Some(&ctx.inbound_routes),
                    )?;
                    Poll::Ready(Ok(ReadPollResult {
                        result: Some(result),
                        progressed: true,
                    }))
                }
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            }
        }
        ReadState::ReadStreamMeta {
            kind,
            body_len,
            meta,
            meta_len,
            read,
        } => match poll_read_once(stream, cx, &mut meta[*read..*meta_len]) {
            Poll::Pending if block_on_pending => Poll::Pending,
            Poll::Pending => Poll::Ready(Ok(ReadPollResult {
                result: None,
                progressed: false,
            })),
            Poll::Ready(Ok(0)) => Poll::Ready(Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "connection closed during V5 stream metadata",
            )))),
            Poll::Ready(Ok(n)) => {
                *read += n;
                if *read < *meta_len {
                    return Poll::Ready(Ok(ReadPollResult {
                        result: None,
                        progressed: true,
                    }));
                }
                let reservation = reserve_v5_stream_payload(
                    *kind,
                    *body_len,
                    &meta[..*meta_len],
                    streaming_state,
                    ctx.aligned_pool.clone(),
                    ctx.max_message_size,
                )?;
                *state = stream_payload_state(reservation, *body_len, *meta_len);
                Poll::Ready(Ok(ReadPollResult {
                    result: None,
                    progressed: true,
                }))
            }
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
        },
        ReadState::ReadStreamPayload { reservation, read } => {
            let target = match streaming_state.v5_chunk_target(*reservation, *read) {
                Ok(target) => target,
                Err(e) if crate::protocol::is_stream_reaped_error(&e) => {
                    *state = discard_remainder_of_reservation(*reservation, *read);
                    return Poll::Ready(Ok(ReadPollResult {
                        result: None,
                        progressed: true,
                    }));
                }
                Err(e) => return Poll::Ready(Err(e)),
            };
            match poll_read_once(stream, cx, target) {
                Poll::Pending if block_on_pending => Poll::Pending,
                Poll::Pending => Poll::Ready(Ok(ReadPollResult {
                    result: None,
                    progressed: false,
                })),
                Poll::Ready(Ok(0)) => Poll::Ready(Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "connection closed during V5 stream payload",
                )))),
                Poll::Ready(Ok(n)) => {
                    *read += n;
                    streaming_state.record_v5_chunk_progress(*reservation, n);
                    if *read < reservation.len() {
                        return Poll::Ready(Ok(ReadPollResult {
                            result: None,
                            progressed: true,
                        }));
                    }
                    let reservation = match std::mem::replace(state, ReadState::new()) {
                        ReadState::ReadStreamPayload { reservation, .. } => reservation,
                        _ => unreachable!(),
                    };
                    let result = streaming_state
                        .commit_v5_chunk(reservation)?
                        .map(completed_v5_stream_result);
                    Poll::Ready(Ok(ReadPollResult {
                        result,
                        progressed: true,
                    }))
                }
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            }
        }
        ReadState::DiscardStreamPayload {
            remaining,
            scratch,
            on_complete_mark_received,
        } => {
            let read_len = (*remaining).min(scratch.len());
            if read_len == 0 {
                finish_discarding_reservation(streaming_state, *on_complete_mark_received);
                *state = ReadState::new();
                return Poll::Ready(Ok(ReadPollResult {
                    result: None,
                    progressed: true,
                }));
            }
            match poll_read_once(stream, cx, &mut scratch[..read_len]) {
                Poll::Pending if block_on_pending => Poll::Pending,
                Poll::Pending => Poll::Ready(Ok(ReadPollResult {
                    result: None,
                    progressed: false,
                })),
                Poll::Ready(Ok(0)) => Poll::Ready(Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "connection closed while discarding rejected stream payload",
                )))),
                Poll::Ready(Ok(n)) => {
                    *remaining -= n;
                    if *remaining == 0 {
                        finish_discarding_reservation(streaming_state, *on_complete_mark_received);
                        *state = ReadState::new();
                    }
                    Poll::Ready(Ok(ReadPollResult {
                        result: None,
                        progressed: true,
                    }))
                }
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            }
        }
    }
}

async fn read_message_step_poll<S>(
    stream: &mut S,
    state: &mut ReadState,
    ctx: &ReadContext,
    streaming_state: &mut crate::protocol::StreamingState,
    block_on_pending: bool,
) -> Result<ReadPollResult>
where
    S: AsyncRead + Unpin,
{
    futures::future::poll_fn(|cx| {
        poll_read_message_step(stream, state, ctx, streaming_state, block_on_pending, cx)
    })
    .await
}

/// Non-blocking variant of `read_message_step_poll`.
///
/// This is used in the IO task "did_work" batch path to avoid a subtle deadlock:
/// awaiting a `poll_read` future will park the entire IO task until the socket is readable,
/// which prevents draining the write queue for newly enqueued asks/tells.
///
/// Semantics: if the socket is not currently readable, returns `progressed=false` immediately.
async fn read_message_step_nonblocking<S>(
    stream: &mut S,
    state: &mut ReadState,
    ctx: &ReadContext,
    streaming_state: &mut crate::protocol::StreamingState,
) -> Result<ReadPollResult>
where
    S: AsyncRead + Unpin,
{
    read_message_step_poll(stream, state, ctx, streaming_state, false).await
}

async fn write_header_payload_vectored<S>(
    stream: &mut S,
    bytes_written_counter: &Arc<AtomicUsize>,
    bytes_since_flush: &mut usize,
    header: &[u8],
    payload: &[u8],
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    if payload.is_empty() {
        stream
            .write_all(header)
            .await
            .map_err(GossipError::Network)?;
        bytes_written_counter.fetch_add(header.len(), Ordering::Relaxed);
        *bytes_since_flush += header.len();
        return Ok(());
    }

    let slices = [
        std::io::IoSlice::new(header),
        std::io::IoSlice::new(payload),
    ];
    match stream.write_vectored(&slices).await {
        Ok(n) if n == header.len() + payload.len() => {
            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
            *bytes_since_flush += n;
            Ok(())
        }
        Ok(n) => {
            bytes_written_counter.fetch_add(n, Ordering::Relaxed);
            *bytes_since_flush += n;
            if n < header.len() {
                stream
                    .write_all(&header[n..])
                    .await
                    .map_err(GossipError::Network)?;
                bytes_written_counter.fetch_add(header.len() - n, Ordering::Relaxed);
                *bytes_since_flush += header.len() - n;
                if !payload.is_empty() {
                    stream
                        .write_all(payload)
                        .await
                        .map_err(GossipError::Network)?;
                    bytes_written_counter.fetch_add(payload.len(), Ordering::Relaxed);
                    *bytes_since_flush += payload.len();
                }
            } else {
                let payload_offset = n - header.len();
                if payload_offset < payload.len() {
                    stream
                        .write_all(&payload[payload_offset..])
                        .await
                        .map_err(GossipError::Network)?;
                    bytes_written_counter
                        .fetch_add(payload.len() - payload_offset, Ordering::Relaxed);
                    *bytes_since_flush += payload.len() - payload_offset;
                }
            }
            Ok(())
        }
        Err(e) => Err(GossipError::Network(e)),
    }
}

/// Writes an actor-generated response directly to the socket.
///
/// Production inline replies are parked through `ResponseBatch` (bytes) or
/// `park_pooled_inline_response` (pooled) so the read loop can keep making
/// progress. This helper remains the size-gate for a raw direct write and is
/// exercised by tests; it must still refuse an oversize frame rather than
/// emit a header that disagrees with the body.
#[cfg_attr(not(test), allow(dead_code))]
async fn write_actor_response_direct<S>(
    stream: &mut S,
    bytes_written_counter: &Arc<AtomicUsize>,
    bytes_since_flush: &mut usize,
    correlation_id: u32,
    response: crate::registry::ActorResponse,
    max_message_size: usize,
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    match response {
        crate::registry::ActorResponse::Bytes(bytes) => {
            crate::framing::reject_oversize_for_inline_send(
                crate::framing::ASK_RESPONSE_HEADER_LEN,
                bytes.len(),
                max_message_size,
            )?;
            let header = crate::framing::try_write_ask_response_header(
                crate::MessageType::Response,
                correlation_id,
                bytes.len(),
            )?;
            write_header_payload_vectored(
                stream,
                bytes_written_counter,
                bytes_since_flush,
                &header,
                &bytes,
            )
            .await?;
        }
        crate::registry::ActorResponse::Aligned(bytes) => {
            crate::framing::reject_oversize_for_inline_send(
                crate::framing::ASK_RESPONSE_HEADER_LEN,
                bytes.len(),
                max_message_size,
            )?;
            let header = crate::framing::try_write_ask_response_header(
                crate::MessageType::Response,
                correlation_id,
                bytes.len(),
            )?;
            write_header_payload_vectored(
                stream,
                bytes_written_counter,
                bytes_since_flush,
                &header,
                bytes.as_ref(),
            )
            .await?;
        }
        crate::registry::ActorResponse::Pooled {
            payload,
            prefix,
            payload_len,
        } => {
            // `payload_len` is caller-supplied and, unlike the `Bytes`/
            // `Aligned` arms above (where the header is built from the same
            // value that is written), never independently verified against
            // what this arm actually writes: `prefix` (when `Some`, always
            // the full 16-byte array) plus `payload.remaining()`. This path
            // writes straight to the socket -- it does not go through
            // `WritePayload`, so it never inherited the declared-vs-actual
            // check `reject_oversize_write_payload` enforces for every
            // `WritePayload` variant. A caller-declared `payload_len` that
            // disagrees with the real total would build a header promising
            // one body length while this arm writes a different number of
            // bytes, desyncing the peer's parser exactly like the `Buf`/
            // `WritePayload` mismatches did -- so compute the actual total
            // first and gate everything (the mismatch check, and
            // `max_message_size`) against it, not the declared value.
            let prefix_len = prefix.map(|p| p.len()).unwrap_or(0);
            let actual_len = prefix_len + payload.remaining();
            if actual_len != payload_len {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "pooled response declared {payload_len} bytes (prefix + \
                         payload) but the buffer actually has {actual_len} -- \
                         refusing to send a frame whose header would disagree \
                         with its own body"
                    ),
                )));
            }
            crate::framing::reject_oversize_for_inline_send(
                crate::framing::ASK_RESPONSE_HEADER_LEN,
                actual_len,
                max_message_size,
            )?;
            let header = crate::framing::try_write_ask_response_header(
                crate::MessageType::Response,
                correlation_id,
                actual_len,
            )?;
            stream
                .write_all(&header)
                .await
                .map_err(GossipError::Network)?;
            bytes_written_counter.fetch_add(header.len(), Ordering::Relaxed);
            *bytes_since_flush += header.len();

            if let Some(prefix) = prefix {
                stream
                    .write_all(&prefix)
                    .await
                    .map_err(GossipError::Network)?;
                bytes_written_counter.fetch_add(prefix.len(), Ordering::Relaxed);
                *bytes_since_flush += prefix.len();
            }

            let mut payload = payload;
            while payload.has_remaining() {
                let chunk = payload.chunk();
                if chunk.is_empty() {
                    break;
                }
                stream
                    .write_all(chunk)
                    .await
                    .map_err(GossipError::Network)?;
                bytes_written_counter.fetch_add(chunk.len(), Ordering::Relaxed);
                *bytes_since_flush += chunk.len();
                payload.advance(chunk.len());
            }
        }
    }

    Ok(())
}

fn ask_context_from_context_with_guard<'a>(
    ctx: &'a ReadContext,
    correlation_id: u32,
    request_id: Option<u64>,
    guard_slot: &'a crate::ask_responder::AskContextGuardSlot,
) -> Option<crate::AskContext<'a>> {
    ctx.response_writer.as_ref().map(|writer| {
        crate::AskContext::from_writer_with_guard_slot(
            correlation_id,
            writer,
            ctx.authenticated_peer_id.as_deref(),
            request_id,
            guard_slot,
        )
    })
}

#[inline]
fn finalize_sync_ask_disposition(
    result: Result<crate::registry::AskDisposition>,
    guard_slot: &crate::ask_responder::AskContextGuardSlot,
) -> crate::registry::AskDisposition {
    let disposition = match result {
        Ok(disposition) => disposition,
        Err(e) => crate::registry::AskDisposition::Nack(e.ask_nack_reason()),
    };
    match disposition {
        crate::registry::AskDisposition::Deferred => crate::registry::AskDisposition::Deferred,
        other => {
            if guard_slot.claim_for_sync_disposition() {
                other
            } else {
                // A responder minted from this AskContext already claimed the
                // single reply token; suppress the duplicate wire frame (UP-1).
                crate::registry::AskDisposition::Deferred
            }
        }
    }
}

fn park_pooled_inline_response(
    response_batch: &mut ResponseBatch,
    correlation_id: u32,
    payload: crate::typed::PooledPayload,
    prefix: Option<[u8; 16]>,
    payload_len: usize,
    max_message_size: usize,
) -> Result<()> {
    let prefix_len = prefix.map(|p| p.len()).unwrap_or(0);
    let actual_len = prefix_len + payload.remaining();
    if actual_len != payload_len {
        return Err(GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!(
                "pooled response declared {payload_len} bytes (prefix + \
                 payload) but the buffer actually has {actual_len} -- \
                 refusing to send a frame whose header would disagree \
                 with its own body"
            ),
        )));
    }
    crate::framing::reject_oversize_for_inline_send(
        crate::framing::ASK_RESPONSE_HEADER_LEN,
        actual_len,
        max_message_size,
    )?;
    let bytes = match prefix {
        Some(prefix) => {
            let rest = payload.into_remaining_bytes();
            let mut out = Vec::with_capacity(prefix.len() + rest.len());
            out.extend_from_slice(&prefix);
            out.extend_from_slice(&rest);
            bytes::Bytes::from(out)
        }
        None => payload.into_remaining_bytes(),
    };
    response_batch.push_bytes(correlation_id, bytes);
    Ok(())
}

async fn write_ask_disposition_io<S>(
    max_message_size: usize,
    expected_schema_hash: Option<u64>,
    _stream: &mut S,
    _bytes_written_counter: &Arc<AtomicUsize>,
    _bytes_since_flush: &mut usize,
    response_batch: &mut ResponseBatch,
    streaming_responses: &mut LocalStreamingQueue,
    wrote_response_bytes: &mut bool,
    correlation_id: u32,
    disposition: crate::registry::AskDisposition,
    perf: Option<&IoPerfCounters>,
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    let write_start = perf.map(|_| Instant::now());
    let inline_payload_limit =
        max_message_size.saturating_sub(crate::framing::ASK_RESPONSE_HEADER_LEN);
    let schema_hash = expected_schema_hash;
    match disposition {
        crate::registry::AskDisposition::Deferred => {}
        crate::registry::AskDisposition::Nack(reason) => {
            // Queued (`LocalStreamingQueue::queue_ask_nack`), never written
            // here directly: this function has no way to know whether a
            // partial streaming frame currently owns the wire, and a direct
            // write regardless would risk splicing the NACK's bytes into
            // that frame's payload. `io_task` drains the queue only once it
            // has proven the wire free of a partial frame.
            streaming_responses.queue_ask_nack(crate::framing::write_ask_nack_header(
                correlation_id,
                reason,
            ))?;
            *wrote_response_bytes = true;
        }
        crate::registry::AskDisposition::Immediate(response) => match response {
            crate::registry::ActorResponse::Bytes(payload) => {
                let should_stream =
                    payload.len() > inline_payload_limit || payload.len() > STREAMING_THRESHOLD;
                if should_stream {
                    queue_streaming_response_bytes_or_nack(
                        streaming_responses,
                        correlation_id,
                        payload,
                        max_message_size,
                        schema_hash,
                    )?;
                    *wrote_response_bytes = true;
                } else {
                    response_batch.push_bytes(correlation_id, payload);
                    *wrote_response_bytes = true;
                }
            }
            crate::registry::ActorResponse::Aligned(payload) => {
                let len = payload.len();
                let should_stream = len > inline_payload_limit || len > STREAMING_THRESHOLD;
                if should_stream {
                    queue_streaming_response_bytes_or_nack(
                        streaming_responses,
                        correlation_id,
                        payload.into_bytes(),
                        max_message_size,
                        schema_hash,
                    )?;
                    *wrote_response_bytes = true;
                } else {
                    response_batch.push_bytes(correlation_id, payload.into_bytes());
                    *wrote_response_bytes = true;
                }
            }
            other => {
                let should_stream = match &other {
                    crate::registry::ActorResponse::Pooled { payload_len, .. } => {
                        *payload_len > inline_payload_limit || *payload_len > STREAMING_THRESHOLD
                    }
                    _ => false,
                };
                if should_stream {
                    if let crate::registry::ActorResponse::Pooled {
                        payload,
                        prefix,
                        payload_len,
                    } = other
                    {
                        queue_streaming_response_pooled_or_nack(
                            streaming_responses,
                            correlation_id,
                            payload,
                            prefix,
                            payload_len,
                            max_message_size,
                            schema_hash,
                        )?;
                    } else {
                        let bytes = match other {
                            crate::registry::ActorResponse::Bytes(b) => b,
                            crate::registry::ActorResponse::Aligned(b) => b.into_bytes(),
                            crate::registry::ActorResponse::Pooled { .. } => unreachable!(),
                        };
                        queue_streaming_response_bytes_or_nack(
                            streaming_responses,
                            correlation_id,
                            bytes,
                            max_message_size,
                            schema_hash,
                        )?;
                    }
                    *wrote_response_bytes = true;
                } else {
                    let crate::registry::ActorResponse::Pooled {
                        payload,
                        prefix,
                        payload_len,
                    } = other
                    else {
                        unreachable!("only pooled responses reach the parked inline branch")
                    };
                    park_pooled_inline_response(
                        response_batch,
                        correlation_id,
                        payload,
                        prefix,
                        payload_len,
                        max_message_size,
                    )?;
                    *wrote_response_bytes = true;
                }
            }
        },
        crate::registry::AskDisposition::ImmediateBytes(payload) => {
            let should_stream =
                payload.len() > inline_payload_limit || payload.len() > STREAMING_THRESHOLD;
            if should_stream {
                queue_streaming_response_bytes_or_nack(
                    streaming_responses,
                    correlation_id,
                    payload,
                    max_message_size,
                    schema_hash,
                )?;
                *wrote_response_bytes = true;
            } else {
                response_batch.push_bytes(correlation_id, payload);
                *wrote_response_bytes = true;
            }
        }
        crate::registry::AskDisposition::ImmediateAligned(payload) => {
            let len = payload.len();
            let should_stream = len > inline_payload_limit || len > STREAMING_THRESHOLD;
            if should_stream {
                queue_streaming_response_bytes_or_nack(
                    streaming_responses,
                    correlation_id,
                    payload.into_bytes(),
                    max_message_size,
                    schema_hash,
                )?;
                *wrote_response_bytes = true;
            } else {
                response_batch.push_bytes(correlation_id, payload.into_bytes());
                *wrote_response_bytes = true;
            }
        }
        crate::registry::AskDisposition::ImmediatePooled {
            payload,
            prefix,
            payload_len,
        } => {
            let should_stream =
                payload_len > inline_payload_limit || payload_len > STREAMING_THRESHOLD;
            if should_stream {
                queue_streaming_response_pooled_or_nack(
                    streaming_responses,
                    correlation_id,
                    payload,
                    prefix,
                    payload_len,
                    max_message_size,
                    schema_hash,
                )?;
                *wrote_response_bytes = true;
            } else {
                park_pooled_inline_response(
                    response_batch,
                    correlation_id,
                    payload,
                    prefix,
                    payload_len,
                    max_message_size,
                )?;
                *wrote_response_bytes = true;
            }
        }
    }
    if let (Some(perf), Some(start)) = (perf, write_start) {
        perf.response_write_calls.fetch_add(1, Ordering::Relaxed);
        perf.response_write_ns
            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
    }
    Ok(())
}

/// Queue an already-computed `Bytes` response for streaming to the peer.
///
/// Called from `write_ask_disposition_io` *after* the ask handler has already
/// run and consumed the ask -- there is no request left to hand back to the
/// caller if this fails. Returns `WouldBlock` (the local streaming queue has
/// no room; see `LocalStreamingQueue::can_admit_response`) rather than
/// answering the peer itself, because this function cannot know whether a
/// partial streaming frame currently owns the wire. Every call site instead
/// goes through `queue_streaming_response_bytes_or_nack`, which on
/// `WouldBlock` specifically answers with an `AskNackReason::Backpressure`
/// NACK -- queued via `LocalStreamingQueue::queue_ask_nack`, drained by
/// `io_task` only once it has proven the wire free -- instead of losing the
/// already-computed response and letting the error propagate out of the read
/// loop. Every other error (a genuinely oversized response, a config error)
/// still propagates unchanged.
fn queue_streaming_response_bytes(
    streaming_responses: &mut LocalStreamingQueue,
    correlation_id: u32,
    payload: bytes::Bytes,
    max_message_size: usize,
    _schema_hash: Option<u64>,
) -> Result<()> {
    if payload.len() > crate::MAX_STREAM_SIZE {
        return Err(GossipError::MessageTooLarge {
            size: payload.len(),
            max: crate::MAX_STREAM_SIZE,
        });
    }
    // A V5 data frame is [control:4][stream_id:4][chunk_index:4][payload].
    let max_chunk =
        max_message_size.saturating_sub(crate::framing::STREAM_RESPONSE_START_HEADER_LEN);
    if max_chunk == 0 {
        return Err(GossipError::InvalidConfig(format!(
            "max_message_size={} too small for streaming (overhead={})",
            max_message_size,
            crate::framing::STREAM_RESPONSE_START_HEADER_LEN
        )));
    }
    let chunk_size = std::cmp::min(STREAM_CHUNK_SIZE, max_chunk);
    if !streaming_responses.can_admit_response(2, payload.len()) {
        return Err(GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "immediate streaming response queue deferred slot is full",
        )));
    }
    let (payload, retained_bytes) = normalize_streaming_payload(payload);
    debug_assert_eq!(retained_bytes, payload.len());

    let stream_id = allocate_direct_response_stream_id()?;
    let response = BytesStreamingResponse::new(
        stream_id,
        correlation_id,
        payload,
        retained_bytes,
        chunk_size,
    );
    streaming_responses.try_extend([
        StreamingCommand::BytesResponse(Box::new(response)),
        StreamingCommand::Flush,
    ])
}

/// Pooled-payload counterpart of `queue_streaming_response_bytes`; same
/// already-consumed-ask / drop-on-`WouldBlock` caveat applies here --
/// answered via `queue_streaming_response_pooled_or_nack` at every call site.
fn queue_streaming_response_pooled(
    streaming_responses: &mut LocalStreamingQueue,
    correlation_id: u32,
    payload: crate::typed::PooledPayload,
    prefix: Option<[u8; 16]>,
    payload_len: usize,
    max_message_size: usize,
    _schema_hash: Option<u64>,
) -> Result<()> {
    if payload_len > crate::MAX_STREAM_SIZE {
        return Err(GossipError::MessageTooLarge {
            size: payload_len,
            max: crate::MAX_STREAM_SIZE,
        });
    }
    let prefix_len = prefix.as_ref().map(|p| p.len()).unwrap_or(0);
    if prefix_len > payload_len {
        return Err(GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "pooled response prefix_len exceeds payload_len",
        )));
    }
    let expected_payload_bytes = payload_len - prefix_len;
    if payload.remaining() < expected_payload_bytes {
        return Err(GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "pooled response payload shorter than payload_len",
        )));
    }
    if payload_len > u32::MAX as usize {
        return Err(GossipError::MessageTooLarge {
            size: payload_len,
            max: u32::MAX as usize,
        });
    }

    let max_chunk =
        max_message_size.saturating_sub(crate::framing::STREAM_RESPONSE_START_HEADER_LEN);
    if max_chunk == 0 {
        return Err(GossipError::InvalidConfig(format!(
            "max_message_size={} too small for streaming (overhead={})",
            max_message_size,
            crate::framing::STREAM_RESPONSE_START_HEADER_LEN
        )));
    }
    let chunk_size = std::cmp::min(STREAM_CHUNK_SIZE, max_chunk);
    // The pooled response is one connection-owned command plus its terminal
    // Flush. The command generates individual frame headers lazily while it
    // writes, so admission does not expand the response into one queue entry
    // (or one copied `Bytes`) per chunk.
    let command_count = 2;
    let retained_bytes = payload.remaining().saturating_add(prefix_len);
    if !streaming_responses.can_admit_response(command_count, retained_bytes) {
        return Err(GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::WouldBlock,
            "immediate streaming response queue deferred slot is full",
        )));
    }

    let stream_id = allocate_direct_response_stream_id()?;
    let response = PooledStreamingResponse::new(
        stream_id,
        correlation_id,
        payload_len,
        retained_bytes,
        chunk_size,
        payload,
        prefix,
        expected_payload_bytes,
    );
    streaming_responses.try_extend([
        StreamingCommand::PooledResponse(Box::new(response)),
        StreamingCommand::Flush,
    ])
}

/// `queue_streaming_response_bytes`, but on admission backpressure
/// specifically (`is_streaming_admission_backpressure`) answers the ask with
/// an `AskNackReason::Backpressure` NACK instead of losing the already
/// computed response and letting the error propagate out of the read loop.
///
/// Queues the NACK (`LocalStreamingQueue::queue_ask_nack`) rather than
/// writing it here: this function has no way to know whether a partial
/// streaming frame currently owns the wire, and writing directly regardless
/// would risk splicing the NACK's bytes into that frame's payload,
/// desynchronizing every frame after it. `io_task` drains the queue only
/// once it has proven the wire free of a partial frame. Every other error --
/// a genuinely oversized response, a config error -- is returned unchanged:
/// only admission backpressure has a safe NACK to fall back to.
fn queue_streaming_response_bytes_or_nack(
    streaming_responses: &mut LocalStreamingQueue,
    correlation_id: u32,
    payload: bytes::Bytes,
    max_message_size: usize,
    schema_hash: Option<u64>,
) -> Result<()> {
    match queue_streaming_response_bytes(
        streaming_responses,
        correlation_id,
        payload,
        max_message_size,
        schema_hash,
    ) {
        Ok(()) => Ok(()),
        Err(e) if is_streaming_admission_backpressure(&e) => {
            streaming_responses.queue_ask_nack(crate::framing::write_ask_nack_header(
                correlation_id,
                crate::framing::AskNackReason::Backpressure,
            ))?;
            Ok(())
        }
        Err(e) => Err(e),
    }
}

/// Pooled-payload counterpart of `queue_streaming_response_bytes_or_nack`.
fn queue_streaming_response_pooled_or_nack(
    streaming_responses: &mut LocalStreamingQueue,
    correlation_id: u32,
    payload: crate::typed::PooledPayload,
    prefix: Option<[u8; 16]>,
    payload_len: usize,
    max_message_size: usize,
    schema_hash: Option<u64>,
) -> Result<()> {
    match queue_streaming_response_pooled(
        streaming_responses,
        correlation_id,
        payload,
        prefix,
        payload_len,
        max_message_size,
        schema_hash,
    ) {
        Ok(()) => Ok(()),
        Err(e) if is_streaming_admission_backpressure(&e) => {
            streaming_responses.queue_ask_nack(crate::framing::write_ask_nack_header(
                correlation_id,
                crate::framing::AskNackReason::Backpressure,
            ))?;
            Ok(())
        }
        Err(e) => Err(e),
    }
}

async fn process_read_result_io<S>(
    result: crate::handle::MessageReadResult,
    streaming_state: &mut crate::protocol::StreamingState,
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    // R-11: this connection's own session discriminator (see
    // `ReadContext::session_source`), threaded down to `merge_full_sync_from`
    // so the restart-sequence exemption is scoped to the exact connection
    // that armed it, not merely to `peer_addr` (which for an outbound
    // connection is the peer's fixed listening port, shared by every
    // connection we ever make to it).
    session_source: SocketAddr,
    connection_instance_id: Option<u64>,
    authenticated_peer_id: Option<&crate::PeerId>,
    response_correlation: Option<&CorrelationTracker>,
    response_writer: Option<&Arc<crate::ask_responder::ResponseWriter>>,
    sync_actor_handler: Option<&crate::registry::ActorMessageHandlerSyncCell>,
    stream: &mut S,
    bytes_written_counter: &Arc<AtomicUsize>,
    bytes_since_flush: &mut usize,
    response_batch: &mut ResponseBatch,
    streaming_responses: &mut LocalStreamingQueue,
    perf: Option<&IoPerfCounters>,
) -> Result<()>
where
    S: AsyncWrite + Unpin,
{
    match result {
        crate::handle::MessageReadResult::Actor {
            msg_type,
            correlation_id,
            actor_id,
            type_hash,
            request_id,
            schema_hash,
            payload,
        } => {
            if let (Some(expected), Some(received)) = (registry.config.schema_hash, schema_hash) {
                // V5 authenticates the schema during Hello, so normal V5
                // actor frames intentionally carry no repeated schema hash.
                if received != expected {
                    warn!(
                        peer = %peer_addr,
                        expected = format_args!("{:016x}", expected),
                        received = format_args!("{received:016x}"),
                        "Rejected actor payload due to schema hash mismatch"
                    );
                    return Ok(());
                }
            }

            let corr_id = if msg_type == crate::MessageType::ActorAsk as u8 {
                correlation_id
            } else {
                0
            };
            let correlation_opt = if corr_id == 0 { None } else { Some(corr_id) };
            if msg_type == crate::MessageType::ActorTell as u8 {
                let guard = registry.actor_tell_handler_sync_context.load();
                if let Some(cell) = guard.as_ref() {
                    let handle_start = perf.map(|_| Instant::now());
                    cell.handle(
                        actor_id,
                        type_hash,
                        payload,
                        crate::TellContext::new(authenticated_peer_id),
                    )?;
                    if let (Some(perf), Some(start)) = (perf, handle_start) {
                        perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                        perf.actor_handle_ns
                            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    }
                    return Ok(());
                }
                drop(guard);
                let guard = registry.actor_tell_handler_sync.load();
                if let Some(cell) = guard.as_ref() {
                    let handle_start = perf.map(|_| Instant::now());
                    cell.handle(actor_id, type_hash, payload)?;
                    if let (Some(perf), Some(start)) = (perf, handle_start) {
                        perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                        perf.actor_handle_ns
                            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    }
                    return Ok(());
                }
            }

            // REM-READ-P1-02 (F-05): connections accepted before RemoteNode
            // finishes installing split ask handlers snapshot `None` in
            // `ReadContext` and fall through here. Check the live registry
            // ask handlers for ActorAsk / RoutedActorAsk frames so deferred
            // asks are never blackholed.
            if msg_type == crate::MessageType::ActorAsk as u8 && corr_id != 0 {
                if let Some(cell) = registry.actor_ask_immediate_handler_sync.load_full()
                    && cell.can_handle(actor_id, type_hash)
                {
                    let handle_start = perf.map(|_| Instant::now());
                    let disposition = match cell.handle(actor_id, type_hash, payload) {
                        Ok(disposition) => disposition,
                        Err(e) => crate::registry::AskDisposition::Nack(e.ask_nack_reason()),
                    };
                    if let (Some(perf), Some(start)) = (perf, handle_start) {
                        perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                        perf.actor_handle_ns
                            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    }
                    drop(cell);
                    let mut wrote_response_bytes = false;
                    write_ask_disposition_io(
                        registry.config.max_message_size,
                        registry.config.schema_hash,
                        stream,
                        bytes_written_counter,
                        bytes_since_flush,
                        response_batch,
                        streaming_responses,
                        &mut wrote_response_bytes,
                        corr_id,
                        disposition,
                        perf,
                    )
                    .await?;
                    return Ok(());
                }
                if let Some(cell) = registry.actor_ask_handler_sync.load_full()
                    && let Some(writer) = response_writer
                {
                    let guard_slot = crate::ask_responder::AskContextGuardSlot::new();
                    let context = crate::AskContext::from_writer_with_guard_slot(
                        corr_id,
                        writer,
                        authenticated_peer_id,
                        request_id,
                        &guard_slot,
                    );
                    let handle_start = perf.map(|_| Instant::now());
                    let disposition = finalize_sync_ask_disposition(
                        cell.handle(actor_id, type_hash, payload, context),
                        &guard_slot,
                    );
                    if let (Some(perf), Some(start)) = (perf, handle_start) {
                        perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                        perf.actor_handle_ns
                            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    }
                    drop(guard_slot);
                    drop(cell);
                    let mut wrote_response_bytes = false;
                    write_ask_disposition_io(
                        registry.config.max_message_size,
                        registry.config.schema_hash,
                        stream,
                        bytes_written_counter,
                        bytes_since_flush,
                        response_batch,
                        streaming_responses,
                        &mut wrote_response_bytes,
                        corr_id,
                        disposition,
                        perf,
                    )
                    .await?;
                    return Ok(());
                }
            }

            let handle_start = perf.map(|_| Instant::now());
            let response = if let Some(cell) = sync_actor_handler {
                cell.handle(actor_id, type_hash, payload, correlation_opt)
            } else {
                registry
                    .handle_actor_message(actor_id, type_hash, payload, correlation_opt)
                    .await
            };
            if let (Some(perf), Some(start)) = (perf, handle_start) {
                perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                perf.actor_handle_ns
                    .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
            }
            if corr_id != 0 {
                let disposition = match response {
                    Ok(Some(response)) => {
                        Some(crate::registry::AskDisposition::Immediate(response))
                    }
                    Ok(None) => None,
                    Err(e) => Some(crate::registry::AskDisposition::Nack(e.ask_nack_reason())),
                };
                if let Some(disposition) = disposition {
                    let mut wrote_response_bytes = false;
                    write_ask_disposition_io(
                        registry.config.max_message_size,
                        registry.config.schema_hash,
                        stream,
                        bytes_written_counter,
                        bytes_since_flush,
                        response_batch,
                        streaming_responses,
                        &mut wrote_response_bytes,
                        corr_id,
                        disposition,
                        perf,
                    )
                    .await?;
                }
            }
            Ok(())
        }
        crate::handle::MessageReadResult::DirectAsk {
            correlation_id,
            request_id,
            payload,
        } => {
            // DirectAsk has no registered application handler in any build
            // mode: never fabricate a response from the request bytes,
            // identically in test/test-helpers/debug/release. request_id
            // isn't consumed yet (no dispatcher exists to hand it to), but
            // it was already fail-closed validated (nonzero) by the parser.
            let _ = (payload, request_id);
            // Queued, not written directly here -- see the identical
            // reasoning on `AskDisposition::Nack` in `write_ask_disposition_io`.
            streaming_responses.queue_ask_nack(crate::framing::write_ask_nack_header(
                correlation_id,
                crate::framing::AskNackReason::NoDispatcher,
            ))?;
            Ok(())
        }
        crate::handle::MessageReadResult::DirectResponse {
            correlation_id,
            payload,
        } => {
            crate::handle::handle_response_message_with_peer(
                registry,
                peer_addr,
                correlation_id,
                payload,
                response_correlation,
                authenticated_peer_id,
            )
            .await;
            Ok(())
        }
        // A raw (unaddressed) Ask has no production dispatcher at all (see
        // `handle::handle_raw_ask_request`'s doc) -- production always
        // NACKs it. Queued here via `queue_ask_nack`, not sent through
        // `handle::send_ask_nack` (which the `other` catch-all below would
        // reach via `protocol::process_read_result`): that path enqueues
        // onto the connection's shared `write_queue` and falls back to
        // *awaiting* it when full. This function runs on the unified
        // stream I/O task, which is that queue's only consumer -- it can
        // read many frames before ever draining a write, so a burst of raw
        // asks large enough to fill the queue while still inside this
        // task's own read batch would block that await on space only the
        // now-blocked task itself could ever free. `ActorAsk`/`DirectAsk`
        // NACKs already avoid this via the task-local pending-NACK queue;
        // this call site was the one still missing it. Excluded under
        // `test`/`test-helpers` so the mock/benchmark echo scaffolding in
        // `handle_raw_ask_request` (reachable only in those builds) is
        // untouched -- it already answers off this same task via a direct,
        // bounded write, not the shared queue, so it has no deadlock risk
        // to fix.
        #[cfg(not(any(test, feature = "test-helpers")))]
        crate::handle::MessageReadResult::AskRaw {
            correlation_id,
            payload,
        } => {
            let _ = payload;
            streaming_responses.queue_ask_nack(crate::framing::write_ask_nack_header(
                correlation_id,
                crate::framing::AskNackReason::NoDispatcher,
            ))?;
            Ok(())
        }
        other => {
            crate::protocol::process_read_result_with_instance(
                other,
                streaming_state,
                registry,
                peer_addr,
                session_source,
                connection_instance_id,
                response_correlation,
                None,
                authenticated_peer_id,
            )
            .await
        }
    }
}

async fn try_handle_fast_io<S>(
    result: crate::handle::MessageReadResult,
    ctx: &ReadContext,
    stream: &mut S,
    bytes_written_counter: &Arc<AtomicUsize>,
    bytes_since_flush: &mut usize,
    response_batch: &mut ResponseBatch,
    streaming_responses: &mut LocalStreamingQueue,
    wrote_response_bytes: &mut bool,
    perf: Option<&IoPerfCounters>,
) -> Result<Option<crate::handle::MessageReadResult>>
where
    S: AsyncWrite + Unpin,
{
    async fn handle_fast_actor_sync_io<S>(
        ctx: &ReadContext,
        msg_type: u8,
        actor_id: u64,
        type_hash: u32,
        payload: crate::AlignedBytes,
        correlation_id: Option<u32>,
        request_id: Option<u64>,
        stream: &mut S,
        bytes_written_counter: &Arc<AtomicUsize>,
        bytes_since_flush: &mut usize,
        response_batch: &mut ResponseBatch,
        streaming_responses: &mut LocalStreamingQueue,
        wrote_response_bytes: &mut bool,
        perf: Option<&IoPerfCounters>,
    ) -> Result<()>
    where
        S: AsyncWrite + Unpin,
    {
        if msg_type == crate::MessageType::ActorTell as u8 {
            if let Some(cell) = ctx.tell_handler_sync_context.as_ref() {
                let handle_start = perf.map(|_| Instant::now());
                let result = cell.handle(
                    actor_id,
                    type_hash,
                    payload,
                    crate::TellContext::new(ctx.authenticated_peer_id.as_deref()),
                );
                if let (Some(perf), Some(start)) = (perf, handle_start) {
                    perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                    perf.actor_handle_ns
                        .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                }
                result?;
                return Ok(());
            }
            if let Some(registry) = ctx.registry_weak.upgrade() {
                let guard = registry.actor_tell_handler_sync_context.load();
                if let Some(cell) = guard.as_ref() {
                    let handle_start = perf.map(|_| Instant::now());
                    let result = cell.handle(
                        actor_id,
                        type_hash,
                        payload,
                        crate::TellContext::new(ctx.authenticated_peer_id.as_deref()),
                    );
                    if let (Some(perf), Some(start)) = (perf, handle_start) {
                        perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                        perf.actor_handle_ns
                            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    }
                    result?;
                    return Ok(());
                }
            }
            if let Some(cell) = ctx.tell_handler_sync.as_ref() {
                let handle_start = perf.map(|_| Instant::now());
                let result = cell.handle(actor_id, type_hash, payload);
                if let (Some(perf), Some(start)) = (perf, handle_start) {
                    perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                    perf.actor_handle_ns
                        .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                }
                result?;
                return Ok(());
            }
        } else if msg_type == crate::MessageType::ActorAsk as u8
            && let Some(correlation_id) = correlation_id
        {
            if let Some(cell) = ctx.ask_immediate_handler_sync.as_ref()
                && cell.can_handle(actor_id, type_hash)
            {
                let handle_start = perf.map(|_| Instant::now());
                // Every ask either gets an answer or an explicit NACK: a
                // handler error must not escape via `?` (it would propagate
                // out of `try_handle_fast_io`, get logged and swallowed by
                // its caller in `stream_writer.rs::io_task`, and leave the
                // requester to time out instead of receiving
                // `AskNackReason::HandlerError`).
                let disposition = match cell.handle(actor_id, type_hash, payload) {
                    Ok(disposition) => disposition,
                    Err(e) => crate::registry::AskDisposition::Nack(e.ask_nack_reason()),
                };
                if let (Some(perf), Some(start)) = (perf, handle_start) {
                    perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                    perf.actor_handle_ns
                        .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                }
                write_ask_disposition_io(
                    ctx.max_message_size,
                    ctx.expected_schema_hash,
                    stream,
                    bytes_written_counter,
                    bytes_since_flush,
                    response_batch,
                    streaming_responses,
                    wrote_response_bytes,
                    correlation_id,
                    disposition,
                    perf,
                )
                .await?;
                return Ok(());
            }
            if ctx.ask_immediate_handler_sync.is_none()
                && let Some(registry) = ctx.registry_weak.upgrade()
                && let Some(cell) = registry.actor_ask_immediate_handler_sync.load_full()
                && cell.can_handle(actor_id, type_hash)
            {
                let handle_start = perf.map(|_| Instant::now());
                let disposition = match cell.handle(actor_id, type_hash, payload) {
                    Ok(disposition) => disposition,
                    Err(e) => crate::registry::AskDisposition::Nack(e.ask_nack_reason()),
                };
                if let (Some(perf), Some(start)) = (perf, handle_start) {
                    perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                    perf.actor_handle_ns
                        .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                }
                drop(cell);
                drop(registry);
                write_ask_disposition_io(
                    ctx.max_message_size,
                    ctx.expected_schema_hash,
                    stream,
                    bytes_written_counter,
                    bytes_since_flush,
                    response_batch,
                    streaming_responses,
                    wrote_response_bytes,
                    correlation_id,
                    disposition,
                    perf,
                )
                .await?;
                return Ok(());
            }
            if let Some(cell) = ctx.ask_handler_sync.as_ref() {
                let guard_slot = crate::ask_responder::AskContextGuardSlot::new();
                if let Some(context) = ask_context_from_context_with_guard(
                    ctx,
                    correlation_id,
                    request_id,
                    &guard_slot,
                ) {
                    let handle_start = perf.map(|_| Instant::now());
                    // Same reasoning as the ask_immediate_handler_sync arm above.
                    let disposition = finalize_sync_ask_disposition(
                        cell.handle(actor_id, type_hash, payload, context),
                        &guard_slot,
                    );
                    if let (Some(perf), Some(start)) = (perf, handle_start) {
                        perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                        perf.actor_handle_ns
                            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    }
                    drop(guard_slot);
                    write_ask_disposition_io(
                        ctx.max_message_size,
                        ctx.expected_schema_hash,
                        stream,
                        bytes_written_counter,
                        bytes_since_flush,
                        response_batch,
                        streaming_responses,
                        wrote_response_bytes,
                        correlation_id,
                        disposition,
                        perf,
                    )
                    .await?;
                    return Ok(());
                }
            } else if let Some(registry) = ctx.registry_weak.upgrade()
                && let Some(cell) = registry.actor_ask_handler_sync.load_full()
            {
                let guard_slot = crate::ask_responder::AskContextGuardSlot::new();
                if let Some(context) = ask_context_from_context_with_guard(
                    ctx,
                    correlation_id,
                    request_id,
                    &guard_slot,
                ) {
                    let handle_start = perf.map(|_| Instant::now());
                    let disposition = finalize_sync_ask_disposition(
                        cell.handle(actor_id, type_hash, payload, context),
                        &guard_slot,
                    );
                    if let (Some(perf), Some(start)) = (perf, handle_start) {
                        perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
                        perf.actor_handle_ns
                            .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    }
                    drop(guard_slot);
                    drop(cell);
                    drop(registry);
                    write_ask_disposition_io(
                        ctx.max_message_size,
                        ctx.expected_schema_hash,
                        stream,
                        bytes_written_counter,
                        bytes_since_flush,
                        response_batch,
                        streaming_responses,
                        wrote_response_bytes,
                        correlation_id,
                        disposition,
                        perf,
                    )
                    .await?;
                    return Ok(());
                }
            }
        }

        let Some(cell) = ctx.sync_actor_handler.as_ref() else {
            // Nothing is wired up to answer this ask at all: fail closed with
            // an immediate NACK instead of leaving the caller to time out.
            // Queued, not written directly here -- see the identical
            // reasoning on `AskDisposition::Nack` in `write_ask_disposition_io`.
            if let Some(correlation_id) = correlation_id {
                streaming_responses.queue_ask_nack(crate::framing::write_ask_nack_header(
                    correlation_id,
                    crate::framing::AskNackReason::UnknownActor,
                ))?;
                *wrote_response_bytes = true;
            }
            return Ok(());
        };
        let handle_start = perf.map(|_| Instant::now());
        let response = cell.handle(actor_id, type_hash, payload, correlation_id);
        if let (Some(perf), Some(start)) = (perf, handle_start) {
            perf.actor_handle_calls.fetch_add(1, Ordering::Relaxed);
            perf.actor_handle_ns
                .fetch_add(start.elapsed().as_nanos() as u64, Ordering::Relaxed);
        }

        if let Some(correlation_id) = correlation_id {
            let disposition = match response {
                Ok(Some(response)) => Some(crate::registry::AskDisposition::Immediate(response)),
                Ok(None) => None,
                Err(e) => Some(crate::registry::AskDisposition::Nack(e.ask_nack_reason())),
            };
            if let Some(disposition) = disposition {
                write_ask_disposition_io(
                    ctx.max_message_size,
                    ctx.expected_schema_hash,
                    stream,
                    bytes_written_counter,
                    bytes_since_flush,
                    response_batch,
                    streaming_responses,
                    wrote_response_bytes,
                    correlation_id,
                    disposition,
                    perf,
                )
                .await?;
            }
        }

        Ok(())
    }

    match result {
        crate::handle::MessageReadResult::Actor {
            msg_type,
            correlation_id,
            actor_id,
            type_hash,
            schema_hash,
            request_id,
            payload,
        } => {
            let is_tell = msg_type == crate::MessageType::ActorTell as u8 && correlation_id == 0;
            let is_ask = msg_type == crate::MessageType::ActorAsk as u8 && correlation_id != 0;
            let has_split = (is_tell && ctx.tell_handler_sync.is_some())
                || (is_ask
                    && (ctx.ask_immediate_handler_sync.is_some()
                        || ctx.ask_handler_sync.is_some()));
            let has_context_tell = is_tell && ctx.tell_handler_sync_context.is_some();
            let has_legacy = ctx.sync_actor_handler.is_some() && (is_tell || is_ask);
            if !has_split && !has_context_tell && !has_legacy {
                return Ok(Some(crate::handle::MessageReadResult::Actor {
                    msg_type,
                    correlation_id,
                    actor_id,
                    type_hash,
                    request_id,
                    schema_hash,
                    payload,
                }));
            }

            if let (Some(expected), Some(received)) = (ctx.expected_schema_hash, schema_hash)
                && received != expected
            {
                return Ok(None);
            }
            handle_fast_actor_sync_io(
                ctx,
                msg_type,
                actor_id,
                type_hash,
                payload,
                if is_ask { Some(correlation_id) } else { None },
                request_id,
                stream,
                bytes_written_counter,
                bytes_since_flush,
                response_batch,
                streaming_responses,
                wrote_response_bytes,
                perf,
            )
            .await?;
            Ok(None)
        }
        crate::handle::MessageReadResult::DirectAsk {
            correlation_id,
            request_id,
            payload,
        } => {
            // DirectAsk has no registered application handler in any build
            // mode: never fabricate a response from the request bytes,
            // identically in test/test-helpers/debug/release. request_id
            // isn't consumed yet (no dispatcher exists to hand it to), but
            // it was already fail-closed validated (nonzero) by the parser.
            let _ = (payload, request_id);
            // Queued, not written directly here -- see the identical
            // reasoning on `AskDisposition::Nack` in `write_ask_disposition_io`.
            streaming_responses.queue_ask_nack(crate::framing::write_ask_nack_header(
                correlation_id,
                crate::framing::AskNackReason::NoDispatcher,
            ))?;
            *wrote_response_bytes = true;
            Ok(None)
        }
        crate::handle::MessageReadResult::DirectResponse {
            correlation_id,
            payload,
        } => {
            let mut payload = Some(payload);
            if let Some(correlation) = ctx.response_correlation.as_deref()
                && correlation.complete_attributed(
                    correlation_id,
                    &mut payload,
                    ctx.authenticated_peer_id.as_ref(),
                )
            {
                return Ok(None);
            }
            Ok(Some(crate::handle::MessageReadResult::DirectResponse {
                correlation_id,
                payload: payload.expect("payload retained when direct response was not consumed"),
            }))
        }
        crate::handle::MessageReadResult::Response {
            correlation_id,
            payload,
        } => {
            let mut payload = Some(payload);
            if let Some(correlation) = ctx.response_correlation.as_deref()
                && correlation.complete_attributed(
                    correlation_id,
                    &mut payload,
                    ctx.authenticated_peer_id.as_ref(),
                )
            {
                return Ok(None);
            }
            Ok(Some(crate::handle::MessageReadResult::Response {
                correlation_id,
                payload: payload.expect("payload retained when response was not consumed"),
            }))
        }
        other => Ok(Some(other)),
    }
}

/// PR #183 review: `write_actor_response_direct` writes straight to the
/// socket, bypassing `LockFreeStreamHandle`'s queue (and so the
/// `enqueue_write` choke point fixed in `stream_writer.rs`) entirely. Both
/// its current callers already gate on `max_message_size` before choosing
/// this path, but the function itself did not enforce the limit -- these
/// tests call it directly, the way a future caller could, to prove the
/// self-check holds independent of any caller's own gating.
#[cfg(test)]
mod write_actor_response_direct_size_gate_tests {
    use std::sync::Arc;
    use std::sync::atomic::AtomicUsize;

    use bytes::Buf;

    const MAX_MESSAGE_SIZE: usize = 64;

    async fn write_bytes_response(
        response: crate::registry::ActorResponse,
    ) -> (crate::Result<()>, Vec<u8>) {
        let (mut client, mut peer) = tokio::io::duplex(4096);
        let bytes_written_counter = Arc::new(AtomicUsize::new(0));
        let mut bytes_since_flush = 0usize;
        let result = super::write_actor_response_direct(
            &mut client,
            &bytes_written_counter,
            &mut bytes_since_flush,
            1,
            response,
            MAX_MESSAGE_SIZE,
        )
        .await;
        drop(client);
        let mut received = Vec::new();
        let _ = tokio::io::AsyncReadExt::read_to_end(&mut peer, &mut received).await;
        (result, received)
    }

    /// One byte over `MAX_MESSAGE_SIZE` once `ASK_RESPONSE_HEADER_LEN` is
    /// added: must be rejected locally, not written to the socket.
    #[tokio::test]
    async fn bytes_response_over_max_message_size_is_rejected() {
        let payload_len = MAX_MESSAGE_SIZE - crate::framing::ASK_RESPONSE_HEADER_LEN + 1;
        let response =
            crate::registry::ActorResponse::Bytes(bytes::Bytes::from(vec![0u8; payload_len]));
        let (result, written) = write_bytes_response(response).await;
        assert!(
            matches!(result, Err(crate::GossipError::MessageTooLarge { .. })),
            "expected MessageTooLarge, got {result:?}"
        );
        assert!(
            written.is_empty(),
            "an oversize direct response must not write anything to the socket"
        );
    }

    #[tokio::test]
    async fn pooled_response_over_max_message_size_is_rejected() {
        let payload_len = MAX_MESSAGE_SIZE - crate::framing::ASK_RESPONSE_HEADER_LEN + 1;
        let payload = crate::typed::PooledPayload::try_from_pooled_bytes(payload_len, |buf| {
            buf.resize(payload_len, 0u8);
        })
        .expect("test payload allocation");
        assert_eq!(payload.remaining(), payload_len);
        let response = crate::registry::ActorResponse::Pooled {
            payload,
            prefix: None,
            payload_len,
        };
        let (result, written) = write_bytes_response(response).await;
        assert!(
            matches!(result, Err(crate::GossipError::MessageTooLarge { .. })),
            "expected MessageTooLarge, got {result:?}"
        );
        assert!(
            written.is_empty(),
            "an oversize direct response must not write anything to the socket"
        );
    }

    /// A response that fits must still be written correctly -- the gate must
    /// not false-reject a payload right at the boundary.
    #[tokio::test]
    async fn bytes_response_at_max_message_size_is_written() {
        let payload_len = MAX_MESSAGE_SIZE - crate::framing::ASK_RESPONSE_HEADER_LEN;
        let response =
            crate::registry::ActorResponse::Bytes(bytes::Bytes::from(vec![9u8; payload_len]));
        let (result, written) = write_bytes_response(response).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
        let control = crate::framing::decode_control(written[..4].try_into().unwrap()).unwrap();
        assert_eq!(control.kind, crate::framing::WireKind::Response);
        assert_eq!(
            control.body_len,
            crate::framing::ASK_RESPONSE_HEADER_LEN + payload_len
        );
    }

    fn pooled_payload(len: usize) -> crate::typed::PooledPayload {
        crate::typed::PooledPayload::try_from_pooled_bytes(len, |buf| buf.resize(len, 0u8))
            .expect("test payload allocation")
    }

    fn assert_mismatch_not_size(result: &crate::Result<()>) {
        assert!(
            !matches!(result, Err(crate::GossipError::MessageTooLarge { .. })),
            "expected the declared-vs-actual mismatch check to reject this, \
             not the size gate: {result:?}"
        );
        assert!(result.is_err(), "expected an error, got {result:?}");
    }

    /// PR #183 review, round 4: `write_actor_response_direct`'s `Pooled` arm
    /// trusted the caller-declared `payload_len` instead of verifying it
    /// against what the arm actually writes (`prefix` +
    /// `payload.remaining()`). This path writes straight to the socket, so
    /// it never went through `WritePayload`'s declared-vs-actual check --
    /// a small declared length next to a much larger actual buffer would
    /// build a header promising a small body while writing a large one,
    /// desyncing the peer's parser the same way the `Buf`/`WritePayload`
    /// mismatches did. Both individually well within `MAX_MESSAGE_SIZE` so
    /// only the mismatch check can be catching this.
    #[tokio::test]
    async fn pooled_response_actual_longer_than_declared_is_rejected() {
        let declared_payload_len = 8;
        let response = crate::registry::ActorResponse::Pooled {
            payload: pooled_payload(20),
            prefix: None,
            payload_len: declared_payload_len,
        };
        let (result, written) = write_bytes_response(response).await;
        assert_mismatch_not_size(&result);
        assert!(
            written.is_empty(),
            "a mismatched pooled response must not write anything to the socket"
        );
    }

    /// Same gap, the other direction: a declared length larger than the
    /// actual buffer would leave the frame short of what its own header
    /// promised the peer.
    #[tokio::test]
    async fn pooled_response_actual_shorter_than_declared_is_rejected() {
        let declared_payload_len = 20;
        let response = crate::registry::ActorResponse::Pooled {
            payload: pooled_payload(8),
            prefix: None,
            payload_len: declared_payload_len,
        };
        let (result, written) = write_bytes_response(response).await;
        assert_mismatch_not_size(&result);
        assert!(
            written.is_empty(),
            "a mismatched pooled response must not write anything to the socket"
        );
    }

    /// The `prefix` (always the full 16-byte array when `Some`) must count
    /// toward the actual total too, not just `payload.remaining()`: a
    /// declared length sized for prefix-plus-payload but an actual payload
    /// that disagrees must still be rejected.
    #[tokio::test]
    async fn pooled_response_with_prefix_and_mismatched_payload_is_rejected() {
        // Declared as if prefix (16) + payload (8) = 24, but the actual
        // payload is 100 bytes.
        let response = crate::registry::ActorResponse::Pooled {
            payload: pooled_payload(100),
            prefix: Some([0u8; 16]),
            payload_len: 24,
        };
        let (result, written) = write_bytes_response(response).await;
        assert_mismatch_not_size(&result);
        assert!(
            written.is_empty(),
            "a mismatched pooled response must not write anything to the socket"
        );
    }

    /// A matching declared/actual length (including a prefix) must not
    /// false-reject and must produce a correctly framed response.
    #[tokio::test]
    async fn pooled_response_with_prefix_and_matching_length_is_written() {
        let response = crate::registry::ActorResponse::Pooled {
            payload: pooled_payload(8),
            prefix: Some([7u8; 16]),
            payload_len: 24,
        };
        let (result, written) = write_bytes_response(response).await;
        assert!(result.is_ok(), "expected Ok, got {result:?}");
        let control = crate::framing::decode_control(written[..4].try_into().unwrap()).unwrap();
        assert_eq!(control.kind, crate::framing::WireKind::Response);
        assert_eq!(
            control.body_len,
            crate::framing::ASK_RESPONSE_HEADER_LEN + 24
        );
        assert_eq!(
            written.len(),
            crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN + 24
        );
    }

    /// REMOTE-3: `ask_context_from_context` and `handle_fast_actor_sync_io`
    /// must expose ONLY `ctx.authenticated_peer_id`, never the unauthenticated
    /// address-cache hint `ctx.peer_id`.
    #[tokio::test]
    async fn qa_r3_ask_context_and_fast_tell_use_authenticated_peer_id_not_peer_id() {
        use super::*;
        struct CaptureTell(std::sync::Mutex<Vec<Option<crate::PeerId>>>);
        impl crate::registry::ActorTellHandlerSyncContext for CaptureTell {
            fn handle_actor_tell_sync_context(
                &self,
                _actor_id: u64,
                _type_hash: u32,
                _payload: crate::AlignedBytes,
                context: crate::TellContext<'_>,
            ) -> crate::Result<()> {
                self.0
                    .lock()
                    .unwrap()
                    .push(context.authenticated_peer_id().cloned());
                Ok(())
            }
        }

        let spoofed_hint = crate::KeyPair::new_for_testing("spoofed-addr-cache").peer_id();
        let cert_proven = crate::KeyPair::new_for_testing("cert-proven-session").peer_id();
        let captured = Arc::new(CaptureTell(std::sync::Mutex::new(Vec::new())));
        let tell_cell = Arc::new(crate::registry::ActorTellHandlerSyncContextCell::new(
            captured.clone(),
        ));

        let (io, _peer) = tokio::io::duplex(256);
        let (handle, task, _) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:49321".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let response_writer = Arc::new(crate::ask_responder::ResponseWriter::new(
            "127.0.0.1:49321".parse().unwrap(),
        ));

        // Case 1: peer_id set (unauthenticated hint), authenticated_peer_id = None.
        let ctx_unauth = ReadContext {
            registry_weak: std::sync::Weak::new(),
            peer_addr: "127.0.0.1:49321".parse().unwrap(),
            session_source: "127.0.0.1:49321".parse().unwrap(),
            peer_id: Some(spoofed_hint.clone()),
            authenticated_peer_id: None,
            max_message_size: 4096,
            expected_schema_hash: None,
            aligned_pool: Arc::new(crate::AlignedBytesPool::default()),
            inbound_routes: Arc::new(crate::route_interning::RouteTable::new()),
            response_correlation: None,
            response_writer: Some(response_writer.clone()),
            tell_handler_sync: None,
            tell_handler_sync_context: Some(tell_cell.clone()),
            ask_immediate_handler_sync: None,
            ask_handler_sync: None,
            sync_actor_handler: None,
            streaming_state_handoff: None,
        };
        let guard_slot_unauth = crate::ask_responder::AskContextGuardSlot::new();
        let ask_ctx_unauth =
            ask_context_from_context_with_guard(&ctx_unauth, 1, None, &guard_slot_unauth)
                .expect("ask context");
        assert_eq!(
            ask_ctx_unauth.authenticated_peer_id(),
            None,
            "AskContext must be None when authenticated_peer_id is None even if peer_id is set"
        );

        let (mut sink, _reader) = tokio::io::duplex(256);
        let bytes_counter = Arc::new(AtomicUsize::new(0));
        let mut bytes_since_flush = 0;
        let mut response_batch = ResponseBatch::new(8);
        let mut local_streaming_queue = LocalStreamingQueue::new();
        let mut wrote = false;
        let tell_msg = crate::handle::MessageReadResult::Actor {
            msg_type: crate::MessageType::ActorTell as u8,
            correlation_id: 0,
            actor_id: 1,
            type_hash: 2,
            request_id: None,
            schema_hash: None,
            payload: crate::AlignedBytes::from_pooled_slice(b"hi", ctx_unauth.aligned_pool.clone()),
        };
        let leftover = try_handle_fast_io(
            tell_msg,
            &ctx_unauth,
            &mut sink,
            &bytes_counter,
            &mut bytes_since_flush,
            &mut response_batch,
            &mut local_streaming_queue,
            &mut wrote,
            None,
        )
        .await
        .unwrap();
        assert!(leftover.is_none());

        // Case 2: peer_id != authenticated_peer_id -> must use authenticated_peer_id.
        let mut ctx_auth = ctx_unauth.clone();
        ctx_auth.authenticated_peer_id = Some(Arc::new(cert_proven.clone()));
        let guard_slot_auth = crate::ask_responder::AskContextGuardSlot::new();
        let ask_ctx_auth =
            ask_context_from_context_with_guard(&ctx_auth, 2, None, &guard_slot_auth)
                .expect("ask context");
        assert_eq!(
            ask_ctx_auth.authenticated_peer_id(),
            Some(&cert_proven),
            "AskContext must expose certificate-proven authenticated_peer_id"
        );
        let tell_msg2 = crate::handle::MessageReadResult::Actor {
            msg_type: crate::MessageType::ActorTell as u8,
            correlation_id: 0,
            actor_id: 1,
            type_hash: 2,
            request_id: None,
            schema_hash: None,
            payload: crate::AlignedBytes::from_pooled_slice(b"hi2", ctx_auth.aligned_pool.clone()),
        };
        let leftover2 = try_handle_fast_io(
            tell_msg2,
            &ctx_auth,
            &mut sink,
            &bytes_counter,
            &mut bytes_since_flush,
            &mut response_batch,
            &mut local_streaming_queue,
            &mut wrote,
            None,
        )
        .await
        .unwrap();
        assert!(leftover2.is_none());

        let seen = captured.0.lock().unwrap().clone();
        assert_eq!(seen, vec![None, Some(cert_proven)]);

        handle.shutdown();
        task.abort();
    }

    /// C-06c: reading a large non-stream frame header (> 64 KiB) must cap
    /// initial receive allocation at 64 KiB until bytes arrive, then grow
    /// cleanly and deliver an aligned payload.
    #[tokio::test]
    async fn qa_r3_incremental_frame_body_allocation_caps_initial_buffer_and_preserves_alignment() {
        use super::*;
        use tokio::io::AsyncWriteExt;
        let payload_len = 256 * 1024; // 256 KiB (> 64 KiB)
        let header = crate::framing::try_write_actor_tell_header(7, 9, payload_len).unwrap();
        let (mut writer, mut reader) = tokio::io::duplex(512 * 1024);
        // Write ONLY the 4-byte control word first (simulating header-only stall).
        writer
            .write_all(&header[..crate::framing::LENGTH_PREFIX_LEN])
            .await
            .unwrap();

        let ctx = ReadContext {
            authenticated_peer_id: None,
            streaming_state_handoff: None,
            registry_weak: std::sync::Weak::new(),
            peer_addr: "127.0.0.1:49322".parse().unwrap(),
            session_source: "127.0.0.1:49322".parse().unwrap(),
            peer_id: None,
            max_message_size: 1024 * 1024,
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
        let mut state = ReadState::new();
        let mut streams = crate::protocol::StreamingState::new();

        let step = read_message_step(&mut reader, &mut state, &ctx, &mut streams)
            .await
            .unwrap();
        assert!(step.is_none());
        match &state {
            ReadState::ReadBody { buffer, .. } => {
                assert!(
                    buffer.as_ref().len() <= 64 * 1024,
                    "initial ReadBody buffer ({}) must be capped at 64 KiB before body arrives",
                    buffer.as_ref().len()
                );
            }
            _ => panic!("expected ReadBody state after reading control word"),
        }

        // Now write the remaining header bytes + payload in chunks and finish reading.
        let body_payload = vec![0x5Au8; payload_len];
        writer
            .write_all(&header[crate::framing::LENGTH_PREFIX_LEN..])
            .await
            .unwrap();
        writer.write_all(&body_payload).await.unwrap();

        let mut delivered = None;
        for _ in 0..64 {
            if let Some(msg) = read_message_step(&mut reader, &mut state, &ctx, &mut streams)
                .await
                .unwrap()
            {
                delivered = Some(msg);
                break;
            }
        }
        match delivered.expect("large frame must complete once body arrives") {
            crate::handle::MessageReadResult::Actor {
                actor_id,
                type_hash,
                payload,
                ..
            } => {
                assert_eq!(actor_id, 7);
                assert_eq!(type_hash, 9);
                assert_eq!(payload.len(), payload_len);
                assert_eq!(
                    (payload.as_ref().as_ptr() as usize) % crate::PAYLOAD_ALIGNMENT,
                    0,
                    "completed frame payload must remain 16-byte aligned"
                );
                assert!(payload.as_ref().iter().all(|&b| b == 0x5A));
            }
            other => panic!("expected Actor tell, got {other:?}"),
        }
    }
}
