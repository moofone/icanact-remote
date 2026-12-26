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
