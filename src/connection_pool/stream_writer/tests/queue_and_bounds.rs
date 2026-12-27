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
