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

