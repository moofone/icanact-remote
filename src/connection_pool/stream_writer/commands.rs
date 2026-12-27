impl LockFreeStreamHandle {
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
