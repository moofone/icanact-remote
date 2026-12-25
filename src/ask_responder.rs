use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};

use arc_swap::ArcSwapOption;
use bytes::{Buf, Bytes};

use crate::{GossipError, Result, connection_pool::LockFreeStreamHandle, framing};

/// R-E (P1): nonblocking/"immediate" reply lanes (`try_reply_bytes`,
/// `try_reply_bytes_immediate`) cannot enter the async auto-streaming path
/// (`stream_response_bytes`) without either blocking or duplicating its
/// queue/permit machinery in a sync context. Above the streaming threshold
/// they therefore reject the reply outright instead of ever building an
/// oversize inline frame (peer teardown, see `send_response_auto_bytes`/R-9)
/// or, at >= 2^27 bytes, panicking `framing::checked_body_len`'s `.expect`.
/// Callers with a payload this large must use the async `reply`/`reply_typed`
/// path, which auto-streams (mirrors `send_response_auto_bytes`).
#[inline]
fn reject_oversize_for_nonblocking_lane(
    stream_handle: &LockFreeStreamHandle,
    payload_len: usize,
) -> Result<()> {
    let threshold = stream_handle.streaming_threshold();
    if payload_len > threshold {
        return Err(GossipError::MessageTooLarge {
            size: payload_len,
            max: threshold,
        });
    }
    Ok(())
}

/// R-E (P1): shared gate for the typed/pooled deferred-reply path
/// (`AskResponder::reply_typed` -> `send_response_pooled`), mirroring
/// `send_response_auto_bytes`'s size gate (R-9) instead of duplicating it.
/// A payload above `MAX_STREAM_SIZE` is rejected locally (every receiver
/// hard-rejects a larger stream as FATAL); a payload above the streaming
/// threshold, or whose inline-encoded size would exceed `max_message_size`,
/// is auto-streamed via `stream_response_bytes` — the same machinery the
/// `Bytes` reply path uses, reached here via one copy of the (rare,
/// already-oversized) payload into `Bytes`. Checking only the streaming
/// threshold here (as this used to) would pick the inline branch below for
/// a payload the inline gate then has to refuse whenever `max_message_size`
/// is smaller than the threshold -- streaming can still deliver it in
/// bounded chunks, so `MessageTooLarge` must stay reserved for payloads
/// that cannot be sent at all (>= `MAX_STREAM_SIZE`), mirroring
/// `LockFreeStreamHandle::should_stream_response`.
async fn send_pooled_via_stream_handle(
    stream_handle: &LockFreeStreamHandle,
    correlation_id: u32,
    payload: crate::typed::PooledPayload,
    prefix: Option<[u8; 16]>,
    payload_len: usize,
) -> Result<()> {
    if payload_len > crate::MAX_STREAM_SIZE {
        return Err(GossipError::MessageTooLarge {
            size: payload_len,
            max: crate::MAX_STREAM_SIZE,
        });
    }
    let inline_payload_limit = stream_handle
        .max_message_size()
        .saturating_sub(framing::ASK_RESPONSE_HEADER_LEN);
    if payload_len > stream_handle.streaming_threshold() || payload_len > inline_payload_limit {
        let bytes = pooled_payload_into_bytes(prefix, payload);
        return stream_handle
            .stream_response_bytes(bytes, correlation_id)
            .await;
    }
    let header = framing::try_write_ask_response_header(
        crate::MessageType::Response,
        correlation_id,
        payload_len,
    )?;
    let prefix_len = prefix.as_ref().map(|bytes| bytes.len()).unwrap_or(0) as u8;
    stream_handle
        .write_pooled_ask_inline(header, 16, prefix, prefix_len, payload)
        .await
}

/// Copy an (already above-threshold, so rare) pooled typed payload plus its
/// optional debug type-hash prefix into one contiguous `Bytes` for
/// `stream_response_bytes`, which needs owned, slice-able `Bytes` to chunk
/// without an extra copy per chunk.
fn pooled_payload_into_bytes(
    prefix: Option<[u8; 16]>,
    mut payload: crate::typed::PooledPayload,
) -> Bytes {
    let prefix_len = prefix.map(|p| p.len()).unwrap_or(0);
    let mut buf = bytes::BytesMut::with_capacity(payload.remaining() + prefix_len);
    if let Some(prefix) = prefix {
        buf.extend_from_slice(&prefix);
    }
    while payload.has_remaining() {
        let chunk = payload.chunk();
        let n = chunk.len();
        buf.extend_from_slice(chunk);
        payload.advance(n);
    }
    buf.freeze()
}

/// ACTOR_REM_2 R15: reject a second reply for one ask. Returns `Ok(())` if this
/// call is the first to claim the shared single-use guard (i.e. it may send).
#[inline]
fn claim_reply(guard: &AskReplyGuard) -> Result<()> {
    if !guard.try_claim() {
        return Err(GossipError::Network(std::io::Error::new(
            std::io::ErrorKind::AlreadyExists,
            "duplicate reply for a single ask correlation was suppressed",
        )));
    }
    Ok(())
}

pub struct TellContext<'a> {
    authenticated_peer_id: Option<&'a crate::PeerId>,
}

impl<'a> TellContext<'a> {
    pub(crate) fn new(authenticated_peer_id: Option<&'a crate::PeerId>) -> Self {
        Self {
            authenticated_peer_id,
        }
    }

    pub fn authenticated_peer_id(&self) -> Option<&crate::PeerId> {
        self.authenticated_peer_id
    }
}

/// A borrowed view of the first reply claimed for one deferred ask.
///
/// The view is valid only for the duration of [`AskReplyObserver::reply_claimed_borrowed`].
/// It can describe a typed reply as two segments: an optional type-hash prefix
/// and the pooled payload body. Observers that need retention must reserve
/// their own bounded storage and copy while the callback is running.
pub struct ReplyPayloadRef<'a> {
    prefix: Option<&'a [u8]>,
    payload: &'a [u8],
    len: usize,
}

impl<'a> ReplyPayloadRef<'a> {
    pub(crate) fn new(prefix: Option<&'a [u8]>, payload: &'a [u8], len: usize) -> Self {
        Self {
            prefix,
            payload,
            len,
        }
    }

    pub fn prefix(&self) -> Option<&'a [u8]> {
        self.prefix
    }

    pub fn payload(&self) -> &'a [u8] {
        self.payload
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Copy this borrowed wire view into the owned value used by the original
    /// observer contract.
    pub fn to_bytes(&self) -> Bytes {
        let mut owned = Vec::with_capacity(self.len);
        if let Some(prefix) = self.prefix {
            owned.extend_from_slice(prefix);
        }
        owned.extend_from_slice(self.payload);
        Bytes::from(owned)
    }
}

/// Observes the first reply claimed for one deferred ask.
///
/// The observer is called at most once for a context, after the responder's
/// shared single-use claim succeeds and before transport enqueue. The callback
/// must remain nonblocking: it runs on the responder's reply path, including
/// the synchronous `try_reply_*` paths.
pub trait AskReplyObserver: Send + Sync {
    /// The original owned-value callback. Keep this required method stable so
    /// observers implemented against the public API before borrowed views were
    /// added remain source-compatible.
    fn reply_claimed(&self, payload: Bytes);

    /// Borrowed observation for callers that can copy or consume the payload
    /// synchronously. The default bridge preserves the owned callback contract.
    fn reply_claimed_borrowed(&self, payload: ReplyPayloadRef<'_>) {
        self.reply_claimed(payload.to_bytes());
    }
}

#[derive(Clone)]
enum AskResponseSink {
    StreamHandle(Arc<LockFreeStreamHandle>),
    DeferredWriter(Arc<ResponseWriter>),
}

impl AskResponseSink {
    fn validate_nonblocking_payload(
        &self,
        correlation_id: u32,
        payload_len: usize,
    ) -> Result<Option<[u8; 16]>> {
        match self {
            Self::StreamHandle(stream_handle) => {
                reject_oversize_for_nonblocking_lane(stream_handle, payload_len)?;
                framing::reject_oversize_for_inline_send(
                    framing::ASK_RESPONSE_HEADER_LEN,
                    payload_len,
                    stream_handle.max_message_size(),
                )?;
                let header = framing::try_write_ask_response_header(
                    crate::MessageType::Response,
                    correlation_id,
                    payload_len,
                )?;
                Ok(Some(header))
            }
            Self::DeferredWriter(writer) => {
                if let Ok(stream_handle) = writer.stream_handle() {
                    reject_oversize_for_nonblocking_lane(&stream_handle, payload_len)?;
                    framing::reject_oversize_for_inline_send(
                        framing::ASK_RESPONSE_HEADER_LEN,
                        payload_len,
                        stream_handle.max_message_size(),
                    )?;
                    let header = framing::try_write_ask_response_header(
                        crate::MessageType::Response,
                        correlation_id,
                        payload_len,
                    )?;
                    Ok(Some(header))
                } else {
                    if payload_len > crate::MAX_STREAM_SIZE {
                        return Err(GossipError::MessageTooLarge {
                            size: payload_len,
                            max: crate::MAX_STREAM_SIZE,
                        });
                    }
                    let _ = framing::try_write_ask_response_header(
                        crate::MessageType::Response,
                        correlation_id,
                        payload_len,
                    )?;
                    Ok(None)
                }
            }
        }
    }

    fn try_send_ask_nack(&self, correlation_id: u32, reason: framing::AskNackReason) -> Result<()> {
        let header = framing::try_write_ask_nack_header(correlation_id, reason)?;
        let stream_handle = match self {
            Self::StreamHandle(handle) => Arc::clone(handle),
            Self::DeferredWriter(writer) => writer.stream_handle()?,
        };
        stream_handle
            .write_header_and_payload_control_inline_immediate_nonblocking(header, 16, Bytes::new())
            .or_else(|_| {
                stream_handle.write_header_and_payload_control_inline_nonblocking(
                    header,
                    16,
                    Bytes::new(),
                )
            })
    }

    async fn send_response_bytes_tracked(
        &self,
        correlation_id: u32,
        payload: Bytes,
        stream_started: Option<&mut bool>,
    ) -> Result<()> {
        match self {
            Self::StreamHandle(stream_handle) => {
                stream_handle
                    .send_response_auto_bytes_tracked(correlation_id, payload, stream_started)
                    .await
            }
            Self::DeferredWriter(writer) => {
                writer
                    .send_response_bytes_tracked(correlation_id, payload, stream_started)
                    .await
            }
        }
    }

    fn try_send_response_bytes_with_header(
        &self,
        correlation_id: u32,
        prevalidated_header: Option<[u8; 16]>,
        payload: Bytes,
    ) -> Result<()> {
        match (self, prevalidated_header) {
            (Self::StreamHandle(stream_handle), Some(header)) => stream_handle
                .write_header_and_payload_control_inline_nonblocking(header, 16, payload),
            _ => self.try_send_response_bytes(correlation_id, payload),
        }
    }

    fn try_send_response_bytes(&self, correlation_id: u32, payload: Bytes) -> Result<()> {
        match self {
            Self::StreamHandle(stream_handle) => {
                reject_oversize_for_nonblocking_lane(stream_handle, payload.len())?;
                let header = framing::try_write_ask_response_header(
                    crate::MessageType::Response,
                    correlation_id,
                    payload.len(),
                )?;
                stream_handle
                    .write_header_and_payload_control_inline_nonblocking(header, 16, payload)
            }
            Self::DeferredWriter(writer) => writer.try_send_response_bytes(correlation_id, payload),
        }
    }

    fn try_send_response_bytes_immediate_with_header(
        &self,
        correlation_id: u32,
        prevalidated_header: Option<[u8; 16]>,
        payload: Bytes,
    ) -> Result<()> {
        match (self, prevalidated_header) {
            (Self::StreamHandle(stream_handle), Some(header)) => stream_handle
                .write_header_and_payload_control_inline_immediate_nonblocking(header, 16, payload),
            _ => self.try_send_response_bytes_immediate(correlation_id, payload),
        }
    }

    fn try_send_response_bytes_immediate(&self, correlation_id: u32, payload: Bytes) -> Result<()> {
        match self {
            Self::StreamHandle(stream_handle) => {
                reject_oversize_for_nonblocking_lane(stream_handle, payload.len())?;
                let header = framing::try_write_ask_response_header(
                    crate::MessageType::Response,
                    correlation_id,
                    payload.len(),
                )?;
                stream_handle.write_header_and_payload_control_inline_immediate_nonblocking(
                    header, 16, payload,
                )
            }
            Self::DeferredWriter(writer) => {
                writer.try_send_response_bytes_immediate(correlation_id, payload)
            }
        }
    }

    async fn send_response_pooled(
        &self,
        correlation_id: u32,
        payload: crate::typed::PooledPayload,
        prefix: Option<[u8; 16]>,
        payload_len: usize,
    ) -> Result<()> {
        match self {
            Self::StreamHandle(stream_handle) => {
                send_pooled_via_stream_handle(
                    stream_handle,
                    correlation_id,
                    payload,
                    prefix,
                    payload_len,
                )
                .await
            }
            Self::DeferredWriter(writer) => {
                writer
                    .send_response_pooled(correlation_id, payload, prefix, payload_len)
                    .await
            }
        }
    }
}

/// Single-use claim state stored inline inside `AskReplyGuard` on production
/// paths (one allocation total for deferred asks, zero for immediate asks),
/// while still supporting externally shared `Arc<AtomicBool>` in test helpers.
enum ReplyClaimFlag {
    Inline(AtomicBool),
    #[cfg(any(test, feature = "test-helpers"))]
    Shared(Arc<AtomicBool>),
}

impl ReplyClaimFlag {
    #[inline]
    fn try_claim(&self) -> bool {
        match self {
            Self::Inline(flag) => !flag.swap(true, Ordering::AcqRel),
            #[cfg(any(test, feature = "test-helpers"))]
            Self::Shared(flag) => !flag.swap(true, Ordering::AcqRel),
        }
    }
}

/// Shared terminal drop guard held by every clone/sibling `AskResponder` for an
/// inbound ask. When the LAST responder drops without any reply or NACK having
/// claimed `used`, emits a best-effort nonblocking `AskNack(HandlerError)` so a
/// dropped/panicked/cancelled async handler never strands a `no_timeout` caller.
struct AskReplyGuard {
    correlation_id: u32,
    sink: AskResponseSink,
    used: ReplyClaimFlag,
}

impl AskReplyGuard {
    #[inline]
    fn try_claim(&self) -> bool {
        self.used.try_claim()
    }
}

impl Drop for AskReplyGuard {
    fn drop(&mut self) {
        if self.correlation_id != 0 && self.try_claim() {
            let _ = self
                .sink
                .try_send_ask_nack(self.correlation_id, framing::AskNackReason::HandlerError);
        }
    }
}

/// Stack-resident reply-guard slot shared by reference with an [`AskContext`].
///
/// Immediate sync handlers that never call [`AskContext::responder`] leave this
/// slot empty (**0 heap allocations**, **0 atomic RMWs**). If the handler mints
/// a responder and also returns a synchronous disposition (`Immediate*`, `Nack`,
/// or `Err`), keeping this slot on the caller's stack keeps `Arc<AskReplyGuard>`
/// alive across `cell.handle(..., context)` so
/// [`Self::claim_for_sync_disposition`] atomically arbitrates the single wire
/// reply (`UP-1`) before `AskReplyGuard::drop` can emit a duplicate `AskNack`.
pub(crate) struct AskContextGuardSlot {
    guard: OnceLock<Arc<AskReplyGuard>>,
}

impl AskContextGuardSlot {
    #[inline]
    pub(crate) fn new() -> Self {
        Self {
            guard: OnceLock::new(),
        }
    }

    /// Claim the single wire-reply token for a synchronous disposition
    /// (`Immediate*`, `Nack`, or handler `Err`).
    ///
    /// Returns `true` when the caller owns the reply token and should emit its
    /// disposition frame (disarming any minted `AskReplyGuard` so `Drop` cannot
    /// emit a second `AskNack` and blocking any escaped responder). Returns
    /// `false` if a minted responder already claimed the token, meaning the
    /// caller must suppress its duplicate wire frame.
    #[inline]
    pub(crate) fn claim_for_sync_disposition(&self) -> bool {
        match self.guard.get() {
            None => true,
            Some(guard) => guard.try_claim(),
        }
    }

    #[cfg(test)]
    pub(crate) fn is_initialized(&self) -> bool {
        self.guard.get().is_some()
    }
}

enum ReplyGuardStorage<'a> {
    External(&'a OnceLock<Arc<AskReplyGuard>>),
    Inline(OnceLock<Arc<AskReplyGuard>>),
}

impl ReplyGuardStorage<'_> {
    #[inline]
    fn slot(&self) -> &OnceLock<Arc<AskReplyGuard>> {
        match self {
            Self::External(slot) => slot,
            Self::Inline(slot) => slot,
        }
    }
}

/// On-stack guard armed after claiming the single-use reply token in an async
/// `AskResponder::reply` / `reply_typed` call. If the future is cancelled
/// mid-await or the send returns a non-disconnect error, `Drop` emits a
/// best-effort nonblocking `AskNack` so `no_timeout` callers never hang forever.
struct AsyncReplyNackGuard<'a> {
    correlation_id: u32,
    sink: &'a AskResponseSink,
    disarmed: bool,
    nack_reason: framing::AskNackReason,
}

impl<'a> AsyncReplyNackGuard<'a> {
    #[inline]
    fn new(correlation_id: u32, sink: &'a AskResponseSink) -> Self {
        Self {
            correlation_id,
            sink,
            disarmed: false,
            nack_reason: framing::AskNackReason::HandlerError,
        }
    }

    #[inline]
    fn disarm(&mut self) {
        self.disarmed = true;
    }

    #[inline]
    fn set_reason(&mut self, reason: framing::AskNackReason) {
        self.nack_reason = reason;
    }
}

impl Drop for AsyncReplyNackGuard<'_> {
    fn drop(&mut self) {
        if !self.disarmed && self.correlation_id != 0 {
            let _ = self
                .sink
                .try_send_ask_nack(self.correlation_id, self.nack_reason);
        }
    }
}

enum AskContextSink<'a> {
    StreamHandle(&'a Arc<LockFreeStreamHandle>),
    DeferredWriter(&'a Arc<ResponseWriter>),
}

pub struct AskContext<'a> {
    correlation_id: u32,
    request_id: Option<u64>,
    authenticated_peer_id: Option<&'a crate::PeerId>,
    sink: AskContextSink<'a>,
    /// Lazily initialized on first `responder()` call so sibling responders
    /// minted from this context share a single `Arc<AskReplyGuard>` (with the
    /// single-use `AtomicBool` stored inline inside the guard). Immediate sync
    /// paths never call `responder()`, leaving this empty with zero heap
    /// allocation and zero NACK.
    reply_guard: ReplyGuardStorage<'a>,
    reply_observer: Option<Arc<dyn AskReplyObserver>>,
}

impl<'a> AskContext<'a> {
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn from_stream_handle_with_request_id(
        correlation_id: u32,
        stream_handle: &'a Arc<LockFreeStreamHandle>,
        authenticated_peer_id: Option<&'a crate::PeerId>,
        request_id: Option<u64>,
    ) -> Self {
        Self {
            correlation_id,
            request_id,
            authenticated_peer_id,
            sink: AskContextSink::StreamHandle(stream_handle),
            reply_guard: ReplyGuardStorage::Inline(OnceLock::new()),
            reply_observer: None,
        }
    }

    pub(crate) fn from_stream_handle_with_guard_slot(
        correlation_id: u32,
        stream_handle: &'a Arc<LockFreeStreamHandle>,
        authenticated_peer_id: Option<&'a crate::PeerId>,
        request_id: Option<u64>,
        guard_slot: &'a AskContextGuardSlot,
    ) -> Self {
        Self {
            correlation_id,
            request_id,
            authenticated_peer_id,
            sink: AskContextSink::StreamHandle(stream_handle),
            reply_guard: ReplyGuardStorage::External(&guard_slot.guard),
            reply_observer: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_writer(
        correlation_id: u32,
        writer: &'a Arc<ResponseWriter>,
        authenticated_peer_id: Option<&'a crate::PeerId>,
    ) -> Self {
        Self::from_writer_with_request_id(correlation_id, writer, authenticated_peer_id, None)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn from_writer_with_request_id(
        correlation_id: u32,
        writer: &'a Arc<ResponseWriter>,
        authenticated_peer_id: Option<&'a crate::PeerId>,
        request_id: Option<u64>,
    ) -> Self {
        Self {
            correlation_id,
            request_id,
            authenticated_peer_id,
            sink: AskContextSink::DeferredWriter(writer),
            reply_guard: ReplyGuardStorage::Inline(OnceLock::new()),
            reply_observer: None,
        }
    }

    pub(crate) fn from_writer_with_guard_slot(
        correlation_id: u32,
        writer: &'a Arc<ResponseWriter>,
        authenticated_peer_id: Option<&'a crate::PeerId>,
        request_id: Option<u64>,
        guard_slot: &'a AskContextGuardSlot,
    ) -> Self {
        Self {
            correlation_id,
            request_id,
            authenticated_peer_id,
            sink: AskContextSink::DeferredWriter(writer),
            reply_guard: ReplyGuardStorage::External(&guard_slot.guard),
            reply_observer: None,
        }
    }

    pub fn correlation_id(&self) -> u32 {
        self.correlation_id
    }

    /// Stable caller-controlled identity carried out-of-band by an actor ask.
    /// `None` denotes a legacy ask without a request identity.
    pub fn request_id(&self) -> Option<u64> {
        self.request_id
    }

    pub fn authenticated_peer_id(&self) -> Option<&crate::PeerId> {
        self.authenticated_peer_id
    }

    /// Attach a nonblocking observer for the one reply eventually claimed by
    /// this ask. Existing callers that do not attach one keep the zero-copy
    /// response paths unchanged.
    pub fn with_reply_observer(mut self, observer: Arc<dyn AskReplyObserver>) -> Self {
        self.reply_observer = Some(observer);
        self
    }

    pub fn responder(&self) -> AskResponder {
        let sink = match &self.sink {
            AskContextSink::StreamHandle(stream_handle) => {
                AskResponseSink::StreamHandle((*stream_handle).clone())
            }
            AskContextSink::DeferredWriter(writer) => {
                AskResponseSink::DeferredWriter((*writer).clone())
            }
        };
        let reply_guard = Arc::clone(self.reply_guard.slot().get_or_init(|| {
            Arc::new(AskReplyGuard {
                correlation_id: self.correlation_id,
                sink: sink.clone(),
                used: ReplyClaimFlag::Inline(AtomicBool::new(false)),
            })
        }));
        AskResponder {
            correlation_id: self.correlation_id,
            sink,
            reply_guard,
            reply_observer: self.reply_observer.clone(),
            observer_notified: false,
        }
    }
}

#[derive(Clone)]
pub struct AskResponder {
    correlation_id: u32,
    sink: AskResponseSink,
    /// ACTOR_REM_2 R15: shared single-use guard & drop NACK token.
    /// Clones and sibling responders share the same `Arc<AskReplyGuard>`, so
    /// only the first reply across all clones/siblings/sync dispositions for
    /// this correlation reaches the wire.
    reply_guard: Arc<AskReplyGuard>,
    reply_observer: Option<Arc<dyn AskReplyObserver>>,
    /// Kept with the claimed responder when an immediate enqueue is transferred
    /// into a lease, preventing fallback retry from notifying twice.
    observer_notified: bool,
}

/// Exclusive fallback ownership after an immediate reply was rejected before
/// it entered the writer. The original responder's shared single-reply claim
/// remains held, so sibling responders cannot race the selected fallback.
///
/// Constructed only when the caller itself claimed the single-use reply
/// guard and a subsequent enqueue attempt was rejected — never when the
/// claim was already taken by a sibling responder (see [`TryReplyError`]).
pub struct ImmediateReplyFallback {
    pub(crate) responder: Option<AskResponder>,
    error: GossipError,
    resolved: bool,
}

impl ImmediateReplyFallback {
    pub(crate) fn from_claimed_responder(responder: AskResponder, error: GossipError) -> Self {
        Self {
            responder: Some(responder),
            error,
            resolved: false,
        }
    }

    /// The immediate-enqueue error that selected this fallback path.
    pub fn error(&self) -> &GossipError {
        &self.error
    }

    /// Emit a best-effort nonblocking `AskNack` using this fallback's already-claimed
    /// single-use ownership.
    pub(crate) fn try_nack(mut self, reason: framing::AskNackReason) -> Result<()> {
        self.resolved = true;
        let responder = self
            .responder
            .take()
            .expect("ImmediateReplyFallback responder must be present");
        responder
            .sink
            .try_send_ask_nack(responder.correlation_id, reason)
    }

    /// Retry through the ordinary nonblocking response queue while retaining
    /// exclusive ownership of the ask correlation.
    pub fn try_reply_bytes(mut self, response: Bytes) -> Result<()> {
        let responder = self
            .responder
            .as_mut()
            .expect("ImmediateReplyFallback responder must be present");
        let observed = if responder.reply_observer.is_some() && !responder.observer_notified {
            Some(response.clone())
        } else {
            None
        };
        let result = responder
            .sink
            .try_send_response_bytes(responder.correlation_id, response);
        if result.is_ok() {
            self.resolved = true;
            if let Some(observed) = observed {
                responder.notify_observer(&observed);
            }
        }
        result
    }

    /// Retry through the reserved immediate queue while retaining exclusive
    /// ownership of the ask correlation.
    pub fn try_reply_bytes_immediate(mut self, response: Bytes) -> Result<()> {
        let responder = self
            .responder
            .as_mut()
            .expect("ImmediateReplyFallback responder must be present");
        let observed = if responder.reply_observer.is_some() && !responder.observer_notified {
            Some(response.clone())
        } else {
            None
        };
        let result = responder
            .sink
            .try_send_response_bytes_immediate(responder.correlation_id, response);
        if result.is_ok() {
            self.resolved = true;
            if let Some(observed) = observed {
                responder.notify_observer(&observed);
            }
        }
        result
    }

    /// Fall back to the asynchronous response path while retaining exclusive
    /// ownership of the ask correlation.
    pub async fn reply_bytes(mut self, response: Bytes) -> Result<()> {
        let responder = self
            .responder
            .as_mut()
            .expect("ImmediateReplyFallback responder must be present");
        let observed = if responder.reply_observer.is_some()
            && !responder.observer_notified
            && response.len() <= crate::MAX_STREAM_SIZE
        {
            Some(response.clone())
        } else {
            None
        };
        // Once `StreamResponseStart` enters `streaming_queue`,
        // `StreamAbortGuard` owns ordered `StreamAbort` cleanup; flipping
        // `self.resolved = true` at that point prevents `Drop` from emitting a
        // racing out-of-order `AskNack(Backpressure)` on cancellation/timeout.
        let result = responder
            .sink
            .send_response_bytes_tracked(
                responder.correlation_id,
                response,
                Some(&mut self.resolved),
            )
            .await;
        if result.is_ok() {
            self.resolved = true;
            if let Some(observed) = observed {
                responder.notify_observer(&observed);
            }
        }
        result
    }

    /// Transfer this already-claimed fallback into a bounded transport lease.
    /// The transfer path deliberately does not call `claim_reply` again.
    pub fn try_into_reply_lease(
        mut self,
        budget: &crate::ReplyDeliveryBudget,
        max_reply_bytes: usize,
    ) -> std::result::Result<crate::ReplyLease, crate::ReplyLeaseAdmissionError> {
        let responder = self
            .responder
            .take()
            .expect("ImmediateReplyFallback responder must be present");
        match crate::reply_lease::reserve_for_responder(responder, budget, max_reply_bytes, true) {
            Ok(lease) => {
                self.resolved = true;
                Ok(lease)
            }
            Err(crate::ReplyLeaseAdmissionError::FallbackUnavailable { fallback }) => {
                // Ownership of the claimed responder transferred into the
                // returned fallback (`resolved == false`), which retains retry
                // ownership and emits `AskNack(Backpressure)` if dropped.
                self.resolved = true;
                Err(crate::ReplyLeaseAdmissionError::FallbackUnavailable { fallback })
            }
            Err(crate::ReplyLeaseAdmissionError::Unavailable { responder, error }) => {
                // Keep `self.resolved == false` and restore `responder` so
                // dropping the returned fallback still emits `AskNack(Backpressure)`.
                self.responder = Some(responder);
                self.error = error;
                Err(crate::ReplyLeaseAdmissionError::FallbackUnavailable { fallback: self })
            }
            Err(crate::ReplyLeaseAdmissionError::ClaimUnavailable(error)) => {
                self.resolved = true;
                Err(crate::ReplyLeaseAdmissionError::ClaimUnavailable(error))
            }
        }
    }
}

impl Drop for ImmediateReplyFallback {
    fn drop(&mut self) {
        if !self.resolved
            && let Some(responder) = self.responder.take()
            && responder.correlation_id != 0
        {
            let _ = responder.sink.try_send_ask_nack(
                responder.correlation_id,
                framing::AskNackReason::Backpressure,
            );
        }
    }
}

/// Outcome of a `*_with_fallback` reply attempt that failed to send inline.
///
/// The two failure modes are not interchangeable: a claim that was already
/// taken by a sibling responder means a reply for this ask is already sent
/// or in flight, and retrying would send a duplicate on the same correlation
/// id. A rejected enqueue means this call owns the sole claim and the bytes
/// were never sent, so it is safe — and necessary — to retry.
pub enum TryReplyError {
    /// The single-use reply guard was already claimed by another responder
    /// for this ask. There is nothing to retry; the reply must be dropped.
    ClaimUnavailable(GossipError),
    /// This call claimed the guard, but the nonblocking enqueue was
    /// rejected. The fallback retains exclusive ownership and may retry.
    Enqueue(ImmediateReplyFallback),
}

impl TryReplyError {
    /// The underlying error, regardless of which case produced it.
    pub fn error(&self) -> &GossipError {
        match self {
            Self::ClaimUnavailable(error) => error,
            Self::Enqueue(fallback) => fallback.error(),
        }
    }
}

impl AskResponder {
    pub fn try_reply_lease(
        self,
        budget: &crate::ReplyDeliveryBudget,
        max_reply_bytes: usize,
    ) -> std::result::Result<crate::ReplyLease, crate::ReplyLeaseAdmissionError> {
        crate::reply_lease::reserve_for_responder(self, budget, max_reply_bytes, false)
    }

    pub(crate) fn claim_for_lease(&self) -> Result<()> {
        claim_reply(&self.reply_guard)
    }

    pub(crate) fn reply_observer_for_lease(&self) -> (Option<Arc<dyn AskReplyObserver>>, bool) {
        (self.reply_observer.clone(), self.observer_notified)
    }

    pub(crate) fn stream_handle_for_lease(&self) -> Result<Arc<LockFreeStreamHandle>> {
        match &self.sink {
            AskResponseSink::StreamHandle(handle) => Ok(Arc::clone(handle)),
            AskResponseSink::DeferredWriter(writer) => writer.stream_handle(),
        }
    }

    #[cfg(any(test, feature = "test-helpers"))]
    pub(crate) fn from_stream_handle(
        correlation_id: u32,
        stream_handle: Arc<LockFreeStreamHandle>,
        used: Arc<AtomicBool>,
    ) -> Self {
        Self::from_stream_handle_with_observer(correlation_id, stream_handle, used, None)
    }

    #[cfg(feature = "test-helpers")]
    pub fn from_stream_handle_for_test(
        correlation_id: u32,
        stream_handle: Arc<LockFreeStreamHandle>,
        used: Arc<AtomicBool>,
    ) -> Self {
        Self::from_stream_handle(correlation_id, stream_handle, used)
    }

    #[cfg(any(test, feature = "test-helpers"))]
    fn from_stream_handle_with_observer(
        correlation_id: u32,
        stream_handle: Arc<LockFreeStreamHandle>,
        used: Arc<AtomicBool>,
        reply_observer: Option<Arc<dyn AskReplyObserver>>,
    ) -> Self {
        let sink = AskResponseSink::StreamHandle(stream_handle);
        let reply_guard = Arc::new(AskReplyGuard {
            correlation_id,
            sink: sink.clone(),
            used: ReplyClaimFlag::Shared(used),
        });
        Self {
            correlation_id,
            sink,
            reply_guard,
            reply_observer,
            observer_notified: false,
        }
    }

    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn from_writer(
        correlation_id: u32,
        writer: Arc<ResponseWriter>,
        used: Arc<AtomicBool>,
    ) -> Self {
        Self::from_writer_with_observer(correlation_id, writer, used, None)
    }

    #[cfg(test)]
    fn from_writer_with_observer(
        correlation_id: u32,
        writer: Arc<ResponseWriter>,
        used: Arc<AtomicBool>,
        reply_observer: Option<Arc<dyn AskReplyObserver>>,
    ) -> Self {
        let sink = AskResponseSink::DeferredWriter(writer);
        let reply_guard = Arc::new(AskReplyGuard {
            correlation_id,
            sink: sink.clone(),
            used: ReplyClaimFlag::Shared(used),
        });
        Self {
            correlation_id,
            sink,
            reply_guard,
            reply_observer,
            observer_notified: false,
        }
    }

    pub fn correlation_id(&self) -> u32 {
        self.correlation_id
    }

    /// Emit a best-effort nonblocking `AskNack` if no reply has claimed this ask.
    pub(crate) fn try_nack(self, reason: framing::AskNackReason) -> Result<()> {
        claim_reply(&self.reply_guard)?;
        self.sink.try_send_ask_nack(self.correlation_id, reason)
    }

    pub async fn reply(mut self, response: Bytes) -> Result<()> {
        if response.len() > crate::MAX_STREAM_SIZE {
            return Err(GossipError::MessageTooLarge {
                size: response.len(),
                max: crate::MAX_STREAM_SIZE,
            });
        }
        claim_reply(&self.reply_guard)?;
        let observed = if self.reply_observer.is_some() && !self.observer_notified {
            Some(response.clone())
        } else {
            None
        };
        let mut nack_guard = AsyncReplyNackGuard::new(self.correlation_id, &self.sink);
        let mut stream_started = false;
        let result = self
            .sink
            .send_response_bytes_tracked(self.correlation_id, response, Some(&mut stream_started))
            .await;
        match result {
            Ok(()) => {
                nack_guard.disarm();
                drop(nack_guard);
                if let Some(observed) = observed {
                    self.notify_observer(&observed);
                }
                Ok(())
            }
            Err(error) => {
                if stream_started || matches!(error, GossipError::ConnectionClosed(_)) {
                    nack_guard.disarm();
                } else {
                    let reason = match &error {
                        GossipError::WriteQueueFull => framing::AskNackReason::Backpressure,
                        _ => error.ask_nack_reason(),
                    };
                    nack_guard.set_reason(reason);
                }
                Err(error)
            }
        }
    }

    pub async fn reply_bytes(self, response: Bytes) -> Result<()> {
        self.reply(response).await
    }

    /// A rejected enqueue still consumes the reply claim, so the response is
    /// lost if the caller does not retry from the returned error. A best-effort
    /// nonblocking `AskNack` is emitted on enqueue failure so callers without a
    /// timeout do not hang indefinitely. Use
    /// [`Self::try_reply_bytes_with_fallback`] when the caller needs an
    /// exclusive retry or fallback path.
    pub fn try_reply_bytes(mut self, response: Bytes) -> Result<()> {
        let prevalidated_header = self
            .sink
            .validate_nonblocking_payload(self.correlation_id, response.len())?;
        claim_reply(&self.reply_guard)?;
        let observed = if self.reply_observer.is_some() && !self.observer_notified {
            Some(response.clone())
        } else {
            None
        };
        match self.sink.try_send_response_bytes_with_header(
            self.correlation_id,
            prevalidated_header,
            response,
        ) {
            Ok(()) => {
                if let Some(observed) = observed {
                    self.notify_observer(&observed);
                }
                Ok(())
            }
            Err(error) => {
                self.emit_best_effort_nack_for_error(&error);
                Err(error)
            }
        }
    }

    /// Try the ordinary nonblocking queue, distinguishing a claim already
    /// held by a sibling responder (nothing to retry — drop it) from a
    /// rejected enqueue while this call owns the claim (retryable via the
    /// returned fallback, which cannot be raced by a sibling).
    pub fn try_reply_bytes_with_fallback(
        mut self,
        response: Bytes,
    ) -> std::result::Result<(), TryReplyError> {
        if response.len() > crate::MAX_STREAM_SIZE {
            return Err(TryReplyError::ClaimUnavailable(
                GossipError::MessageTooLarge {
                    size: response.len(),
                    max: crate::MAX_STREAM_SIZE,
                },
            ));
        }
        if let Err(error) = claim_reply(&self.reply_guard) {
            return Err(TryReplyError::ClaimUnavailable(error));
        }
        let observed = if self.reply_observer.is_some() && !self.observer_notified {
            Some(response.clone())
        } else {
            None
        };
        match self
            .sink
            .try_send_response_bytes(self.correlation_id, response)
        {
            Ok(()) => {
                if let Some(observed) = observed {
                    self.notify_observer(&observed);
                }
                Ok(())
            }
            Err(error) => Err(TryReplyError::Enqueue(
                ImmediateReplyFallback::from_claimed_responder(self, error),
            )),
        }
    }

    /// Reply through the ordinary queue with a hard delivery guarantee: if
    /// this call wins the single-use claim, the reply is either sent
    /// inline or, on a rejected enqueue, retried through the awaitable,
    /// backpressured response path before this call returns. There is no
    /// state in which this call holds the claim but the reply is neither
    /// sent nor retried.
    ///
    /// Returns `Err` only when a sibling responder already held the claim
    /// (nothing for this call to do — delivery is that sibling's
    /// responsibility under the same guarantee) or when the connection is
    /// gone.
    pub async fn reply_bytes_guaranteed(self, response: Bytes) -> Result<()> {
        match self.try_reply_bytes_with_fallback(response.clone()) {
            Ok(()) => Ok(()),
            Err(TryReplyError::ClaimUnavailable(error)) => Err(error),
            Err(TryReplyError::Enqueue(fallback)) => fallback.reply_bytes(response).await,
        }
    }

    /// Try to reply through the connection's immediate nonblocking queue.
    ///
    /// This is intended for small control-plane responses whose delivery must
    /// not be starved by ordinary gossip/control traffic. It still never
    /// awaits or creates a detached task. A rejected enqueue still consumes
    /// the reply claim, preserving at-most-once ownership across sibling
    /// responders. Use [`Self::try_reply_bytes_immediate_with_fallback`] when
    /// the caller needs an exclusive retry or fallback path.
    pub fn try_reply_bytes_immediate(mut self, response: Bytes) -> Result<()> {
        let prevalidated_header = self
            .sink
            .validate_nonblocking_payload(self.correlation_id, response.len())?;
        claim_reply(&self.reply_guard)?;
        let observed = if self.reply_observer.is_some() && !self.observer_notified {
            Some(response.clone())
        } else {
            None
        };
        match self.sink.try_send_response_bytes_immediate_with_header(
            self.correlation_id,
            prevalidated_header,
            response,
        ) {
            Ok(()) => {
                if let Some(observed) = observed {
                    self.notify_observer(&observed);
                }
                Ok(())
            }
            Err(error) => {
                self.emit_best_effort_nack_for_error(&error);
                Err(error)
            }
        }
    }

    /// Try the reserved immediate queue, distinguishing a claim already held
    /// by a sibling responder (nothing to retry — drop it) from a rejected
    /// enqueue while this call owns the claim (retryable via the returned
    /// fallback, which cannot be raced by a sibling).
    pub fn try_reply_bytes_immediate_with_fallback(
        mut self,
        response: Bytes,
    ) -> std::result::Result<(), TryReplyError> {
        if response.len() > crate::MAX_STREAM_SIZE {
            return Err(TryReplyError::ClaimUnavailable(
                GossipError::MessageTooLarge {
                    size: response.len(),
                    max: crate::MAX_STREAM_SIZE,
                },
            ));
        }
        if let Err(error) = claim_reply(&self.reply_guard) {
            return Err(TryReplyError::ClaimUnavailable(error));
        }
        let observed = if self.reply_observer.is_some() && !self.observer_notified {
            Some(response.clone())
        } else {
            None
        };
        match self
            .sink
            .try_send_response_bytes_immediate(self.correlation_id, response)
        {
            Ok(()) => {
                if let Some(observed) = observed {
                    self.notify_observer(&observed);
                }
                Ok(())
            }
            Err(error) => Err(TryReplyError::Enqueue(
                ImmediateReplyFallback::from_claimed_responder(self, error),
            )),
        }
    }

    pub async fn reply_typed<M>(mut self, value: &M) -> Result<()>
    where
        M: crate::typed::WireEncode,
    {
        let payload = crate::typed::encode_typed_pooled(value)?;
        let (payload, prefix, payload_len) = crate::typed::typed_payload_parts::<M>(payload);
        if payload_len > crate::MAX_STREAM_SIZE {
            return Err(GossipError::MessageTooLarge {
                size: payload_len,
                max: crate::MAX_STREAM_SIZE,
            });
        }
        claim_reply(&self.reply_guard)?;
        let observed = if self.reply_observer.is_some() && !self.observer_notified {
            Some((
                prefix,
                ReplyPayloadRef::new(None, payload.chunk(), payload.chunk().len()).to_bytes(),
            ))
        } else {
            None
        };
        let mut nack_guard = AsyncReplyNackGuard::new(self.correlation_id, &self.sink);
        let result = self
            .sink
            .send_response_pooled(self.correlation_id, payload, prefix, payload_len)
            .await;
        match result {
            Ok(()) => {
                nack_guard.disarm();
                drop(nack_guard);
                if let Some((observed_prefix, observed_body)) = observed {
                    self.notify_observer_parts(
                        observed_prefix.as_ref().map(|p| p.as_slice()),
                        observed_body.as_ref(),
                        payload_len,
                    );
                }
                Ok(())
            }
            Err(error) => {
                if matches!(error, GossipError::ConnectionClosed(_)) {
                    nack_guard.disarm();
                } else {
                    let reason = match &error {
                        GossipError::WriteQueueFull => framing::AskNackReason::Backpressure,
                        _ => error.ask_nack_reason(),
                    };
                    nack_guard.set_reason(reason);
                }
                Err(error)
            }
        }
    }

    #[inline]
    fn emit_best_effort_nack_for_error(&self, error: &GossipError) {
        if self.correlation_id == 0 {
            return;
        }
        let reason = match error {
            GossipError::WriteQueueFull => framing::AskNackReason::Backpressure,
            _ => error.ask_nack_reason(),
        };
        let _ = self.sink.try_send_ask_nack(self.correlation_id, reason);
    }

    #[inline]
    fn notify_observer(&mut self, response: &Bytes) {
        self.notify_observer_parts(None, response.as_ref(), response.len());
    }

    #[inline]
    fn notify_observer_parts(&mut self, prefix: Option<&[u8]>, payload: &[u8], len: usize) {
        if len <= crate::MAX_STREAM_SIZE
            && !self.observer_notified
            && let Some(observer) = &self.reply_observer
        {
            observer.reply_claimed_borrowed(ReplyPayloadRef::new(prefix, payload, len));
            self.observer_notified = true;
        }
    }
}

impl std::fmt::Debug for AskResponder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AskResponder")
            .field("correlation_id", &self.correlation_id)
            .finish()
    }
}

#[cfg(test)]
mod contract_tests {
    use super::AskResponder;
    use bytes::Bytes;

    // Authority-voter replies must have an explicit immediate, nonblocking
    // response path so a saturated ordinary control queue cannot starve the
    // quorum round-trip.
    #[allow(dead_code)]
    fn immediate_reply_api_is_available(responder: AskResponder) {
        let _ = responder.try_reply_bytes_immediate(Bytes::new());
    }
}

pub(crate) struct ResponseWriter {
    addr: SocketAddr,
    stream_handle: ArcSwapOption<LockFreeStreamHandle>,
}

impl ResponseWriter {
    pub(crate) fn new(addr: SocketAddr) -> Self {
        Self {
            addr,
            stream_handle: ArcSwapOption::empty(),
        }
    }

    pub(crate) fn bind_stream_handle(&self, stream_handle: Arc<LockFreeStreamHandle>) {
        self.stream_handle.store(Some(stream_handle));
    }

    pub(crate) fn stream_handle(&self) -> Result<Arc<LockFreeStreamHandle>> {
        self.stream_handle.load_full().ok_or_else(|| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::NotConnected,
                format!("response stream handle is not available for {}", self.addr),
            ))
        })
    }

    async fn send_response_bytes_tracked(
        &self,
        correlation_id: u32,
        payload: Bytes,
        stream_started: Option<&mut bool>,
    ) -> Result<()> {
        self.stream_handle()?
            .send_response_auto_bytes_tracked(correlation_id, payload, stream_started)
            .await
    }

    fn try_send_response_bytes(&self, correlation_id: u32, payload: Bytes) -> Result<()> {
        let stream_handle = self.stream_handle()?;
        reject_oversize_for_nonblocking_lane(&stream_handle, payload.len())?;
        let header = framing::try_write_ask_response_header(
            crate::MessageType::Response,
            correlation_id,
            payload.len(),
        )?;
        stream_handle.write_header_and_payload_control_inline_nonblocking(header, 16, payload)
    }

    fn try_send_response_bytes_immediate(&self, correlation_id: u32, payload: Bytes) -> Result<()> {
        let stream_handle = self.stream_handle()?;
        reject_oversize_for_nonblocking_lane(&stream_handle, payload.len())?;
        let header = framing::try_write_ask_response_header(
            crate::MessageType::Response,
            correlation_id,
            payload.len(),
        )?;
        stream_handle
            .write_header_and_payload_control_inline_immediate_nonblocking(header, 16, payload)
    }

    async fn send_response_pooled(
        &self,
        correlation_id: u32,
        payload: crate::typed::PooledPayload,
        prefix: Option<[u8; 16]>,
        payload_len: usize,
    ) -> Result<()> {
        let stream_handle = self.stream_handle()?;
        send_pooled_via_stream_handle(&stream_handle, correlation_id, payload, prefix, payload_len)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::connection_pool::{BufferConfig, ChannelId};
    use std::sync::Mutex;
    use tokio::io::AsyncReadExt;

    #[derive(Default)]
    pub(super) struct RecordingReplyObserver {
        pub(super) payloads: Mutex<Vec<Bytes>>,
    }

    impl AskReplyObserver for RecordingReplyObserver {
        fn reply_claimed(&self, payload: Bytes) {
            self.payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(payload);
        }
    }

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
    struct ObservedTypedReply {
        value: u64,
    }
    crate::wire_type!(ObservedTypedReply, "ask_responder::ObservedTypedReply");

    #[test]
    fn ask_context_exposes_authenticated_peer_id() {
        let peer_id = crate::KeyPair::new_for_testing("ask-context-peer").peer_id();
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12345".parse().unwrap()));
        let context = AskContext::from_writer_with_request_id(7, &writer, Some(&peer_id), Some(42));

        assert_eq!(context.correlation_id(), 7);
        assert_eq!(context.request_id(), Some(42));
        assert_eq!(context.authenticated_peer_id(), Some(&peer_id));
    }

    #[test]
    fn tell_context_exposes_authenticated_peer_id() {
        let peer_id = crate::KeyPair::new_for_testing("tell-context-peer").peer_id();
        let context = TellContext::new(Some(&peer_id));

        assert_eq!(context.authenticated_peer_id(), Some(&peer_id));
    }

    #[tokio::test]
    async fn legacy_owned_reply_observer_remains_source_compatible_and_one_shot() {
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12349".parse().unwrap()));
        let (io, _peer) = tokio::io::duplex(4096);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12349".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let handle = Arc::new(handle);
        writer.bind_stream_handle(Arc::clone(&handle));

        let observer = Arc::new(RecordingReplyObserver::default());
        let context = AskContext::from_writer(14, &writer, None)
            .with_reply_observer(Arc::clone(&observer) as Arc<dyn AskReplyObserver>);

        let first_result = context
            .responder()
            .try_reply_bytes(Bytes::from_static(b"reply"));
        assert!(first_result.is_ok());

        let duplicate_result = context
            .responder()
            .try_reply_bytes(Bytes::from_static(b"again"));
        assert!(is_duplicate(&duplicate_result));

        {
            let payloads = observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            assert_eq!(payloads.as_slice(), [Bytes::from_static(b"reply")]);
        }

        handle.shutdown();
        let _ = writer_task.await;
    }

    #[tokio::test]
    async fn reply_observer_copies_pooled_typed_wire_payload() {
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12350".parse().unwrap()));
        let unbound_observer = Arc::new(RecordingReplyObserver::default());
        let unbound_ctx = AskContext::from_writer(15, &writer, None)
            .with_reply_observer(Arc::clone(&unbound_observer) as Arc<dyn AskReplyObserver>);
        let reply = ObservedTypedReply { value: 7 };

        // REM-ASK-P1-02: when send fails (unbound writer), the observer must
        // NOT be notified with an uncommitted payload.
        let result = unbound_ctx.responder().reply_typed(&reply).await;
        assert!(result.is_err());
        assert!(
            unbound_observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "failed reply_typed must not notify observer"
        );

        // Once bound to a live stream, reply_typed succeeds and delivers the
        // complete type-prefixed wire payload to the observer.
        let (io, _peer) = tokio::io::duplex(4096);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12350".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let handle = Arc::new(handle);
        writer.bind_stream_handle(Arc::clone(&handle));

        let observer = Arc::new(RecordingReplyObserver::default());
        let context = AskContext::from_writer(15, &writer, None)
            .with_reply_observer(Arc::clone(&observer) as Arc<dyn AskReplyObserver>);
        context
            .responder()
            .reply_typed(&reply)
            .await
            .expect("bound reply_typed must succeed");

        {
            let payloads = observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let encoded = crate::typed::encode_typed_pooled(&reply).unwrap();
            let (payload, prefix, _) =
                crate::typed::typed_payload_parts::<ObservedTypedReply>(encoded);
            let expected = pooled_payload_into_bytes(prefix, payload);
            assert_eq!(payloads.as_slice(), [expected]);
        }

        handle.shutdown();
        let _ = writer_task.await;
    }

    #[test]
    fn ask_context_immediate_path_does_not_initialize_reply_guard() {
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12370".parse().unwrap()));
        let guard_slot = AskContextGuardSlot::new();
        let context =
            AskContext::from_writer_with_guard_slot(77, &writer, None, Some(123), &guard_slot);
        assert_eq!(context.correlation_id(), 77);
        assert_eq!(context.request_id(), Some(123));
        assert!(
            !guard_slot.is_initialized(),
            "immediate path must not allocate AskReplyGuard"
        );
        drop(context);
        assert!(
            !guard_slot.is_initialized(),
            "dropping unused AskContext must not allocate AskReplyGuard"
        );
        assert!(
            guard_slot.claim_for_sync_disposition(),
            "unused slot must allow sync disposition with zero allocations"
        );
    }

    #[tokio::test]
    async fn ask_context_guard_slot_disarms_dropped_responder_for_immediate_return() {
        let (io, mut peer) = tokio::io::duplex(4096);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12371".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let handle = Arc::new(handle);
        let guard_slot = AskContextGuardSlot::new();
        let context =
            AskContext::from_stream_handle_with_guard_slot(78, &handle, None, None, &guard_slot);
        let responder = context.responder();
        assert!(guard_slot.is_initialized());
        // Simulate handler minting & dropping a responder before returning an
        // Immediate disposition (UP-1). Because `guard_slot` stays on the
        // caller's stack, `AskReplyGuard::drop` does NOT fire before
        // `claim_for_sync_disposition`.
        drop(responder);
        drop(context);
        assert!(
            guard_slot.claim_for_sync_disposition(),
            "immediate return must win the single reply token and disarm AskReplyGuard"
        );
        drop(guard_slot);

        // No spurious AskNack should have been written to the peer.
        let mut buf = [0u8; 64];
        let read =
            tokio::time::timeout(std::time::Duration::from_millis(50), peer.read(&mut buf)).await;
        assert!(
            read.is_err(),
            "disarmed AskReplyGuard must not emit AskNack on the wire"
        );

        handle.shutdown();
        let _ = writer_task.await;
    }

    #[tokio::test]
    async fn cancelled_async_reply_emits_nack_and_skips_observer() {
        let (io, mut peer) = tokio::io::duplex(64 * 1024);
        let buffer_config = BufferConfig::default().with_write_queue_capacity(128);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12372".parse().unwrap(),
            ChannelId::TellAsk,
            buffer_config,
            None,
            None,
        );
        let handle = Arc::new(handle);

        // Saturate the ordinary write queue so `reply(...).await` parks on
        // backpressure after claiming the single-use reply token.
        let mut filled = 0u32;
        loop {
            let filler = AskResponder::from_stream_handle(
                8_000 + filled,
                Arc::clone(&handle),
                Arc::new(AtomicBool::new(false)),
            );
            match filler.try_reply_bytes(Bytes::from_static(b"fill")) {
                Ok(()) => filled += 1,
                Err(_) => break,
            }
            assert!(filled < 4096);
        }

        let observer = Arc::new(RecordingReplyObserver::default());
        let context = AskContext::from_stream_handle_with_request_id(88, &handle, None, None)
            .with_reply_observer(Arc::clone(&observer) as Arc<dyn AskReplyObserver>);
        {
            let fut = context
                .responder()
                .reply(Bytes::from_static(b"cancelled-async-reply"));
            tokio::pin!(fut);
            let waker = futures::task::noop_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(
                matches!(fut.as_mut().poll(&mut cx), std::task::Poll::Pending),
                "reply on saturated queue must park on Pending"
            );
            // Dropping `fut` here simulates task cancellation mid-await.
        }
        drop(context);

        assert!(
            observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "cancelled async reply must not notify AskReplyObserver"
        );

        let expected_nack =
            crate::framing::write_ask_nack_header(88, crate::framing::AskNackReason::HandlerError);
        let mut received = Vec::new();
        let mut buf = [0u8; 4096];
        let read_done = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                match tokio::time::timeout(
                    std::time::Duration::from_millis(100),
                    peer.read(&mut buf),
                )
                .await
                {
                    Ok(Ok(0)) | Ok(Err(_)) => break,
                    Ok(Ok(n)) => received.extend_from_slice(&buf[..n]),
                    Err(_) if !received.is_empty() => break,
                    Err(_) => {}
                }
            }
        })
        .await;
        assert!(read_done.is_ok(), "timed out draining peer frames");
        let nack_count = received
            .windows(expected_nack.len())
            .filter(|w| *w == expected_nack)
            .count();
        assert_eq!(
            nack_count, 1,
            "cancelled async reply must emit exactly one AskNack(HandlerError)"
        );

        handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), writer_task).await;
    }

    fn is_duplicate(result: &Result<()>) -> bool {
        matches!(
            result,
            Err(GossipError::Network(e)) if e.kind() == std::io::ErrorKind::AlreadyExists
        )
    }

    #[test]
    fn second_reply_for_same_ask_is_rejected() {
        // ACTOR_REM_2 R15: responders minted from one AskContext (and their
        // clones) share a single-use guard, so only the first reply may reach
        // the wire — a duplicate Response frame could otherwise complete an
        // unrelated ask once the connection's correlation id wraps.
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12346".parse().unwrap()));
        let context = AskContext::from_writer(7, &writer, None);

        // Two independent responders from the same context.
        let first = context.responder();
        let second = context.responder();

        // The first claims the guard (the send itself only fails here because no
        // stream handle is bound in this unit test — the guard is still taken).
        let first_result = first.try_reply_bytes(Bytes::from_static(b"a"));
        let second_result = second.try_reply_bytes(Bytes::from_static(b"b"));

        assert!(
            !is_duplicate(&first_result),
            "first reply must not be treated as a duplicate: {first_result:?}"
        );
        assert!(
            is_duplicate(&second_result),
            "second reply from a sibling responder must be rejected: {second_result:?}"
        );

        // A clone of a responder shares the guard too.
        let ctx2 = AskContext::from_writer(9, &writer, None);
        let responder = ctx2.responder();
        let clone = responder.clone();
        let _ = responder.try_reply_bytes(Bytes::from_static(b"x"));
        let clone_result = clone.try_reply_bytes(Bytes::from_static(b"y"));
        assert!(
            is_duplicate(&clone_result),
            "a clone must not send a second reply: {clone_result:?}"
        );
    }

    #[test]
    fn rejected_immediate_reply_retains_exclusive_fallback_ownership() {
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12347".parse().unwrap()));
        let context = AskContext::from_writer(11, &writer, None);

        let immediate = context.responder();
        let sibling = context.responder();
        let immediate_result = immediate.try_reply_bytes_immediate(Bytes::from_static(b"fast"));
        assert!(
            !is_duplicate(&immediate_result),
            "the owner sees the underlying enqueue failure, not a duplicate"
        );
        assert!(
            is_duplicate(&sibling.try_reply_bytes(Bytes::from_static(b"sibling"))),
            "a rejected immediate enqueue must not release ownership to a sibling"
        );

        let retry_context = AskContext::from_writer(12, &writer, None);
        let retry_sibling = retry_context.responder();
        let fallback = match retry_context
            .responder()
            .try_reply_bytes_immediate_with_fallback(Bytes::from_static(b"fast"))
        {
            Ok(()) => panic!("unbound writer must reject immediate enqueue"),
            Err(TryReplyError::ClaimUnavailable(error)) => {
                panic!("this call owns the claim, not a stale sibling: {error:?}")
            }
            Err(TryReplyError::Enqueue(fallback)) => fallback,
        };
        assert!(
            is_duplicate(&retry_sibling.try_reply_bytes(Bytes::from_static(b"sibling"))),
            "fallback ownership must remain exclusive to the original responder"
        );
        let retry_result = fallback.try_reply_bytes(Bytes::from_static(b"fallback"));
        assert!(
            !is_duplicate(&retry_result),
            "the original owner may choose a nonblocking fallback path"
        );
    }

    /// A sibling responder whose reply arrives after another sibling already
    /// claimed the shared guard must see `ClaimUnavailable`, never `Enqueue` —
    /// otherwise a caller that retries every `Err` through the fallback path
    /// would send a duplicate response for an ask that was already answered.
    #[tokio::test]
    async fn lease_transfer_does_not_re_notify_observer() {
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12351".parse().unwrap()));
        let observer = Arc::new(RecordingReplyObserver::default());
        let context = AskContext::from_writer(16, &writer, None)
            .with_reply_observer(Arc::clone(&observer) as Arc<dyn AskReplyObserver>);
        let fallback = match context
            .responder()
            .try_reply_bytes_with_fallback(Bytes::from_static(b"first"))
        {
            Err(TryReplyError::Enqueue(fallback)) => fallback,
            Ok(()) => panic!("an unbound writer must reject the initial enqueue"),
            Err(TryReplyError::ClaimUnavailable(error)) => {
                panic!("the responder should own the claim: {error:?}")
            }
        };

        let (io, _peer) = tokio::io::duplex(4096);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12352".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        writer.bind_stream_handle(Arc::new(handle));
        let budget =
            crate::ReplyDeliveryBudget::new(1, 32, crate::ReplyPayload::from_static(b"cancelled"))
                .unwrap();
        let lease = fallback.try_into_reply_lease(&budget, 9).unwrap();
        lease
            .try_reply_bytes(crate::ReplyPayload::from_static(b"second"))
            .unwrap();
        assert_eq!(
            observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .len(),
            1,
            "transferring an already-observed fallback into a lease must not notify twice"
        );

        writer.stream_handle().unwrap().shutdown();
        let _ = writer_task.await;
    }

    #[tokio::test]
    async fn polled_reply_future_drop_cancels_after_publication() {
        let (io, _peer) = tokio::io::duplex(4096);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12353".parse().expect("test address"),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let handle = Arc::new(handle);
        let budget =
            crate::ReplyDeliveryBudget::new(1, 32, crate::ReplyPayload::from_static(b"cancelled"))
                .expect("valid budget");
        let lease = AskResponder::from_stream_handle(
            17,
            Arc::clone(&handle),
            Arc::new(AtomicBool::new(false)),
        )
        .try_reply_lease(&budget, 9)
        .expect("lease admission");
        let record = Arc::clone(&lease.record);
        {
            let future = lease.reply_bytes(crate::ReplyPayload::from_static(b"reply"));
            tokio::pin!(future);
            let waker = futures::task::noop_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(matches!(
                future.as_mut().poll(&mut cx),
                std::task::Poll::Pending
            ));
            assert!(
                record.normal_payload().is_some(),
                "poll must publish before waiting"
            );
        }
        assert!(
            record.is_cancelled(),
            "dropping a polled reply must cancel the lease"
        );

        handle.shutdown();
        let _ = writer_task.await;
    }

    #[tokio::test]
    async fn polled_reply_lease_drop_does_not_notify_observer() {
        let (io, mut peer) = tokio::io::duplex(4096);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12354".parse().expect("test address"),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let handle = Arc::new(handle);
        let budget =
            crate::ReplyDeliveryBudget::new(1, 32, crate::ReplyPayload::from_static(b"cancelled"))
                .expect("valid budget");

        // Case 1: cancelling ReplyLease::reply_bytes mid-await must NOT fire
        // AskReplyObserver (REM-ASK-P1-02).
        let cancelled_observer = Arc::new(RecordingReplyObserver::default());
        let cancelled_ctx = AskContext::from_stream_handle_with_request_id(18, &handle, None, None)
            .with_reply_observer(Arc::clone(&cancelled_observer) as Arc<dyn AskReplyObserver>);
        let lease = cancelled_ctx
            .responder()
            .try_reply_lease(&budget, 16)
            .expect("lease admission");
        let record = Arc::clone(&lease.record);
        {
            let future = lease.reply_bytes(crate::ReplyPayload::from_static(b"uncommitted"));
            tokio::pin!(future);
            let waker = futures::task::noop_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            assert!(matches!(
                future.as_mut().poll(&mut cx),
                std::task::Poll::Pending
            ));
            assert!(
                cancelled_observer
                    .payloads
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_empty(),
                "observer must not be notified before wait_complete succeeds"
            );
        }
        assert!(record.is_cancelled());
        assert!(
            cancelled_observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "cancelled ReplyLease::reply_bytes must never notify AskReplyObserver"
        );

        // Drain the cancelled terminal frame from the duplex so the budget permit returns.
        let mut drain_buf = [0u8; 256];
        let _ = tokio::time::timeout(std::time::Duration::from_secs(1), peer.read(&mut drain_buf))
            .await;

        // Case 2: a completed ReplyLease::reply_bytes DOES notify AskReplyObserver once.
        let ok_observer = Arc::new(RecordingReplyObserver::default());
        let ok_ctx = AskContext::from_stream_handle_with_request_id(19, &handle, None, None)
            .with_reply_observer(Arc::clone(&ok_observer) as Arc<dyn AskReplyObserver>);
        let ok_lease = ok_ctx
            .responder()
            .try_reply_lease(&budget, 16)
            .expect("lease admission after drain");
        let drain_task = tokio::spawn(async move {
            let mut buf = [0u8; 256];
            let _ =
                tokio::time::timeout(std::time::Duration::from_secs(2), peer.read(&mut buf)).await;
        });
        ok_lease
            .reply_bytes(crate::ReplyPayload::from_static(b"committed"))
            .await
            .expect("completed reply_bytes must succeed");
        let _ = drain_task.await;
        assert_eq!(
            ok_observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_slice(),
            [Bytes::from_static(b"committed")]
        );

        handle.shutdown();
        let _ = writer_task.await;
    }

    #[test]
    fn claim_already_taken_by_sibling_is_not_an_enqueue_fallback() {
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12348".parse().unwrap()));
        let context = AskContext::from_writer(13, &writer, None);

        let first = context.responder();
        let second = context.responder();

        // First reply claims the shared guard (its send fails only because no
        // stream handle is bound in this unit test).
        let _ = first.try_reply_bytes_with_fallback(Bytes::from_static(b"first"));

        match second.try_reply_bytes_with_fallback(Bytes::from_static(b"second")) {
            Ok(()) => panic!("a claim already held by a sibling must not succeed"),
            Err(TryReplyError::Enqueue(_)) => panic!(
                "a claim already held by a sibling must not be reported as a \
                 retryable enqueue rejection — that would let a caller resend \
                 a duplicate reply"
            ),
            Err(TryReplyError::ClaimUnavailable(error)) => {
                assert!(
                    is_duplicate(&Err(error)),
                    "expected the duplicate-claim error"
                );
            }
        }
    }
}

/// R-E (P1): PR #152 (R-9) gated only the `Bytes` deferred-reply paths
/// (`send_response_auto`/`send_response_auto_bytes`) with a streaming
/// threshold + MAX_STREAM_SIZE check. The typed/pooled deferred-reply path
/// (`AskResponder::reply_typed` -> `send_response_pooled`) still wrote one
/// inline Response frame unconditionally, so a typed reply above the peer's
/// `max_message_size` tore the connection down, and a typed reply >= 2^27
/// bytes panicked `checked_body_len`'s `.expect` in the replying task.
#[cfg(test)]
mod size_gate_tests {
    use super::*;
    use crate::connection_pool::{BufferConfig, ChannelId, LockFreeStreamHandle};
    use tokio::io::AsyncReadExt;

    #[derive(rkyv::Archive, rkyv::Serialize, rkyv::Deserialize, Debug, PartialEq)]
    struct BigReply {
        data: Vec<u8>,
    }
    crate::wire_type!(BigReply, "ask_responder::size_gate_tests::BigReply");

    /// A typed deferred reply above the streaming threshold must be
    /// auto-streamed (StreamResponseStart), not written as one inline
    /// Response frame — mirroring `send_response_auto_bytes` (R-9).
    #[tokio::test]
    async fn qa_re_large_typed_reply_streams_not_inlines() {
        let (client, mut peer) = tokio::io::duplex(8 * 1024);
        let (stream_handle, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9990".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let stream_handle = Arc::new(stream_handle);
        let used = Arc::new(AtomicBool::new(false));
        let responder = AskResponder::from_stream_handle(42, stream_handle.clone(), used);

        // Above the default ~1MB streaming threshold, well under MAX_STREAM_SIZE.
        let big = BigReply {
            data: vec![0u8; 2 * 1024 * 1024],
        };
        responder.reply_typed(&big).await.unwrap();

        let mut ctrl = [0u8; crate::framing::LENGTH_PREFIX_LEN];
        peer.read_exact(&mut ctrl).await.unwrap();
        let kind = crate::framing::decode_control(ctrl).unwrap().kind;
        assert_eq!(
            kind,
            crate::framing::WireKind::StreamResponseStart,
            "large typed reply must stream (R-E), not emit an inline Response frame"
        );

        stream_handle.shutdown();
        drop(peer);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// A typed deferred reply at/above 2^27 bytes (the V5 27-bit frame body
    /// length limit) must return `MessageTooLarge`, never panic
    /// `checked_body_len`'s `.expect` in the replying task.
    #[tokio::test]
    async fn qa_re_typed_reply_at_2_27_bytes_errors_not_panics() {
        let (client, _peer) = tokio::io::duplex(8 * 1024);
        let (stream_handle, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9991".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let stream_handle = Arc::new(stream_handle);
        let used = Arc::new(AtomicBool::new(false));
        let responder = AskResponder::from_stream_handle(43, stream_handle.clone(), used);

        // >= 2^27 bytes (also > MAX_STREAM_SIZE).
        let huge = BigReply {
            data: vec![0u8; (1usize << 27) + 4096],
        };
        let err = responder.reply_typed(&huge).await.unwrap_err();
        assert!(
            matches!(err, crate::GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );

        stream_handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// A handle whose `max_message_size` (via `ReadContext`) sits far below
    /// the default streaming threshold (~1 MiB, from `BufferConfig::default`)
    /// -- every reply built from it below is well under the streaming
    /// threshold and `MAX_STREAM_SIZE`, so it takes the inline branch, not
    /// `stream_response_bytes`.
    fn small_message_stream_handle(
        port: u16,
        max_message_size: usize,
    ) -> (
        Arc<LockFreeStreamHandle>,
        tokio::task::JoinHandle<()>,
        tokio::io::DuplexStream,
    ) {
        let (client, peer) = tokio::io::duplex(8 * 1024);
        let read_context = crate::connection_pool::ReadContext {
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
        };
        let (stream_handle, task, _) = LockFreeStreamHandle::new(
            client,
            format!("127.0.0.1:{port}").parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            Some(read_context),
        );
        let stream_handle = Arc::new(stream_handle);
        assert!(
            max_message_size < stream_handle.streaming_threshold(),
            "test setup: max_message_size must sit below the streaming \
             threshold so the reply below takes the inline path"
        );
        (stream_handle, task, peer)
    }

    /// PR #183 review, round 3: a typed reply that genuinely cannot be sent
    /// at all -- at or above `MAX_STREAM_SIZE`, so not even streaming can
    /// deliver it -- must still be rejected locally with `MessageTooLarge`.
    /// (A payload merely too big for the inline branch but still streamable
    /// must not be: see
    /// `qa_re_pooled_reply_streams_when_inline_would_exceed_max_message_size`.)
    #[tokio::test]
    async fn qa_re_pooled_reply_over_max_stream_size_is_still_rejected() {
        let max_message_size = 64;
        let (stream_handle, task, _peer) = small_message_stream_handle(9993, max_message_size);
        let used = Arc::new(AtomicBool::new(false));
        let responder = AskResponder::from_stream_handle(44, stream_handle.clone(), used);

        let huge = BigReply {
            data: vec![0u8; crate::MAX_STREAM_SIZE + 1],
        };
        let err = responder.reply_typed(&huge).await.unwrap_err();
        assert!(
            matches!(err, crate::GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );

        stream_handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// Same gap, the nonblocking `Bytes` reply lane
    /// (`try_reply_bytes` -> `try_send_response_bytes`): its own
    /// `reject_oversize_for_nonblocking_lane` pre-check only compares
    /// against the streaming threshold.
    #[tokio::test]
    async fn qa_re_nonblocking_bytes_reply_over_max_message_size_is_rejected() {
        let max_message_size = 64;
        let (stream_handle, task, _peer) = small_message_stream_handle(9994, max_message_size);
        let used = Arc::new(AtomicBool::new(false));
        let responder = AskResponder::from_stream_handle(45, stream_handle.clone(), used);

        let payload_len = max_message_size - crate::framing::ASK_RESPONSE_HEADER_LEN + 1;
        let err = responder
            .try_reply_bytes(Bytes::from(vec![0u8; payload_len]))
            .unwrap_err();
        assert!(
            matches!(err, crate::GossipError::MessageTooLarge { .. }),
            "expected MessageTooLarge, got {err:?}"
        );

        stream_handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// PR #183 review, round 3: a typed reply comfortably under the
    /// streaming threshold but whose inline-encoded size would exceed
    /// `max_message_size` must still be delivered by streaming, not
    /// refused -- mirrors
    /// `LockFreeStreamHandle::auto_response_streams_when_inline_would_exceed_max_message_size`
    /// for the pooled reply path.
    #[tokio::test]
    async fn qa_re_pooled_reply_streams_when_inline_would_exceed_max_message_size() {
        let max_message_size = 128;
        let (stream_handle, task, mut peer) = small_message_stream_handle(9995, max_message_size);
        let used = Arc::new(AtomicBool::new(false));
        let responder = AskResponder::from_stream_handle(46, stream_handle.clone(), used);

        let payload_len = max_message_size;
        assert!(
            crate::framing::ASK_RESPONSE_HEADER_LEN + payload_len > max_message_size,
            "test setup: payload must not fit inline under max_message_size"
        );
        let big = BigReply {
            data: vec![7u8; payload_len],
        };
        responder
            .reply_typed(&big)
            .await
            .expect("a reply streaming can deliver must not be refused");

        let mut ctrl = [0u8; crate::framing::LENGTH_PREFIX_LEN];
        tokio::io::AsyncReadExt::read_exact(&mut peer, &mut ctrl)
            .await
            .unwrap();
        let kind = crate::framing::decode_control(ctrl).unwrap().kind;
        assert_eq!(
            kind,
            crate::framing::WireKind::StreamResponseStart,
            "must stream, not attempt (and fail) an inline Response frame"
        );

        stream_handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// REMOTE-2 (fail-first): rejecting an oversize payload in `try_reply_bytes`
    /// must happen BEFORE claiming `used`, so a sibling responder retains the
    /// capability and the observer is not notified for the rejected payload.
    #[tokio::test]
    async fn qa_remote2_oversize_nonblocking_reply_preserves_capability() {
        let max_message_size = 64;
        let (stream_handle, task, mut peer) = small_message_stream_handle(9996, max_message_size);
        let observer = Arc::new(super::tests::RecordingReplyObserver::default());
        let context =
            AskContext::from_stream_handle_with_request_id(47, &stream_handle, None, None)
                .with_reply_observer(Arc::clone(&observer) as Arc<dyn AskReplyObserver>);

        let oversize_len = max_message_size - crate::framing::ASK_RESPONSE_HEADER_LEN + 1;
        let err = context
            .responder()
            .try_reply_bytes(Bytes::from(vec![0u8; oversize_len]))
            .unwrap_err();
        assert!(matches!(err, GossipError::MessageTooLarge { .. }));
        assert!(
            observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "observer must not be notified when pre-claim size validation fails"
        );

        context
            .responder()
            .try_reply_bytes(Bytes::from_static(b"ok"))
            .expect("sibling responder must retain capability after pre-claim validation error");

        let mut frame = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN + 2];
        peer.read_exact(&mut frame).await.unwrap();
        assert_eq!(
            &frame[crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN..],
            b"ok"
        );
        assert_eq!(
            observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_slice(),
            [Bytes::from_static(b"ok")]
        );

        stream_handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// REMOTE-2 (fail-first): rejecting an oversize typed reply (> MAX_STREAM_SIZE)
    /// must not consume `used`, allowing a fallback reply to succeed.
    #[tokio::test]
    async fn qa_remote2_oversize_reply_typed_preserves_capability() {
        let (stream_handle, task, mut peer) = small_message_stream_handle(9997, 64);
        let context =
            AskContext::from_stream_handle_with_request_id(48, &stream_handle, None, None);

        let huge = BigReply {
            data: vec![0u8; crate::MAX_STREAM_SIZE + 1],
        };
        let err = context.responder().reply_typed(&huge).await.unwrap_err();
        assert!(matches!(err, GossipError::MessageTooLarge { .. }));

        context
            .responder()
            .try_reply_bytes(Bytes::from_static(b"small"))
            .expect("sibling responder must still be able to reply after oversize reply_typed");

        let mut frame = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN + 5];
        peer.read_exact(&mut frame).await.unwrap();
        assert_eq!(
            &frame[crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN..],
            b"small"
        );

        stream_handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// REMOTE-2 (fail-first): `try_reply_bytes_with_fallback` must not notify the
    /// reply observer when the nonblocking enqueue fails.
    #[tokio::test]
    async fn qa_remote2_with_fallback_does_not_notify_observer_on_failed_enqueue() {
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12358".parse().unwrap()));
        let observer = Arc::new(super::tests::RecordingReplyObserver::default());
        let context = AskContext::from_writer(49, &writer, None)
            .with_reply_observer(Arc::clone(&observer) as Arc<dyn AskReplyObserver>);

        let fallback = match context
            .responder()
            .try_reply_bytes_with_fallback(Bytes::from_static(b"failed-first"))
        {
            Err(TryReplyError::Enqueue(fallback)) => fallback,
            Ok(()) => panic!("unbound writer must reject enqueue"),
            Err(TryReplyError::ClaimUnavailable(e)) => panic!("unexpected claim error: {e:?}"),
        };
        assert!(
            observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "observer must not fire before enqueue succeeds"
        );

        let (io, _peer) = tokio::io::duplex(4096);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12359".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        writer.bind_stream_handle(Arc::new(handle));
        fallback
            .try_reply_bytes(Bytes::from_static(b"delivered-second"))
            .expect("fallback retry must succeed once stream is bound");
        assert_eq!(
            observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_slice(),
            [Bytes::from_static(b"delivered-second")]
        );

        writer.stream_handle().unwrap().shutdown();
        let _ = writer_task.await;
    }

    /// REMOTE-2 / REMOTE-5 (fail-first): dropping the LAST clone of an unanswered
    /// `AskResponder` must emit a best-effort nonblocking `AskNack` so a caller
    /// waiting on a no-timeout ask never hangs forever.
    #[tokio::test]
    async fn qa_remote2_dropping_last_unanswered_responder_emits_ask_nack() {
        let (client, mut peer) = tokio::io::duplex(4096);
        let (stream_handle, task, _) = LockFreeStreamHandle::new(
            client,
            "127.0.0.1:9998".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let stream_handle = Arc::new(stream_handle);
        let context =
            AskContext::from_stream_handle_with_request_id(50, &stream_handle, None, None);
        let first = context.responder();
        let second = first.clone();
        drop(context);

        // Dropping one clone while another clone is still live must NOT emit a NACK.
        drop(first);
        let mut frame = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN];
        assert!(
            tokio::time::timeout(
                std::time::Duration::from_millis(50),
                peer.read_exact(&mut frame)
            )
            .await
            .is_err(),
            "dropping a non-final responder clone must not send an early NACK"
        );

        // Dropping the last unanswered clone must emit an AskNack(HandlerError).
        drop(second);
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            peer.read_exact(&mut frame),
        )
        .await
        .expect("last unanswered responder drop must emit a NACK promptly")
        .expect("peer read must succeed");
        let ctrl = crate::framing::decode_control(frame[..4].try_into().unwrap()).unwrap();
        assert_eq!(ctrl.kind, crate::framing::WireKind::Response);
        assert_eq!(u32::from_be_bytes(frame[4..8].try_into().unwrap()), 50);
        assert_eq!(
            crate::framing::ask_nack_reason(&frame[4..]),
            Some(crate::framing::AskNackReason::HandlerError),
            "unanswered responder drop must emit AskNackReason::HandlerError"
        );

        stream_handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), task).await;
    }

    /// REMOTE-2 (fail-first): failed nonblocking enqueues in `try_reply_bytes`
    /// and `try_reply_bytes_immediate` must NOT notify the reply observer, while
    /// successful enqueues notify it once.
    #[tokio::test]
    async fn qa_remote2_nonblocking_failed_enqueue_does_not_notify_observer() {
        let writer = Arc::new(ResponseWriter::new("127.0.0.1:12361".parse().unwrap()));

        // Ordinary nonblocking enqueue failure (unbound writer) -> 0 observer calls.
        let ordinary_observer = Arc::new(super::tests::RecordingReplyObserver::default());
        let ordinary_ctx = AskContext::from_writer(51, &writer, None)
            .with_reply_observer(Arc::clone(&ordinary_observer) as Arc<dyn AskReplyObserver>);
        assert!(
            ordinary_ctx
                .responder()
                .try_reply_bytes(Bytes::from_static(b"failed-ordinary"))
                .is_err()
        );
        assert!(
            ordinary_observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "try_reply_bytes must not notify observer when nonblocking enqueue fails"
        );

        // Immediate nonblocking enqueue failure (unbound writer) -> 0 observer calls.
        let immediate_observer = Arc::new(super::tests::RecordingReplyObserver::default());
        let immediate_ctx = AskContext::from_writer(52, &writer, None)
            .with_reply_observer(Arc::clone(&immediate_observer) as Arc<dyn AskReplyObserver>);
        assert!(
            immediate_ctx
                .responder()
                .try_reply_bytes_immediate(Bytes::from_static(b"failed-immediate"))
                .is_err()
        );
        assert!(
            immediate_observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_empty(),
            "try_reply_bytes_immediate must not notify observer when nonblocking enqueue fails"
        );

        // Once bound to a live stream, both ordinary and immediate notify once on Ok(()).
        let (io, _peer) = tokio::io::duplex(4096);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12362".parse().unwrap(),
            ChannelId::TellAsk,
            BufferConfig::default(),
            None,
            None,
        );
        let handle = Arc::new(handle);
        writer.bind_stream_handle(Arc::clone(&handle));

        let ok_ordinary_observer = Arc::new(super::tests::RecordingReplyObserver::default());
        let ok_ordinary_ctx = AskContext::from_writer(53, &writer, None)
            .with_reply_observer(Arc::clone(&ok_ordinary_observer) as Arc<dyn AskReplyObserver>);
        ok_ordinary_ctx
            .responder()
            .try_reply_bytes(Bytes::from_static(b"ok-ordinary"))
            .expect("bound ordinary enqueue must succeed");
        assert_eq!(
            ok_ordinary_observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_slice(),
            [Bytes::from_static(b"ok-ordinary")]
        );

        let ok_immediate_observer = Arc::new(super::tests::RecordingReplyObserver::default());
        let ok_immediate_ctx = AskContext::from_writer(54, &writer, None)
            .with_reply_observer(Arc::clone(&ok_immediate_observer) as Arc<dyn AskReplyObserver>);
        ok_immediate_ctx
            .responder()
            .try_reply_bytes_immediate(Bytes::from_static(b"ok-immediate"))
            .expect("bound immediate enqueue must succeed");
        assert_eq!(
            ok_immediate_observer
                .payloads
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_slice(),
            [Bytes::from_static(b"ok-immediate")]
        );

        handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), writer_task).await;
    }

    /// REMOTE-2 / REMOTE-5: when `ImmediateReplyFallback::try_into_reply_lease`
    /// is rejected by the delivery budget, the returned `FallbackUnavailable`
    /// preserves the fallback so dropping it emits `AskNack(Backpressure)`
    /// rather than stranding a no-timeout caller.
    #[tokio::test]
    async fn qa_remote2_fallback_lease_admission_failure_emits_backpressure_nack_on_drop() {
        let (io, mut peer) = tokio::io::duplex(64 * 1024);
        let buffer_config = BufferConfig::default().with_write_queue_capacity(128);
        let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
            io,
            "127.0.0.1:12363".parse().unwrap(),
            ChannelId::TellAsk,
            buffer_config,
            None,
            None,
        );
        let handle = Arc::new(handle);

        // Exhaust the 1-job ReplyDeliveryBudget so lease admission rejects the fallback.
        let budget =
            crate::ReplyDeliveryBudget::new(1, 32, crate::ReplyPayload::from_static(b"cancelled"))
                .expect("valid budget");
        let _held_lease = AskResponder::from_stream_handle(
            1,
            Arc::clone(&handle),
            Arc::new(AtomicBool::new(false)),
        )
        .try_reply_lease(&budget, 16)
        .expect("initial lease should consume the single job permit");

        // Saturate the ordinary write queue so try_reply_bytes_with_fallback
        // returns an ImmediateReplyFallback on the live stream handle.
        let mut filled = 0u32;
        loop {
            let filler = AskResponder::from_stream_handle(
                5_000 + filled,
                Arc::clone(&handle),
                Arc::new(AtomicBool::new(false)),
            );
            match filler.try_reply_bytes(Bytes::from_static(b"fill")) {
                Ok(()) => filled += 1,
                Err(_) => break,
            }
            assert!(filled < 4096);
        }

        let responder = AskResponder::from_stream_handle(
            55,
            Arc::clone(&handle),
            Arc::new(AtomicBool::new(false)),
        );
        let fallback = match responder.try_reply_bytes_with_fallback(Bytes::from_static(b"reply")) {
            Err(TryReplyError::Enqueue(fallback)) => fallback,
            Ok(()) => panic!("saturated ordinary queue must produce a fallback"),
            Err(TryReplyError::ClaimUnavailable(err)) => {
                panic!("responder owns claim: {err:?}")
            }
        };

        // Lease admission fails because the 1-job budget is exhausted.
        let admission_err = fallback
            .try_into_reply_lease(&budget, 16)
            .expect_err("exhausted delivery budget must reject lease admission");
        assert!(
            matches!(
                admission_err,
                crate::ReplyLeaseAdmissionError::FallbackUnavailable { .. }
            ),
            "rejected claimed fallback must preserve FallbackUnavailable"
        );
        // Dropping the rejected admission error drops the returned fallback,
        // which must emit AskNack(Backpressure) on the reserved immediate lane.
        drop(admission_err);

        let expected_nack =
            crate::framing::write_ask_nack_header(55, crate::framing::AskNackReason::Backpressure);
        let mut received = Vec::new();
        let mut buf = [0u8; 4096];
        let found = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                let n = peer.read(&mut buf).await.expect("peer read");
                assert!(n > 0, "unexpected EOF waiting for Backpressure NACK");
                received.extend_from_slice(&buf[..n]);
                if received
                    .windows(expected_nack.len())
                    .any(|w| w == expected_nack)
                {
                    break true;
                }
            }
        })
        .await;
        assert!(
            found.is_ok(),
            "dropping a fallback after failed lease admission must emit AskNack(Backpressure)"
        );

        drop(_held_lease);
        handle.shutdown();
        let _ = tokio::time::timeout(std::time::Duration::from_secs(3), writer_task).await;
    }

    /// REMOTE-2 (fail-first): when `try_reply_bytes` or `try_reply_bytes_immediate`
    /// fails enqueue after claiming ownership, it must emit a single best-effort
    /// `AskNack(Backpressure)` without notifying the reply observer or
    /// double-NACKing on drop.
    #[tokio::test]
    async fn qa_remote2_failed_nonblocking_reply_emits_single_nack_without_notifying_observer() {
        // Case 1: ordinary write queue saturated -> try_reply_bytes emits one
        // AskNack(Backpressure) via the reserved immediate lane.
        {
            let (io, mut peer) = tokio::io::duplex(64 * 1024);
            let buffer_config = BufferConfig::default().with_write_queue_capacity(128);
            let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
                io,
                "127.0.0.1:12364".parse().unwrap(),
                ChannelId::TellAsk,
                buffer_config,
                None,
                None,
            );
            let handle = Arc::new(handle);

            let mut filled = 0u32;
            loop {
                let filler = AskResponder::from_stream_handle(
                    6_000 + filled,
                    Arc::clone(&handle),
                    Arc::new(AtomicBool::new(false)),
                );
                match filler.try_reply_bytes(Bytes::from_static(b"fill")) {
                    Ok(()) => filled += 1,
                    Err(_) => break,
                }
                assert!(filled < 4096);
            }

            let observer = Arc::new(super::tests::RecordingReplyObserver::default());
            let context = AskContext::from_stream_handle_with_request_id(56, &handle, None, None)
                .with_reply_observer(Arc::clone(&observer) as Arc<dyn AskReplyObserver>);
            let err = context
                .responder()
                .try_reply_bytes(Bytes::from_static(b"dropped-ordinary"))
                .unwrap_err();
            assert!(matches!(err, GossipError::WriteQueueFull));
            drop(context);
            assert!(
                observer
                    .payloads
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_empty(),
                "failed try_reply_bytes must not notify reply observer"
            );

            let expected_nack = crate::framing::write_ask_nack_header(
                56,
                crate::framing::AskNackReason::Backpressure,
            );
            let mut received = Vec::new();
            let mut buf = [0u8; 4096];
            let read_done = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    match tokio::time::timeout(
                        std::time::Duration::from_millis(100),
                        peer.read(&mut buf),
                    )
                    .await
                    {
                        Ok(Ok(0)) | Ok(Err(_)) => break,
                        Ok(Ok(n)) => received.extend_from_slice(&buf[..n]),
                        Err(_) if !received.is_empty() => break,
                        Err(_) => {}
                    }
                }
            })
            .await;
            assert!(read_done.is_ok(), "timed out draining peer frames");
            let nack_count = received
                .windows(expected_nack.len())
                .filter(|w| *w == expected_nack)
                .count();
            assert_eq!(
                nack_count, 1,
                "failed try_reply_bytes must emit exactly one AskNack(Backpressure)"
            );

            handle.shutdown();
            let _ = tokio::time::timeout(std::time::Duration::from_secs(3), writer_task).await;
        }

        // Case 2: immediate write queue saturated -> try_reply_bytes_immediate
        // emits one AskNack(Backpressure) via the ordinary lane.
        {
            let (io, mut peer) = tokio::io::duplex(64 * 1024);
            let buffer_config = BufferConfig::default().with_write_queue_capacity(128);
            let (handle, writer_task, _reader_task) = LockFreeStreamHandle::new(
                io,
                "127.0.0.1:12365".parse().unwrap(),
                ChannelId::TellAsk,
                buffer_config,
                None,
                None,
            );
            let handle = Arc::new(handle);

            let mut filled = 0u32;
            loop {
                let filler = AskResponder::from_stream_handle(
                    7_000 + filled,
                    Arc::clone(&handle),
                    Arc::new(AtomicBool::new(false)),
                );
                match filler.try_reply_bytes_immediate(Bytes::from_static(b"imm")) {
                    Ok(()) => filled += 1,
                    Err(_) => break,
                }
                assert!(filled < 4096);
            }

            let observer = Arc::new(super::tests::RecordingReplyObserver::default());
            let context = AskContext::from_stream_handle_with_request_id(57, &handle, None, None)
                .with_reply_observer(Arc::clone(&observer) as Arc<dyn AskReplyObserver>);
            let err = context
                .responder()
                .try_reply_bytes_immediate(Bytes::from_static(b"dropped-immediate"))
                .unwrap_err();
            assert!(matches!(err, GossipError::WriteQueueFull));
            drop(context);
            assert!(
                observer
                    .payloads
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_empty(),
                "failed try_reply_bytes_immediate must not notify reply observer"
            );

            let expected_nack = crate::framing::write_ask_nack_header(
                57,
                crate::framing::AskNackReason::Backpressure,
            );
            let mut received = Vec::new();
            let mut buf = [0u8; 4096];
            let read_done = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                loop {
                    match tokio::time::timeout(
                        std::time::Duration::from_millis(100),
                        peer.read(&mut buf),
                    )
                    .await
                    {
                        Ok(Ok(0)) | Ok(Err(_)) => break,
                        Ok(Ok(n)) => received.extend_from_slice(&buf[..n]),
                        Err(_) if !received.is_empty() => break,
                        Err(_) => {}
                    }
                }
            })
            .await;
            assert!(read_done.is_ok(), "timed out draining peer frames");
            let nack_count = received
                .windows(expected_nack.len())
                .filter(|w| *w == expected_nack)
                .count();
            assert_eq!(
                nack_count, 1,
                "failed try_reply_bytes_immediate must emit exactly one AskNack(Backpressure)"
            );

            handle.shutdown();
            let _ = tokio::time::timeout(std::time::Duration::from_secs(3), writer_task).await;
        }
    }
}
