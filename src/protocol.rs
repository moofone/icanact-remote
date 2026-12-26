use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use bytes::{Buf, Bytes};
use tracing::{info, warn};

use crate::{
    GossipError, PeerId, Result,
    handle::{
        MessageReadResult, handle_raw_ask_request, handle_response_message_with_peer,
        handle_response_nack_message_with_peer, send_inline_response_aligned, send_pooled_response,
        send_streaming_response,
    },
    registry::{ActorResponse, GossipRegistry, RegistryMessage},
};

/// Minimum first-chunk stride enforced for multi-chunk V5 streams
/// (`total_size > first_chunk_len`). Single-chunk streams where
/// `first_chunk_len == total_size` remain allowed at any size >= 1.
/// Rejecting tiny multi-chunk strides defeats `REMOTE-P0-1` small-chunk
/// amplification while staying well below the 64 KiB production chunk size.
pub const MIN_V5_MULTI_CHUNK_STRIDE: usize = 16 * 1024;

/// Process-wide byte budget across all concurrently active inbound stream
/// reassemblies (`REMOTE-P0-1`). Exceeding this cap returns `ResourceBusy`
/// so `begin_v5_stream_or_discard` cleanly stream-discards instead of OOMing.
pub const MAX_GLOBAL_ACTIVE_STREAM_BYTES: usize = 512 * 1024 * 1024;

static GLOBAL_ACTIVE_STREAM_BYTES: AtomicUsize = AtomicUsize::new(0);

/// Current process-wide reserved bytes across all active inbound streams.
pub fn global_active_stream_bytes() -> usize {
    GLOBAL_ACTIVE_STREAM_BYTES.load(Ordering::Acquire)
}

/// RAII reservation against `GLOBAL_ACTIVE_STREAM_BYTES`. Released
/// automatically on stream completion, abort, reap, or connection teardown.
#[derive(Debug)]
struct GlobalStreamBytesGuard {
    reserved_bytes: usize,
}

impl GlobalStreamBytesGuard {
    fn try_acquire(bytes: usize) -> Option<Self> {
        Self::try_acquire_with_cap(bytes, MAX_GLOBAL_ACTIVE_STREAM_BYTES)
    }

    fn try_acquire_with_cap(bytes: usize, cap: usize) -> Option<Self> {
        if bytes == 0 {
            return Some(Self { reserved_bytes: 0 });
        }
        let mut current = GLOBAL_ACTIVE_STREAM_BYTES.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(bytes)?;
            if next > cap {
                return None;
            }
            match GLOBAL_ACTIVE_STREAM_BYTES.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    return Some(Self {
                        reserved_bytes: bytes,
                    });
                }
                Err(actual) => current = actual,
            }
        }
    }
}

impl Drop for GlobalStreamBytesGuard {
    fn drop(&mut self) {
        if self.reserved_bytes > 0 {
            GLOBAL_ACTIVE_STREAM_BYTES.fetch_sub(self.reserved_bytes, Ordering::AcqRel);
        }
    }
}

/// Initial allocation cap for large inbound streams (`C-06c`). Streams up to
/// 64 KiB allocate their exact length up front; larger streams start at 64 KiB
/// and grow incrementally as socket bytes actually arrive, defeating small-
/// header allocation amplification while keeping 16-byte payload alignment.
const INCREMENTAL_STREAM_INITIAL_CAP: usize = 64 * 1024;

/// How long an in-progress stream may go with ZERO byte progress before it
/// is reaped. Measured from the last time bytes actually advanced -- never
/// from stream start, and never merely from the last time the reader was
/// polled -- so a stream that is genuinely still receiving data is never
/// reaped by this check alone. A peer that stops advancing entirely
/// (including one that never sends a single byte after `StreamStart`) loses
/// its slot and reserved bytes within this window.
///
/// This bound alone is not sufficient to keep a slot from being pinned
/// indefinitely: see `MIN_SUSTAINED_RATE_WINDOW` / `MIN_SUSTAINED_BYTES_PER_WINDOW`
/// for the bound that catches a peer trickling just enough to dodge this one.
///
/// Also doubles as the base tombstone TTL for a reaped/rejected stream id
/// (see `reject_stream` / `tombstone_reaped_stream`): a tombstone hit
/// refreshes its own timer the same way genuine stream activity does, so a
/// sender still trickling into a dead id keeps being silently discarded
/// instead of eventually falling through to a fatal "unknown stream_id".
const STREAM_IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

/// Width of the tumbling window over which a minimum sustained transfer
/// rate is enforced (see `MIN_SUSTAINED_BYTES_PER_WINDOW`). Deliberately
/// much wider than `STREAM_IDLE_TIMEOUT`: this check exists to catch a
/// pattern the idle check cannot -- nonzero progress on every poll, just
/// under the idle bound -- so it must tolerate the bursty-then-quiet
/// delivery pattern of a real, honest, low-bandwidth link without
/// mistaking a lull for starvation.
const MIN_SUSTAINED_RATE_WINDOW: std::time::Duration = std::time::Duration::from_secs(300);

/// The minimum number of bytes a stream must receive within any one
/// `MIN_SUSTAINED_RATE_WINDOW` to avoid being reaped for insufficient
/// throughput.
///
/// This is the bound that keeps "any progress at all resets the clock"
/// from being exploitable: without it, a peer that sends a single byte just
/// under `STREAM_IDLE_TIMEOUT` forever holds its stream slot and its share
/// of `MAX_INFLIGHT_STREAM_BYTES` for free, which is exactly the slow-drip
/// resource pin an absolute lifetime cap used to prevent. 8 KiB per 5
/// minutes (~27 B/s sustained) is far below any real network transfer --
/// including a link too slow to be worth transferring over at all -- while
/// being thousands of times more than a peer can get away with sending
/// merely to keep the idle timer from firing. A peer that wants to hold a
/// slot open now has to pay for it in real, continuous bandwidth rather
/// than one byte a minute; that does not bound the worst case to a fixed
/// wall-clock ceiling the way the old absolute cap did, but it converts an
/// unbounded *free* resource pin into a bounded-cost one, on top of the
/// existing per-connection `max_concurrent_streams` / `MAX_INFLIGHT_STREAM_BYTES`
/// budgets that already limit the blast radius of any single connection.
const MIN_SUSTAINED_BYTES_PER_WINDOW: usize = 8 * 1024;

/// Per-connection streaming state for managing partial streams
#[derive(Debug)]
pub struct StreamingState {
    active_streams: HashMap<u64, InProgressStream>,
    /// Rejected/reaped stream ids are quarantined so their trailing frames
    /// can be discarded without allocating or tearing down unrelated
    /// traffic. See `RejectedStreamTombstone` for the invariant governing
    /// how long an entry survives, and `REJECTED_STREAMS_ENTRY_BUDGET`
    /// for the aggregate bound on how many tombstones can exist at once.
    rejected_streams: HashMap<u64, RejectedStreamTombstone>,
    max_concurrent_streams: usize,
}

/// Hard ceiling on the number of *entries* `rejected_streams` may hold.
/// Because each `RejectedStreamTombstone` stores only sequential `u32`
/// counters (zero heap bitmap allocation), bounding the entry count at
/// `4096` bounds the entire tombstone table to a small constant memory footprint.
const REJECTED_STREAMS_ENTRY_BUDGET: usize = 4096;

/// Chunk-completion state for a rejected or reaped stream generation,
/// tracked with sequential `u32` counters (0 B heap bitmap allocation) over
/// the ordered TCP/TLS transport.
///
/// **Invariant:** a tombstone is removed only when it is *proven* done --
/// either every chunk index its declared size implies has been observed
/// (`is_complete`), or a new `StreamStart` for the same `stream_id` arrives
/// (an unambiguous generation boundary on an ordered transport; handled by
/// `begin_v5_stream_or_discard`'s unconditional `remove_tombstone` before it
/// decides whether to admit or re-reject the retry). No existing tombstone
/// is ever evicted to make room for another; exceeding
/// `REJECTED_STREAMS_ENTRY_BUDGET` fails closed on the connection.
#[derive(Debug, Clone, Copy)]
struct RejectedStreamTombstone {
    /// Total size declared by this generation's `StreamStart`, in bytes.
    total_size: u64,
    /// Chunk length established from the first chunk this tombstone ever saw.
    chunk_stride: Option<usize>,
    expected_chunks: Option<u32>,
    /// Next sequential chunk index expected for this generation.
    next_chunk_index: u32,
}

impl RejectedStreamTombstone {
    /// A brand-new resource-pressure rejection. `first_chunk_len` bytes are
    /// the `StreamStart` frame's own inline payload -- already fully
    /// consumed off the wire as part of that one frame, and chunk index 0 in
    /// the same numbering `reserve_v5_chunk` uses -- so this establishes the
    /// stride from it immediately and advances `next_chunk_index` to 1.
    fn rejected(total_size: u64, first_chunk_len: usize) -> Self {
        let mut tombstone = Self {
            total_size,
            chunk_stride: None,
            expected_chunks: None,
            next_chunk_index: 0,
        };
        tombstone.establish_stride(first_chunk_len);
        tombstone.mark_chunk_received(0);
        tombstone
    }

    /// A stream reaped out of `active_streams` mid-transfer: carries over
    /// exactly the sequential chunk progress it had already committed while
    /// active (see `commit_v5_chunk`).
    fn reaped(
        total_size: u64,
        chunk_stride: Option<usize>,
        expected_chunks: Option<u32>,
        next_chunk_index: u32,
    ) -> Self {
        Self {
            total_size,
            chunk_stride,
            expected_chunks,
            next_chunk_index,
        }
    }

    fn establish_stride(&mut self, chunk_len: usize) {
        if self.chunk_stride.is_some() || chunk_len == 0 {
            return;
        }
        self.chunk_stride = Some(chunk_len);
        self.expected_chunks = Some(Self::expected_chunk_count(self.total_size, chunk_len));
    }

    fn expected_chunk_count(total_size: u64, chunk_len: usize) -> u32 {
        u32::try_from((total_size as usize).div_ceil(chunk_len)).unwrap_or(u32::MAX)
    }

    /// Records `chunk_index` as received on an ordered TCP/TLS stream.
    /// Advances `next_chunk_index` only when the next sequential chunk lands;
    /// ignores out-of-range or duplicate indices without panicking.
    fn mark_chunk_received(&mut self, chunk_index: usize) {
        if self.expected_chunks.is_none() {
            return;
        }
        if let Ok(idx) = u32::try_from(chunk_index)
            && idx == self.next_chunk_index
        {
            self.next_chunk_index = self.next_chunk_index.saturating_add(1);
        }
    }

    /// True once every expected chunk index has been observed in sequence.
    fn is_complete(&self) -> bool {
        let Some(expected) = self.expected_chunks else {
            return self.total_size == 0;
        };
        self.next_chunk_index >= expected
    }
}

/// A validated, not-yet-committed V5 chunk destination. The IO task receives
/// plaintext directly into this range and commits it only after every byte was
/// read, so a torn frame can never advance the integrity bitmap.
#[derive(Debug, Clone, Copy)]
pub(crate) struct StreamChunkReservation {
    stream_id: u64,
    chunk_index: usize,
    offset: usize,
    len: usize,
}

impl StreamChunkReservation {
    pub(crate) fn len(self) -> usize {
        self.len
    }

    pub(crate) fn is_empty(self) -> bool {
        self.len == 0
    }

    pub(crate) fn stream_id(self) -> u64 {
        self.stream_id
    }

    pub(crate) fn chunk_index(self) -> usize {
        self.chunk_index
    }
}

/// Completed direct-read V5 stream. Its payload owns the same pooled aligned
/// allocation that was reserved at StreamStart.
#[derive(Debug)]
pub(crate) struct CompletedV5Stream {
    pub actor_id: u64,
    pub type_hash: u32,
    pub correlation_id: u32,
    pub is_response: bool,
    pub payload: crate::AlignedBytes,
}

/// Growable 16-byte-aligned receive buffer backed by `AlignedBytesPool`.
///
/// Caps initial allocation at `INCREMENTAL_STREAM_INITIAL_CAP` (64 KiB) so a
/// peer declaring a multi-megabyte stream cannot force eager zero-fill before
/// sending actual payload bytes (`C-06c`). Returns its `AlignedBuffer` to the
/// pool on drop, both when dropped early (abort/reap) and when the completed
/// `AlignedBytes` is eventually dropped.
#[derive(Debug)]
struct GrowableStreamBuffer {
    buffer: crate::aligned::AlignedBuffer,
    pool: Arc<crate::AlignedBytesPool>,
    target_len: usize,
}

impl GrowableStreamBuffer {
    fn new(target_len: usize, pool: Arc<crate::AlignedBytesPool>) -> Self {
        let initial_len = target_len.min(INCREMENTAL_STREAM_INITIAL_CAP);
        let mut buffer = pool.get_buffer(initial_len);
        if buffer.len() != initial_len {
            buffer.resize(initial_len, 0);
        }
        Self {
            buffer,
            pool,
            target_len,
        }
    }

    fn ensure_len(&mut self, required_end: usize) {
        let clamped = required_end.min(self.target_len);
        if self.buffer.len() < clamped {
            let doubled = self
                .buffer
                .len()
                .saturating_mul(2)
                .max(INCREMENTAL_STREAM_INITIAL_CAP);
            let next_len = doubled.max(clamped).min(self.target_len);
            self.buffer.resize(next_len, 0);
        }
    }

    fn ensure_len_incremental(&mut self, start: usize, chunk_end: usize) {
        let clamped_end = chunk_end.min(self.target_len);
        if start >= self.buffer.len() && self.buffer.len() < clamped_end {
            let doubled = self
                .buffer
                .len()
                .saturating_mul(2)
                .max(INCREMENTAL_STREAM_INITIAL_CAP);
            let step_target = start
                .saturating_add(INCREMENTAL_STREAM_INITIAL_CAP)
                .min(clamped_end);
            let next_len = doubled
                .max(step_target)
                .min(self.target_len)
                .max(start.saturating_add(1).min(clamped_end));
            self.buffer.resize(next_len, 0);
        }
    }

    fn as_mut_slice(&mut self) -> &mut [u8] {
        self.buffer.as_mut_slice()
    }

    fn into_aligned_bytes(mut self) -> crate::AlignedBytes {
        if self.buffer.len() != self.target_len {
            self.buffer.resize(self.target_len, 0);
        }
        if self.buffer.is_empty() {
            return crate::PooledAlignedBuffer::with_len(0, self.pool.clone()).into_aligned_bytes();
        }
        crate::AlignedBytes::from_bytes(Bytes::from_owner(self))
            .expect("stream buffer must be aligned")
    }
}

impl AsRef<[u8]> for GrowableStreamBuffer {
    fn as_ref(&self) -> &[u8] {
        self.buffer.as_ref()
    }
}

impl Drop for GrowableStreamBuffer {
    fn drop(&mut self) {
        if self.buffer.capacity() > 0 {
            let buffer = std::mem::take(&mut self.buffer);
            self.pool.return_buffer(buffer);
        }
    }
}

/// A stream that is currently being assembled
#[derive(Debug)]
struct InProgressStream {
    stream_id: u64,
    total_size: u64,
    type_hash: u32,
    actor_id: u64,
    correlation_id: u32,
    is_response: bool,
    schema_hash: Option<u64>,
    received_size: usize,
    /// Incrementally grown aligned buffer for final message assembly.
    buffer: GrowableStreamBuffer,
    /// RAII reservation against `GLOBAL_ACTIVE_STREAM_BYTES`.
    _global_budget: GlobalStreamBytesGuard,
    /// Chunk stride used to calculate offsets.
    chunk_stride: Option<usize>,
    /// Next sequential chunk index expected on this ordered TCP/TLS stream.
    next_chunk_index: u32,
    /// Number of chunks this stream expects, known once the stride is.
    expected_chunks: Option<u32>,
    /// Count of chunk indices seen more than once, for diagnostics.
    duplicate_chunks: u32,
    /// Timestamp when stream started. Kept for diagnostics only -- neither
    /// reap check is measured from this; see `last_activity` and
    /// `rate_window_started_at`.
    started_at: std::time::Instant,
    /// Timestamp of the most recent genuine byte progress (drives the
    /// zero-progress idle reap).
    last_activity: std::time::Instant,
    /// Total bytes physically read for this stream so far, including bytes
    /// already read into a chunk reservation that has not committed yet.
    total_bytes_progressed: usize,
    /// Start of the current minimum-sustained-rate tumbling window.
    rate_window_started_at: std::time::Instant,
    /// `total_bytes_progressed` as of `rate_window_started_at`, so the
    /// reaper can tell how many bytes landed during the current window
    /// without a separate running counter.
    progressed_bytes_at_window_start: usize,
}

impl InProgressStream {
    /// True once every expected chunk index has been written in sequence.
    ///
    /// A stream whose stride is not yet known has received no chunks, so it is
    /// complete only if it declared no payload at all.
    fn all_chunks_received(&self) -> bool {
        let Some(expected) = self.expected_chunks else {
            return self.total_size == 0;
        };
        self.next_chunk_index >= expected
    }
}

impl StreamingState {
    pub fn new() -> Self {
        Self {
            active_streams: HashMap::new(),
            rejected_streams: HashMap::new(),
            max_concurrent_streams: 16, // Reasonable limit
        }
    }

    pub fn start_stream_with_correlation(
        &mut self,
        header: crate::StreamHeader,
        correlation_id: u32,
        pool: Arc<crate::AlignedBytesPool>,
        schema_hash: Option<u64>,
    ) -> Result<()> {
        self.start_stream_with_correlation_and_kind(
            header,
            correlation_id,
            pool,
            schema_hash,
            false,
        )
    }

    pub fn start_stream_with_correlation_and_kind(
        &mut self,
        header: crate::StreamHeader,
        correlation_id: u32,
        pool: Arc<crate::AlignedBytesPool>,
        schema_hash: Option<u64>,
        is_response: bool,
    ) -> Result<()> {
        // A repeated StreamStart must never be reclassified as resource
        // pressure merely because the connection is already at capacity. The
        // subsequent duplicate chunk remains a fatal protocol error.
        if self.active_streams.contains_key(&header.stream_id) {
            return Ok(());
        }

        // Malformed metadata is validated *before* the capacity check below,
        // deliberately -- not merely for tidiness. `begin_v5_stream_or_discard`
        // reclassifies a `ResourceBusy` from this function into a clean,
        // stream-local discard and builds a `RejectedStreamTombstone` from
        // the *same* `total_size`/`first_chunk_len` this call received. If
        // an out-of-range `total_size` could reach that path unvalidated
        // (which it could, when capacity happened to be full first), a peer
        // could pair a one-byte first chunk with an enormous declared size
        // and have the tombstone's chunk-completion bitmap attempt an
        // allocation sized off that declared value -- a discard path is
        // exactly the wrong place to trust unvalidated attacker input for an
        // allocation size. Validating here first means capacity pressure can
        // never mask a malformed declaration: it is always the fatal
        // `InvalidData` a bogus `total_size` deserves, never `ResourceBusy`.
        let total_size = usize::try_from(header.total_size).map_err(|_| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stream size overflows usize",
            ))
        })?;

        if total_size > crate::MAX_STREAM_SIZE {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "stream size {} exceeds MAX_STREAM_SIZE {}",
                    total_size,
                    crate::MAX_STREAM_SIZE
                ),
            )));
        }

        if self.active_streams.len() >= self.max_concurrent_streams {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::ResourceBusy,
                "Too many concurrent streams",
            )));
        }

        // Bound aggregate eager allocation across all in-flight streams on
        // this connection. A StreamStart pre-allocates its full declared
        // size, so cap the sum to keep a peer from opening many max-size
        // streams and forcing ~1 GiB of eager allocation (DoS). Summed on
        // demand over the (<= max_concurrent_streams) active entries.
        let inflight_bytes: usize = self
            .active_streams
            .values()
            .map(|s| s.total_size as usize)
            .sum();
        if inflight_bytes.saturating_add(total_size) > crate::MAX_INFLIGHT_STREAM_BYTES {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::ResourceBusy,
                format!(
                    "per-connection in-flight stream budget exceeded: {} in flight + {} requested > {}",
                    inflight_bytes,
                    total_size,
                    crate::MAX_INFLIGHT_STREAM_BYTES
                ),
            )));
        }
        let global_budget = GlobalStreamBytesGuard::try_acquire(total_size).ok_or_else(|| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::ResourceBusy,
                format!(
                    "global active stream byte budget exceeded: {} requested > cap {}",
                    total_size, MAX_GLOBAL_ACTIVE_STREAM_BYTES
                ),
            ))
        })?;
        let buffer = GrowableStreamBuffer::new(total_size, pool);
        let stream = InProgressStream {
            stream_id: header.stream_id,
            total_size: header.total_size,
            type_hash: header.type_hash,
            actor_id: header.actor_id,
            correlation_id,
            is_response,
            schema_hash,
            received_size: 0,
            buffer,
            _global_budget: global_budget,
            chunk_stride: None,
            next_chunk_index: 0,
            expected_chunks: None,
            duplicate_chunks: 0,
            started_at: std::time::Instant::now(),
            last_activity: std::time::Instant::now(),
            total_bytes_progressed: 0,
            rate_window_started_at: std::time::Instant::now(),
            progressed_bytes_at_window_start: 0,
        };
        self.active_streams.insert(header.stream_id, stream);
        Ok(())
    }

    /// Starts a V5 stream and reserves its first data-bearing Start frame.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn begin_v5_stream(
        &mut self,
        header: crate::StreamHeader,
        correlation_id: u32,
        pool: Arc<crate::AlignedBytesPool>,
        is_response: bool,
        first_chunk_len: usize,
    ) -> Result<StreamChunkReservation> {
        self.begin_v5_stream_with_min_stride(
            header,
            correlation_id,
            pool,
            is_response,
            first_chunk_len,
            MIN_V5_MULTI_CHUNK_STRIDE,
        )
    }

    fn begin_v5_stream_with_min_stride(
        &mut self,
        header: crate::StreamHeader,
        correlation_id: u32,
        pool: Arc<crate::AlignedBytesPool>,
        is_response: bool,
        first_chunk_len: usize,
        min_multi_chunk_stride: usize,
    ) -> Result<StreamChunkReservation> {
        // Validated *before* `start_stream_with_correlation_and_kind`'s
        // capacity check so malformed declarations are always fatal
        // `InvalidData` and never downgraded to `ResourceBusy` discards.
        if first_chunk_len == 0 {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "V5 stream chunk is empty",
            )));
        }
        let total_size = usize::try_from(header.total_size).map_err(|_| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stream size overflows usize",
            ))
        })?;
        if first_chunk_len > total_size {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "V5 StreamStartData has invalid first chunk length",
            )));
        }
        // Multi-chunk V5 streams (`total_size > first_chunk_len`) must use a
        // first-chunk stride >= `min_multi_chunk_stride` (16 KiB on production
        // links). Single-chunk streams (`first_chunk_len == total_size`) remain
        // allowed at any size >= 1.
        if total_size > first_chunk_len && first_chunk_len < min_multi_chunk_stride {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "V5 multi-chunk stream first chunk length {first_chunk_len} below minimum stride {min_multi_chunk_stride}"
                ),
            )));
        }
        self.start_stream_with_correlation_and_kind(
            header,
            correlation_id,
            pool,
            None,
            is_response,
        )?;
        self.reserve_v5_chunk(header.stream_id, 0, first_chunk_len)
    }

    /// Convert only bounded resource-pressure rejections into a stream-local
    /// discard. Malformed frames stay fatal protocol errors -- and so does a
    /// rejection that cannot be tombstoned because
    /// `REJECTED_STREAMS_ENTRY_BUDGET` is already exhausted.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn begin_v5_stream_or_discard(
        &mut self,
        header: crate::StreamHeader,
        correlation_id: u32,
        pool: Arc<crate::AlignedBytesPool>,
        is_response: bool,
        first_chunk_len: usize,
    ) -> Result<Option<StreamChunkReservation>> {
        self.begin_v5_stream_or_discard_with_min_stride(
            header,
            correlation_id,
            pool,
            is_response,
            first_chunk_len,
            MIN_V5_MULTI_CHUNK_STRIDE,
        )
    }

    /// Like `begin_v5_stream_or_discard`, deriving the effective minimum
    /// multi-chunk stride from the connection's `max_message_size` so tiny
    /// `max_message_size` configurations remain compatible while standard
    /// connections enforce the full `MIN_V5_MULTI_CHUNK_STRIDE` (16 KiB).
    pub(crate) fn begin_v5_stream_or_discard_with_max_message_size(
        &mut self,
        header: crate::StreamHeader,
        correlation_id: u32,
        pool: Arc<crate::AlignedBytesPool>,
        is_response: bool,
        first_chunk_len: usize,
        max_message_size: usize,
    ) -> Result<Option<StreamChunkReservation>> {
        let max_frame_chunk = max_message_size
            .saturating_sub(crate::framing::STREAM_REQUEST_START_HEADER_LEN)
            .max(1);
        let min_stride = MIN_V5_MULTI_CHUNK_STRIDE.min(max_frame_chunk);
        self.begin_v5_stream_or_discard_with_min_stride(
            header,
            correlation_id,
            pool,
            is_response,
            first_chunk_len,
            min_stride,
        )
    }

    fn begin_v5_stream_or_discard_with_min_stride(
        &mut self,
        header: crate::StreamHeader,
        correlation_id: u32,
        pool: Arc<crate::AlignedBytesPool>,
        is_response: bool,
        first_chunk_len: usize,
        min_multi_chunk_stride: usize,
    ) -> Result<Option<StreamChunkReservation>> {
        // TCP preserves frame order: every trailing frame for the rejected
        // generation arrives before a later StreamStart. A new start is
        // therefore an unambiguous generation boundary, not a reason to
        // suppress a legitimate retry until the tombstone expires.
        self.remove_tombstone(header.stream_id);
        let total_size = header.total_size;
        match self.begin_v5_stream_with_min_stride(
            header,
            correlation_id,
            pool,
            is_response,
            first_chunk_len,
            min_multi_chunk_stride,
        ) {
            Ok(reservation) => Ok(Some(reservation)),
            Err(error) if is_resource_busy(&error) => {
                if self.reject_stream(header.stream_id, total_size, first_chunk_len) {
                    Ok(None)
                } else {
                    Err(GossipError::Network(std::io::Error::new(
                        std::io::ErrorKind::QuotaExceeded,
                        "rejected-stream tombstone budget exhausted",
                    )))
                }
            }
            Err(error) => Err(error),
        }
    }

    /// Validates a V5 chunk before the reader receives it. Enforces strictly
    /// sequential chunk arrival (`chunk_index == stream.next_chunk_index`) over
    /// ordered TCP/TLS so out-of-order jumps cannot amplify buffer growth.
    /// Callers must call `commit_v5_chunk` after a complete read.
    pub(crate) fn reserve_v5_chunk(
        &mut self,
        stream_id: u64,
        chunk_index: u32,
        chunk_len: usize,
    ) -> Result<StreamChunkReservation> {
        let stream = self.active_streams.get_mut(&stream_id).ok_or_else(|| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Received chunk for unknown stream_id={stream_id}"),
            ))
        })?;
        if chunk_len == 0 {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "V5 stream chunk is empty",
            )));
        }
        let stride = match stream.chunk_stride {
            Some(stride) => stride,
            None => {
                stream.chunk_stride = Some(chunk_len);
                let expected = u32::try_from((stream.total_size as usize).div_ceil(chunk_len))
                    .map_err(|_| {
                        GossipError::Network(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "V5 stream chunk count overflows u32",
                        ))
                    })?;
                stream.expected_chunks = Some(expected);
                chunk_len
            }
        };
        let expected = stream.expected_chunks.expect("stride sets expected chunks");
        if chunk_index < stream.next_chunk_index {
            stream.duplicate_chunks = stream.duplicate_chunks.saturating_add(1);
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "duplicate V5 stream chunk",
            )));
        }
        if chunk_index >= expected {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "V5 stream chunk index out of range",
            )));
        }
        if chunk_index != stream.next_chunk_index {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "out-of-order V5 stream chunk: got {}, expected {}",
                    chunk_index, stream.next_chunk_index
                ),
            )));
        }
        let chunk_index = chunk_index as usize;
        let offset = chunk_index.checked_mul(stride).ok_or_else(|| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "V5 stream chunk offset overflow",
            ))
        })?;
        let remaining = stream.total_size as usize - offset;
        let expected_len = remaining.min(stride);
        if chunk_len != expected_len {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "V5 stream chunk length does not match its index",
            )));
        }
        Ok(StreamChunkReservation {
            stream_id,
            chunk_index,
            offset,
            len: chunk_len,
        })
    }

    pub(crate) fn reserve_v5_chunk_or_discard(
        &mut self,
        stream_id: u64,
        chunk_index: u32,
        chunk_len: usize,
    ) -> Result<Option<StreamChunkReservation>> {
        if let Some(tombstone) = self.rejected_streams.get_mut(&stream_id) {
            // A sender still trickling chunks into a reaped/rejected id is
            // making a good-faith delivery attempt; record it toward this
            // generation's completion instead of merely refreshing a
            // timestamp. Once every chunk the generation declared has been
            // observed, no compliant sender has anything left to send for
            // it, so the tombstone can be (and is) removed right here --
            // see `RejectedStreamTombstone`'s invariant.
            tombstone.mark_chunk_received(chunk_index as usize);
            if tombstone.is_complete() {
                self.remove_tombstone(stream_id);
            }
            return Ok(None);
        }
        self.reserve_v5_chunk(stream_id, chunk_index, chunk_len)
            .map(Some)
    }

    /// Marks `chunk_index` received for `stream_id`'s tombstone, if one
    /// exists, removing the tombstone if this was its last outstanding
    /// chunk. The completion counterpart for a chunk that was already
    /// *reserved* (mid-read, via `ReadStreamPayload`) when its owning
    /// stream was reaped out from under it: that chunk's `StreamData`
    /// header was already parsed and its reservation already established
    /// before the reap happened, so it can never re-enter through
    /// `reserve_v5_chunk_or_discard`'s own "already tombstoned" lookup --
    /// there is no second frame for the same chunk coming. Completion has
    /// to be recorded here instead, once the read side (see
    /// `connection_pool::read_pipeline::discard_remainder_of_reservation`)
    /// finishes draining the chunk's remaining bytes off the wire. A no-op
    /// if no tombstone exists for `stream_id` (e.g. already superseded by
    /// a retry).
    pub(crate) fn mark_reap_discarded_chunk_received(
        &mut self,
        stream_id: u64,
        chunk_index: usize,
    ) {
        if let Some(tombstone) = self.rejected_streams.get_mut(&stream_id) {
            tombstone.mark_chunk_received(chunk_index);
            if tombstone.is_complete() {
                self.remove_tombstone(stream_id);
            }
        }
    }

    /// Tombstones a resource-pressure-rejected `StreamStart` with zero heap
    /// bitmap allocation. Never evicts an existing tombstone; returns `false`
    /// only when `REJECTED_STREAMS_ENTRY_BUDGET` would be exceeded.
    fn reject_stream(&mut self, stream_id: u64, total_size: u64, first_chunk_len: usize) -> bool {
        let expected_chunks =
            RejectedStreamTombstone::expected_chunk_count(total_size, first_chunk_len);
        if expected_chunks <= 1 {
            self.remove_tombstone(stream_id);
            return true;
        }
        let tombstone = RejectedStreamTombstone::rejected(total_size, first_chunk_len);
        debug_assert!(
            !tombstone.is_complete(),
            "expected_chunks > 1 above must not agree with is_complete()"
        );
        self.try_insert_tombstone(stream_id, tombstone)
    }

    /// Attempts to insert (or replace) a tombstone, respecting
    /// `REJECTED_STREAMS_ENTRY_BUDGET`. Returns `false` without mutating
    /// `rejected_streams` if inserting a new entry would exceed the cap.
    fn try_insert_tombstone(&mut self, stream_id: u64, tombstone: RejectedStreamTombstone) -> bool {
        let is_new_entry = !self.rejected_streams.contains_key(&stream_id);
        if is_new_entry && self.rejected_streams.len() >= REJECTED_STREAMS_ENTRY_BUDGET {
            return false;
        }
        self.rejected_streams.insert(stream_id, tombstone);
        true
    }

    /// Removes a tombstone, if present.
    fn remove_tombstone(&mut self, stream_id: u64) {
        self.rejected_streams.remove(&stream_id);
    }

    /// Returns the writable target range for the next read into
    /// `reservation`. This function is called on every poll of the
    /// underlying socket read -- including polls where nothing is actually
    /// transferred -- so it must stay free of any side effect on the
    /// stream's activity timer. Callers advance progress explicitly via
    /// `record_v5_chunk_progress` after a read that returns at least one
    /// byte.
    ///
    /// Returns a `NotFound` network error (checked by `is_stream_reaped_error`)
    /// if the owning stream was reaped while this reservation was still
    /// live. Callers must treat that as a per-stream discard, not a fatal
    /// connection error: the remainder of the in-flight chunk still has to
    /// be drained off the wire to keep framing intact, but the stream's
    /// backing buffer is already gone.
    pub(crate) fn v5_chunk_target(
        &mut self,
        reservation: StreamChunkReservation,
        read: usize,
    ) -> Result<&mut [u8]> {
        let stream = self
            .active_streams
            .get_mut(&reservation.stream_id)
            .ok_or_else(|| {
                GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::NotFound,
                    "stream reaped while its chunk reservation was still live",
                ))
            })?;
        if read > reservation.len {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "V5 stream read exceeds reserved chunk",
            )));
        }
        let start = reservation.offset + read;
        let chunk_end = reservation.offset + reservation.len;
        stream.buffer.ensure_len_incremental(start, chunk_end);
        let end = chunk_end.min(stream.buffer.as_ref().len());
        Ok(&mut stream.buffer.as_mut_slice()[start..end])
    }

    /// Records that `new_bytes` actually landed in `reservation`'s target
    /// range, keeping the owning stream out of the idle reaper AND crediting
    /// it toward the minimum-sustained-rate window -- even though the chunk
    /// this reservation belongs to has not committed yet. Must only be
    /// called after a read that returned at least one byte, with exactly
    /// the number of bytes that read returned: crediting progress for a
    /// poll that transferred nothing is exactly what let a stalled peer's
    /// live reservation pin a slot indefinitely, and crediting more than
    /// was actually read would let a peer buy rate-window credit it never
    /// paid bandwidth for.
    pub(crate) fn record_v5_chunk_progress(
        &mut self,
        reservation: StreamChunkReservation,
        new_bytes: usize,
    ) {
        if let Some(stream) = self.active_streams.get_mut(&reservation.stream_id) {
            stream.last_activity = std::time::Instant::now();
            stream.total_bytes_progressed = stream.total_bytes_progressed.saturating_add(new_bytes);
        }
    }

    pub(crate) fn commit_v5_chunk(
        &mut self,
        reservation: StreamChunkReservation,
    ) -> Result<Option<CompletedV5Stream>> {
        let completed = {
            let stream = self
                .active_streams
                .get_mut(&reservation.stream_id)
                .ok_or_else(|| {
                    GossipError::Network(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "stream vanished",
                    ))
                })?;
            if reservation.chunk_index != stream.next_chunk_index as usize {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "duplicate V5 stream chunk commit",
                )));
            }
            stream.next_chunk_index = stream.next_chunk_index.checked_add(1).ok_or_else(|| {
                GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "V5 stream chunk index overflow",
                ))
            })?;
            stream.received_size += reservation.len;
            stream.last_activity = std::time::Instant::now();
            stream.all_chunks_received()
        };
        if !completed {
            return Ok(None);
        }
        let stream = self
            .active_streams
            .remove(&reservation.stream_id)
            .expect("completed stream exists");
        Ok(Some(CompletedV5Stream {
            actor_id: stream.actor_id,
            type_hash: stream.type_hash,
            correlation_id: stream.correlation_id,
            is_response: stream.is_response,
            payload: stream.buffer.into_aligned_bytes(),
        }))
    }

    pub fn add_chunk_with_correlation(
        &mut self,
        header: crate::StreamHeader,
        chunk_data: Bytes,
        _schema_hash: Option<u64>,
    ) -> Result<Option<(Bytes, u32, Option<u64>)>> {
        // If stream doesn't exist, we might have missed the start frame or it was cleaned up
        if !self.active_streams.contains_key(&header.stream_id) {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Received chunk for unknown stream_id={}", header.stream_id),
            )));
        }

        let stream = self
            .active_streams
            .get_mut(&header.stream_id)
            .ok_or_else(|| {
                GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!("Received chunk for unknown stream_id={}", header.stream_id),
                ))
            })?;

        if header.total_size != 0 && header.total_size != stream.total_size {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stream total_size mismatch",
            )));
        }

        if stream.received_size + chunk_data.len() > stream.total_size as usize {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Received chunk overflow for stream_id={}", header.stream_id),
            )));
        }

        if header.chunk_size as usize != chunk_data.len() {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "chunk_size does not match chunk_data length",
            )));
        }

        if stream.chunk_stride.is_none() && header.chunk_size > 0 {
            let stride = header.chunk_size as usize;
            stream.chunk_stride = Some(stride);
            let expected =
                u32::try_from((stream.total_size as usize).div_ceil(stride)).map_err(|_| {
                    GossipError::Network(std::io::Error::new(
                        std::io::ErrorKind::InvalidData,
                        "stream chunk count overflows u32",
                    ))
                })?;
            stream.expected_chunks = Some(expected);
        }

        let stride = stream.chunk_stride.unwrap_or(header.chunk_size as usize);
        if header.chunk_size as usize > stride {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "chunk_size exceeds stream stride",
            )));
        }

        let chunk_index = header.chunk_index as usize;
        let offset = chunk_index.checked_mul(stride).ok_or_else(|| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("chunk offset overflow for stream_id={}", header.stream_id),
            ))
        })?;
        let end = offset + chunk_data.len();
        if end > stream.total_size as usize {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Received chunk overflow for stream_id={}", header.stream_id),
            )));
        }

        if let Some(expected) = stream.expected_chunks {
            if header.chunk_index >= expected {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "chunk_index={} is past the {} chunks declared by stream_id={}",
                        chunk_index, expected, header.stream_id
                    ),
                )));
            }

            // Senders chunk with a fixed stride, so every chunk but the last is
            // exactly one stride and the last is the remainder. Pinning this
            // keeps the stride (and therefore the chunk count the completion
            // check relies on) consistent with what actually arrives.
            let want = if header.chunk_index + 1 == expected {
                stream.total_size as usize - offset
            } else {
                stride
            };
            if chunk_data.len() != want {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    format!(
                        "chunk_index={} of stream_id={} has {} bytes, expected {}",
                        chunk_index,
                        header.stream_id,
                        chunk_data.len(),
                        want
                    ),
                )));
            }
        }

        // A repeated chunk index must not advance `received_size`: completion is
        // decided sequentially per chunk, and out-of-order jumps are invalid on
        // the ordered TCP/TLS transport.
        if header.chunk_index < stream.next_chunk_index {
            stream.duplicate_chunks = stream.duplicate_chunks.saturating_add(1);
            warn!(
                stream_id = header.stream_id,
                chunk_index = chunk_index,
                duplicates = stream.duplicate_chunks,
                "Ignoring duplicate stream chunk"
            );
            return Ok(None);
        }
        if header.chunk_index != stream.next_chunk_index {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "out-of-order stream chunk for stream_id={}: got {}, expected {}",
                    header.stream_id, header.chunk_index, stream.next_chunk_index
                ),
            )));
        }

        // CRITICAL_PATH: write chunk directly into final buffer.
        stream.buffer.ensure_len(end);
        stream.buffer.as_mut_slice()[offset..end].copy_from_slice(&chunk_data);
        stream.next_chunk_index = stream.next_chunk_index.checked_add(1).ok_or_else(|| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "stream chunk index overflow",
            ))
        })?;
        stream.received_size += chunk_data.len();
        // Progress, so the idle reaper must not treat this stream as stalled,
        // and so the minimum-sustained-rate window credits it (this path
        // delivers a whole chunk at once rather than incrementally, so
        // unlike the V5 direct-read path there is no separate partial-read
        // credit to double-count against).
        stream.last_activity = std::time::Instant::now();
        stream.total_bytes_progressed = stream
            .total_bytes_progressed
            .saturating_add(chunk_data.len());

        if stream.all_chunks_received() {
            self.assemble_complete_message_with_correlation(header.stream_id)
        } else {
            Ok(None)
        }
    }

    pub fn metadata_for(&self, stream_id: u64) -> Option<(u64, u32, u32, bool)> {
        self.active_streams.get(&stream_id).map(|stream| {
            (
                stream.actor_id,
                stream.type_hash,
                stream.correlation_id,
                stream.is_response,
            )
        })
    }

    /// Drop a partial stream on the V5 cold-path abort signal. Its final
    /// allocation is returned to the pool and no partial data is delivered.
    pub fn abort_stream(&mut self, stream_id: u64) -> bool {
        self.active_streams.remove(&stream_id).is_some()
    }

    pub fn finalize_stream_with_correlation(
        &mut self,
        stream_id: u64,
        schema_hash: Option<u64>,
    ) -> Result<Option<(Bytes, u32, Option<u64>)>> {
        // StreamEnd received - assemble the message
        if let Some(stream) = self.active_streams.get(&stream_id) {
            if stream.schema_hash != schema_hash {
                return Err(GossipError::Network(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "stream schema hash mismatch",
                )));
            }
        }
        self.assemble_complete_message_with_correlation(stream_id)
    }

    fn assemble_complete_message_with_correlation(
        &mut self,
        stream_id: u64,
    ) -> Result<Option<(Bytes, u32, Option<u64>)>> {
        let stream = self.active_streams.remove(&stream_id).ok_or_else(|| {
            GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("Cannot finalize unknown stream_id={}", stream_id),
            ))
        })?;

        // ACTOR_REM_2 R9: the buffer is pre-allocated (zero-filled) to the
        // declared `total_size`. A StreamEnd that arrives before every byte was
        // received must NOT deliver that partially-filled buffer as if it were a
        // complete message — a malicious peer (StreamStart(N) then an immediate
        // StreamEnd) or a sender that aborts mid-transfer would otherwise inject
        // zero-padded / truncated payloads. Reject the incomplete assembly.
        if (stream.received_size as u64) < stream.total_size {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "stream_id={} finalized incomplete: {} of {} bytes received",
                    stream_id, stream.received_size, stream.total_size
                ),
            )));
        }

        // The byte count alone cannot prove the buffer is fully written -- that
        // was the gap a duplicated chunk exploited. Require every chunk index.
        if !stream.all_chunks_received() {
            return Err(GossipError::Network(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!(
                    "stream_id={} finalized with missing chunks ({} duplicates seen)",
                    stream_id, stream.duplicate_chunks
                ),
            )));
        }

        let correlation_id = stream.correlation_id;
        let schema_hash = stream.schema_hash;
        let complete_data = stream.buffer.into_aligned_bytes().into_bytes();

        info!(
            "✅ STREAMING: Assembled complete message for stream_id={} ({} bytes for actor={}, type_hash=0x{:x}, correlation_id={})",
            stream.stream_id,
            complete_data.len(),
            stream.actor_id,
            stream.type_hash,
            correlation_id
        );

        Ok(Some((complete_data, correlation_id, schema_hash)))
    }

    /// Number of streams currently in progress.
    pub fn active_stream_count(&self) -> usize {
        self.active_streams.len()
    }

    /// Returns `None` with zero syscalls when no stream is active. Otherwise
    /// returns the duration until the earliest active stream becomes eligible
    /// for idle or minimum-rate reaping, used to arm `io_task`'s conditional
    /// idle-select reaper timer (`REMOTE-P0-1`).
    pub(crate) fn next_reap_delay(&self) -> Option<std::time::Duration> {
        if self.active_streams.is_empty() {
            return None;
        }
        let now = std::time::Instant::now();
        let earliest = self
            .active_streams
            .values()
            .map(|stream| {
                let idle_at = stream.last_activity
                    + STREAM_IDLE_TIMEOUT
                    + std::time::Duration::from_millis(1);
                let rate_at = stream.rate_window_started_at
                    + MIN_SUSTAINED_RATE_WINDOW
                    + std::time::Duration::from_millis(1);
                idle_at.min(rate_at)
            })
            .min()?;
        Some(earliest.saturating_duration_since(now))
    }

    /// Number of tombstoned (rejected or reaped) stream ids currently
    /// quarantined. Exposed for tests (including `connection_pool`'s, which
    /// drive the production read pipeline directly) that verify the table stays
    /// bounded or that a tombstone is cleaned up.
    #[cfg(test)]
    pub(crate) fn rejected_stream_count(&self) -> usize {
        self.rejected_streams.len()
    }

    /// Clean up in-progress streams that have stopped making genuine byte
    /// progress, or that are not sustaining a minimum transfer rate. A
    /// stream is never reaped merely for its total age: as long as it keeps
    /// clearing both checks below, it survives no matter how long the
    /// transfer takes, so a large or slow-but-healthy transfer is never
    /// evicted mid-flight. Two independent bounds are enforced, because
    /// neither alone is sufficient:
    ///
    /// - Zero progress for `STREAM_IDLE_TIMEOUT`: catches a peer that stops
    ///   advancing bytes entirely, including one that never sends any after
    ///   `StreamStart`.
    /// - Fewer than `MIN_SUSTAINED_BYTES_PER_WINDOW` bytes across a
    ///   `MIN_SUSTAINED_RATE_WINDOW`-wide tumbling window: catches a peer
    ///   that keeps sending just enough to dodge the idle check (e.g. one
    ///   byte every `STREAM_IDLE_TIMEOUT` minus a second) without ever
    ///   sustaining a real transfer rate. Without this, "any progress
    ///   resets the idle clock" lets that peer pin a slot and its share of
    ///   `MAX_INFLIGHT_STREAM_BYTES` for free, forever.
    ///
    /// Returns `false` if the aggregate tombstone budget was exhausted while
    /// trying to quarantine a reaped stream -- see `cleanup_stale_with`.
    /// Production callers (`stream_writer.rs::io_task`) must treat that as
    /// connection-fatal.
    #[must_use]
    pub fn cleanup_stale(&mut self) -> bool {
        self.cleanup_stale_with(
            STREAM_IDLE_TIMEOUT,
            MIN_SUSTAINED_RATE_WINDOW,
            MIN_SUSTAINED_BYTES_PER_WINDOW,
        )
    }

    /// `cleanup_stale` with explicit bounds, so tests do not have to wait
    /// out the production timeouts.
    ///
    /// Does **not** prune `rejected_streams` by wall-clock age, and never
    /// evicts an entry to make room for another: see
    /// `RejectedStreamTombstone`'s invariant for why a tombstone is removed
    /// only once proven done. Returns `false` if
    /// `REJECTED_STREAMS_BITMAP_WORD_BUDGET` refused to tombstone one or
    /// more of the streams reaped by this call -- their trailing chunks
    /// would otherwise hit the fatal "unknown stream_id" path with no
    /// tombstone to catch them, so the caller must treat `false` as
    /// connection-fatal rather than silently losing track of those streams.
    #[must_use]
    pub(crate) fn cleanup_stale_with(
        &mut self,
        idle_timeout: std::time::Duration,
        rate_window: std::time::Duration,
        min_bytes_per_window: usize,
    ) -> bool {
        let before_count = self.active_streams.len();

        // A stream the reaper drops is not necessarily done as far as the
        // sender is concerned -- its next in-flight chunk is already on the
        // wire. Collect enough of each reaped stream's chunk-completion
        // state to tombstone it into `rejected_streams` below: without
        // that, the late chunk hits "unknown stream_id", a fatal protocol
        // error that tears down the whole connection instead of just this
        // stream.
        let mut reaped = Vec::new();
        self.active_streams.retain(|stream_id, stream| {
            let idle = stream.last_activity.elapsed();
            if idle > idle_timeout {
                warn!(
                    stream_id = stream_id,
                    idle_secs = idle.as_secs(),
                    age_secs = stream.started_at.elapsed().as_secs(),
                    received_size = stream.received_size,
                    expected_size = stream.total_size,
                    "Cleaning up stream with no byte progress within the idle timeout"
                );
                reaped.push((
                    *stream_id,
                    stream.total_size,
                    stream.chunk_stride,
                    stream.expected_chunks,
                    stream.next_chunk_index,
                ));
                return false;
            }

            // Tumbling minimum-rate window: only evaluated once a full
            // window has elapsed since it last opened, so a stream still
            // inside its first window is judged by the idle check alone.
            //
            // Credited off `total_bytes_progressed`, not `received_size`:
            // the latter only advances on a full chunk commit, so a single
            // large chunk that is genuinely, steadily progressing would
            // look like zero progress -- and get reaped for insufficient
            // rate -- for as long as it takes to fill. `total_bytes_progressed`
            // advances on every real byte read, committed or not, so it
            // agrees with `last_activity` about what counts as progress.
            let window_elapsed = stream.rate_window_started_at.elapsed();
            if window_elapsed >= rate_window {
                let bytes_this_window = stream
                    .total_bytes_progressed
                    .saturating_sub(stream.progressed_bytes_at_window_start);
                if bytes_this_window < min_bytes_per_window {
                    warn!(
                        stream_id = stream_id,
                        bytes_this_window,
                        min_bytes_per_window,
                        window_secs = window_elapsed.as_secs(),
                        received_size = stream.received_size,
                        expected_size = stream.total_size,
                        "Cleaning up stream that is not sustaining the minimum transfer rate"
                    );
                    reaped.push((
                        *stream_id,
                        stream.total_size,
                        stream.chunk_stride,
                        stream.expected_chunks,
                        stream.next_chunk_index,
                    ));
                    return false;
                }
                // The window is cleared: slide it forward rather than
                // letting it grow unbounded, so the check keeps measuring a
                // *recent* rate rather than a lifetime average (a transfer
                // that starts slow and speeds up must not be penalized
                // forever for its opening window).
                stream.rate_window_started_at = std::time::Instant::now();
                stream.progressed_bytes_at_window_start = stream.total_bytes_progressed;
            }

            true
        });

        let mut budget_exhausted = false;
        for (stream_id, total_size, chunk_stride, expected_chunks, next_chunk_index) in reaped {
            if !self.tombstone_reaped_stream(
                stream_id,
                total_size,
                chunk_stride,
                expected_chunks,
                next_chunk_index,
            ) {
                budget_exhausted = true;
            }
        }

        let removed = before_count - self.active_streams.len();
        if removed > 0 {
            info!(
                removed_count = removed,
                remaining = self.active_streams.len(),
                "Cleaned up stale in-progress streams"
            );
        }

        !budget_exhausted
    }

    /// Quarantines a reaped stream id with zero heap bitmap allocation,
    /// carrying over the sequential `next_chunk_index` progress `stream` had
    /// already committed while active.
    fn tombstone_reaped_stream(
        &mut self,
        stream_id: u64,
        total_size: u64,
        chunk_stride: Option<usize>,
        expected_chunks: Option<u32>,
        next_chunk_index: u32,
    ) -> bool {
        if chunk_stride.is_none() {
            self.remove_tombstone(stream_id);
            return true;
        }
        let tombstone = RejectedStreamTombstone::reaped(
            total_size,
            chunk_stride,
            expected_chunks,
            next_chunk_index,
        );
        if tombstone.is_complete() {
            self.remove_tombstone(stream_id);
            return true;
        }
        self.try_insert_tombstone(stream_id, tombstone)
    }
}

impl Default for StreamingState {
    fn default() -> Self {
        Self::new()
    }
}

fn is_resource_busy(error: &GossipError) -> bool {
    matches!(error, GossipError::Network(io) if io.kind() == std::io::ErrorKind::ResourceBusy)
}

/// True if `error` is `v5_chunk_target`'s "reservation vanished" signal --
/// the owning stream was reaped while a chunk read into it was still in
/// flight. The caller must drain and discard the remainder of that one
/// chunk instead of treating this as a fatal protocol error, mirroring how
/// a resource-pressure rejection is drained rather than tearing down the
/// connection (see `DiscardStreamPayload` in `connection_pool::read_pipeline`).
pub(crate) fn is_stream_reaped_error(error: &GossipError) -> bool {
    matches!(error, GossipError::Network(io) if io.kind() == std::io::ErrorKind::NotFound)
}

fn registry_message_sender_peer_id(msg: &RegistryMessage) -> Option<&PeerId> {
    match msg {
        RegistryMessage::DeltaGossip { delta, .. }
        | RegistryMessage::DeltaGossipResponse { delta, .. } => Some(&delta.sender_peer_id),
        RegistryMessage::FullSyncRequest { sender_peer_id, .. }
        | RegistryMessage::FullSync { sender_peer_id, .. }
        | RegistryMessage::FullSyncResponse { sender_peer_id, .. } => Some(sender_peer_id),
        RegistryMessage::PeerListGossip { .. } => None,
    }
}

/// Process a single read result result using the shared protocol logic.
///
/// This handles:
/// - Gossip messages -> registry.handle_incoming_message
/// - Raw Asks -> handle_raw_ask_request
/// - Responses -> handle_response_message
/// - Actor messages -> registry.actor_message_handler
/// - Streaming messages -> state.streaming (assembly) -> handler
#[cfg(test)]
pub(crate) async fn process_read_result(
    result: MessageReadResult,
    streaming_state: &mut StreamingState,
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    session_source: SocketAddr,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    authenticated_peer_id: Option<&PeerId>,
) -> Result<()> {
    process_read_result_with_instance(
        result,
        streaming_state,
        registry,
        peer_addr,
        session_source,
        None,
        response_correlation,
        response_connection,
        authenticated_peer_id,
    )
    .await
}

/// Process a frame with the exact stream instance when the caller owns the
/// stream task. This identity is carried only through the transport call
/// path; synthetic/test callers use the legacy wrapper above.
pub(crate) async fn process_read_result_with_instance(
    result: MessageReadResult,
    streaming_state: &mut StreamingState,
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    // R-11: this connection's own session discriminator -- see
    // `ReadContext::session_source`. Threaded to
    // `handle_incoming_message` so the restart-sequence exemption is
    // scoped to the exact connection that armed it.
    session_source: SocketAddr,
    connection_instance_id: Option<u64>,
    response_correlation: Option<&crate::connection_pool::CorrelationTracker>,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    authenticated_peer_id: Option<&PeerId>,
) -> Result<()> {
    match result {
        MessageReadResult::RouteBound => {}
        MessageReadResult::Gossip(msg, _correlation_id) => {
            let authenticated_peer_id = authenticated_peer_id
                .or_else(|| response_connection.and_then(|conn| conn.embedded_peer_id.as_ref()));
            // Fail-closed: any gossip frame that carries a claimed sender
            // identity must be attributable to this connection's authenticated
            // identity. Drop if it mismatches OR if there is no authenticated
            // identity to verify against — mirroring the fail-closed PubSub path
            // below. On the live mutually-authenticated TLS path
            // `authenticated_peer_id` is always present, so this only closes
            // non-TLS / pre-identification paths where a forged `sender_peer_id`
            // would otherwise be accepted unchecked.
            if let Some(claimed) = registry_message_sender_peer_id(&msg) {
                match authenticated_peer_id {
                    Some(authenticated) if authenticated == claimed => {}
                    Some(authenticated) => {
                        warn!(
                            peer = %peer_addr,
                            authenticated_peer_id = %authenticated,
                            claimed_peer_id = %claimed,
                            "Dropping gossip message with mismatched authenticated peer identity"
                        );
                        return Ok(());
                    }
                    None => {
                        warn!(
                            peer = %peer_addr,
                            claimed_peer_id = %claimed,
                            "Dropping gossip message with a claimed sender but no authenticated peer identity"
                        );
                        return Ok(());
                    }
                }
            }

            if let Err(e) = crate::connection_pool::handle_incoming_message_with_instance(
                registry.clone(),
                peer_addr,
                session_source,
                connection_instance_id,
                authenticated_peer_id.cloned(),
                msg,
            )
            .await
            {
                warn!(error = %e, "Failed to process gossip message");
            }
        }
        MessageReadResult::AskRaw {
            correlation_id,
            payload,
        } => {
            handle_raw_ask_request(registry, peer_addr, correlation_id, &payload).await;
        }
        MessageReadResult::Response {
            correlation_id,
            payload,
        } => {
            let verified_peer_id = authenticated_peer_id.or_else(|| {
                response_connection.and_then(|conn| conn.authenticated_peer_id.as_ref())
            });
            handle_response_message_with_peer(
                registry,
                peer_addr,
                correlation_id,
                payload,
                response_correlation,
                verified_peer_id,
            )
            .await;
        }
        MessageReadResult::AskNack {
            correlation_id,
            reason,
        } => {
            let verified_peer_id = authenticated_peer_id.or_else(|| {
                response_connection.and_then(|conn| conn.authenticated_peer_id.as_ref())
            });
            handle_response_nack_message_with_peer(
                registry,
                peer_addr,
                correlation_id,
                reason,
                response_correlation,
                verified_peer_id,
            )
            .await;
        }
        MessageReadResult::PubSub { payload } => {
            let authenticated_peer_id = authenticated_peer_id
                .or_else(|| response_connection.and_then(|conn| conn.embedded_peer_id.as_ref()));
            if let Some(authenticated_peer_id) = authenticated_peer_id {
                if let Some(handler) = registry.pubsub_ingress_handler.load().as_ref() {
                    if let Err(e) = handler.handle(authenticated_peer_id, payload) {
                        warn!(peer = %peer_addr, error = %e, "Failed to process PubSub frame");
                    }
                }
            } else {
                warn!(peer = %peer_addr, "Dropping PubSub frame without authenticated peer identity");
            }
        }
        MessageReadResult::Actor {
            msg_type,
            correlation_id,
            actor_id,
            type_hash,
            request_id,
            schema_hash,
            payload,
        } => {
            // Handle actor message directly
            let corr_id = if msg_type == crate::MessageType::ActorAsk as u8 {
                correlation_id
            } else {
                0
            };
            let response_mode = if msg_type == crate::MessageType::ActorAsk as u8 {
                ResponseMode::AutoStream
            } else {
                ResponseMode::InlineOnly
            };
            handle_assembled_message(
                registry,
                peer_addr,
                authenticated_peer_id.or_else(|| {
                    response_connection.and_then(|conn| conn.embedded_peer_id.as_ref())
                }),
                actor_id,
                type_hash,
                payload,
                corr_id,
                request_id,
                schema_hash,
                response_connection,
                response_mode,
            )
            .await;
        }
        MessageReadResult::Streaming {
            msg_type,
            correlation_id,
            schema_hash,
            stream_header,
            chunk_data,
        } => {
            // Handle streaming messages
            match msg_type {
                msg_type
                    if msg_type == crate::MessageType::StreamStart as u8
                        || msg_type == crate::MessageType::StreamResponseStart as u8 =>
                {
                    let pool = registry.connection_pool.aligned_bytes_pool();
                    let is_response = msg_type == crate::MessageType::StreamResponseStart as u8;
                    if let Err(e) = streaming_state.start_stream_with_correlation_and_kind(
                        stream_header,
                        correlation_id,
                        pool,
                        schema_hash,
                        is_response,
                    ) {
                        warn!(error = %e, "Failed to start streaming for stream_id={}", stream_header.stream_id);
                        return Ok(());
                    }
                    if chunk_data.is_empty() {
                        return Ok(());
                    }
                    let metadata = streaming_state.metadata_for(stream_header.stream_id);
                    if let Ok(Some((complete_data, corr_id, schema_hash))) = streaming_state
                        .add_chunk_with_correlation(stream_header, chunk_data, schema_hash)
                    {
                        if metadata
                            .map(|(_, _, _, response)| response)
                            .unwrap_or(is_response)
                        {
                            let verified_peer_id = authenticated_peer_id.or_else(|| {
                                response_connection
                                    .and_then(|conn| conn.authenticated_peer_id.as_ref())
                            });
                            handle_response_message_with_peer(
                                registry,
                                peer_addr,
                                corr_id,
                                crate::AlignedBytes::from_bytes(complete_data)
                                    .expect("stream buffer must be aligned"),
                                response_correlation,
                                verified_peer_id,
                            )
                            .await;
                        } else if let Some((actor_id, type_hash, _, _)) = metadata {
                            handle_assembled_message(
                                registry,
                                peer_addr,
                                authenticated_peer_id.or_else(|| {
                                    response_connection
                                        .and_then(|conn| conn.embedded_peer_id.as_ref())
                                }),
                                actor_id,
                                type_hash,
                                crate::AlignedBytes::from_bytes(complete_data)
                                    .expect("stream buffer must be aligned"),
                                corr_id,
                                None,
                                schema_hash,
                                response_connection,
                                ResponseMode::AutoStream,
                            )
                            .await;
                        }
                    }
                }
                msg_type
                    if msg_type == crate::MessageType::StreamData as u8
                        || msg_type == crate::MessageType::StreamResponseData as u8 =>
                {
                    let Some((actor_id, type_hash, _, is_response)) =
                        streaming_state.metadata_for(stream_header.stream_id)
                    else {
                        warn!(
                            stream_id = stream_header.stream_id,
                            "Dropping stream chunk without start"
                        );
                        return Ok(());
                    };
                    if let Ok(Some((complete_data, corr_id, schema_hash))) = streaming_state
                        .add_chunk_with_correlation(stream_header, chunk_data, schema_hash)
                    {
                        if is_response {
                            let verified_peer_id = authenticated_peer_id.or_else(|| {
                                response_connection
                                    .and_then(|conn| conn.authenticated_peer_id.as_ref())
                            });
                            handle_response_message_with_peer(
                                registry,
                                peer_addr,
                                corr_id,
                                crate::AlignedBytes::from_bytes(complete_data)
                                    .expect("stream buffer must be aligned"),
                                response_correlation,
                                verified_peer_id,
                            )
                            .await;
                        } else {
                            handle_assembled_message(
                                registry,
                                peer_addr,
                                authenticated_peer_id.or_else(|| {
                                    response_connection
                                        .and_then(|conn| conn.embedded_peer_id.as_ref())
                                }),
                                actor_id,
                                type_hash,
                                crate::AlignedBytes::from_bytes(complete_data)
                                    .expect("stream buffer must be aligned"),
                                corr_id,
                                None,
                                schema_hash,
                                response_connection,
                                ResponseMode::AutoStream,
                            )
                            .await;
                        }
                    }
                }
                msg_type if msg_type == crate::MessageType::StreamEnd as u8 => {
                    // StreamEnd indicates the end of an incoming REQUEST (streaming tell/ask)
                    if let Ok(Some((complete_data, corr_id, schema_hash))) = streaming_state
                        .finalize_stream_with_correlation(stream_header.stream_id, schema_hash)
                    {
                        handle_assembled_message(
                            registry,
                            peer_addr,
                            authenticated_peer_id.or_else(|| {
                                response_connection.and_then(|conn| conn.embedded_peer_id.as_ref())
                            }),
                            stream_header.actor_id,
                            stream_header.type_hash,
                            crate::AlignedBytes::from_bytes(complete_data)
                                .expect("stream buffer must be aligned"),
                            corr_id,
                            None,
                            schema_hash,
                            response_connection,
                            ResponseMode::AutoStream,
                        )
                        .await;
                    }
                }
                msg_type if msg_type == crate::MessageType::StreamResponseEnd as u8 => {
                    // StreamResponseEnd indicates the end of an incoming RESPONSE (from a remote ask)
                    if let Ok(Some((complete_data, corr_id, _schema_hash))) = streaming_state
                        .finalize_stream_with_correlation(stream_header.stream_id, schema_hash)
                    {
                        if corr_id != 0 {
                            let verified_peer_id = authenticated_peer_id.or_else(|| {
                                response_connection
                                    .and_then(|conn| conn.authenticated_peer_id.as_ref())
                            });
                            handle_response_message_with_peer(
                                registry,
                                peer_addr,
                                corr_id,
                                crate::AlignedBytes::from_bytes(complete_data)
                                    .expect("stream buffer must be aligned"),
                                response_correlation,
                                verified_peer_id,
                            )
                            .await;
                        } else {
                            // Ignore streaming response with correlation_id=0
                        }
                    }
                }
                _ => {
                    warn!("Unknown streaming message type: 0x{:02x}", msg_type);
                }
            }
        }
        MessageReadResult::StreamAbort { stream_id, reason } => {
            if !streaming_state.abort_stream(stream_id) {
                warn!(
                    stream_id,
                    reason, "Ignoring V5 stream abort for unknown stream"
                );
            }
        }
        MessageReadResult::Raw(_payload) => {
            #[cfg(any(test, feature = "test-helpers", debug_assertions))]
            {
                if std::env::var("ICANACT_REMOTE_TYPED_TELL_CAPTURE").is_ok() {
                    crate::test_helpers::record_raw_payload(_payload.clone());
                    crate::test_helpers::record_raw_payload_for(
                        registry.bind_addr,
                        _payload.clone(),
                    );
                }
            }
        }
        MessageReadResult::DirectAsk {
            correlation_id,
            request_id,
            payload,
        } => {
            // Fast-path DirectAsk bypasses the handler and RegistryMessage
            // overhead entirely -- there is no registered application
            // handler for it in any build mode, so it must never fabricate
            // a response from the caller's own request bytes. This used to
            // echo the request back under cfg(any(test, feature =
            // "test-helpers", debug_assertions)) and only NACK in release,
            // so a debug binary and a release binary answered a DirectAsk
            // differently. Every build mode now NACKs identically.
            //
            // request_id isn't consumed yet -- no dispatcher exists for
            // DirectAsk to hand it to -- but it was already fail-closed
            // validated (nonzero) by the parser.
            let _ = (payload, request_id);
            send_ask_nack_nonblocking(
                registry,
                peer_addr,
                response_connection,
                correlation_id,
                crate::framing::AskNackReason::NoDispatcher,
            );
        }
        MessageReadResult::DirectResponse {
            correlation_id,
            payload,
        } => {
            // Fast-path DirectResponse
            // The payload is the raw response data (no length prefix)
            // The payload contains only the direct frame body.
            // Deliver to correlation tracker - zero-copy using the payload directly
            let verified_peer_id = authenticated_peer_id.or_else(|| {
                response_connection.and_then(|conn| conn.authenticated_peer_id.as_ref())
            });
            handle_response_message_with_peer(
                registry,
                peer_addr,
                correlation_id,
                payload,
                response_correlation,
                verified_peer_id,
            )
            .await;
        }
    }

    Ok(())
}

fn resolve_response_stream_handle(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
) -> Option<Arc<crate::connection_pool::LockFreeStreamHandle>> {
    if let Some(handle) = response_connection.and_then(|conn| conn.stream_handle.as_ref().cloned())
    {
        return Some(handle);
    }
    let pool = &registry.connection_pool;
    if let Some(peer_id) = pool.get_peer_id_by_addr(&peer_addr)
        && let Some(conn) = pool.get_connection_by_peer_id(&peer_id)
        && let Some(handle) = conn.stream_handle.as_ref().cloned()
    {
        return Some(handle);
    }
    pool.get_connection_by_addr(&peer_addr)
        .and_then(|conn| conn.stream_handle.as_ref().cloned())
}

/// Non-blocking ask NACK emission safe to invoke directly on `io_task`.
/// Routes through `immediate_write_queue` first so a saturated `write_queue`
/// can never self-deadlock `io_task` on `write_queue.push().await`.
fn send_ask_nack_nonblocking(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    correlation_id: u32,
    reason: crate::framing::AskNackReason,
) {
    if let Some(stream_handle) =
        resolve_response_stream_handle(registry, peer_addr, response_connection)
    {
        if let Err(e) = stream_handle.try_write_ask_nack_immediate(correlation_id, reason) {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id,
                "Failed to enqueue non-blocking ask NACK"
            );
        }
    } else {
        warn!(
            peer = %peer_addr,
            correlation_id,
            "No stream handle found for non-blocking ask NACK"
        );
    }
}

/// Non-blocking inline response emission safe to invoke directly on `io_task`.
fn send_inline_response_nonblocking(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    correlation_id: u32,
    response: bytes::Bytes,
) {
    if let Some(stream_handle) =
        resolve_response_stream_handle(registry, peer_addr, response_connection)
    {
        if let Err(e) = stream_handle.try_write_inline_response_immediate(correlation_id, response)
        {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id,
                "Failed to enqueue non-blocking inline response"
            );
        }
    } else {
        warn!(
            peer = %peer_addr,
            correlation_id,
            "No stream handle found for non-blocking inline response"
        );
    }
}

const MAX_FALLBACK_INFLIGHT_STREAMING_REPLIES: usize = 64;
static FALLBACK_INFLIGHT_STREAMING_REPLIES: AtomicUsize = AtomicUsize::new(0);

struct FallbackStreamingReplyGuard;

impl FallbackStreamingReplyGuard {
    fn try_acquire() -> Option<Self> {
        crate::connection_pool::try_acquire_bounded_slot(
            &FALLBACK_INFLIGHT_STREAMING_REPLIES,
            MAX_FALLBACK_INFLIGHT_STREAMING_REPLIES,
        )
        .then_some(Self)
    }
}

impl Drop for FallbackStreamingReplyGuard {
    fn drop(&mut self) {
        FALLBACK_INFLIGHT_STREAMING_REPLIES.fetch_sub(1, Ordering::AcqRel);
    }
}

/// Spawn a bounded detached streaming reply off `io_task` so
/// `handle_assembled_message` never self-deadlocks awaiting `stream_gate` or
/// `streaming_queue` space that only `io_task` drains (including during the
/// first-frame accept handoff). When the per-connection cap is saturated,
/// NACKs immediately with `AskNackReason::Backpressure`.
fn spawn_streaming_response_nonblocking(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    correlation_id: u32,
    response: bytes::Bytes,
) {
    if let Some(stream_handle) =
        resolve_response_stream_handle(registry, peer_addr, response_connection)
    {
        let Some(guard) = stream_handle.try_acquire_streaming_reply_guard() else {
            warn!(
                peer = %peer_addr,
                correlation_id,
                "In-flight streaming reply cap reached; NACKing with backpressure"
            );
            send_ask_nack_nonblocking(
                registry,
                peer_addr,
                response_connection,
                correlation_id,
                crate::framing::AskNackReason::Backpressure,
            );
            return;
        };
        tokio::spawn(async move {
            let _guard = guard;
            let mut stream_started = false;
            if let Err(e) = stream_handle
                .stream_response_bytes_tracked(response, correlation_id, Some(&mut stream_started))
                .await
            {
                warn!(
                    peer = %peer_addr,
                    error = %e,
                    correlation_id,
                    stream_started,
                    "Failed to send streaming response"
                );
                if !stream_started
                    && !matches!(e, GossipError::ConnectionClosed(_) | GossipError::Shutdown)
                    && let Ok(header) = crate::framing::try_write_ask_nack_header(
                        correlation_id,
                        e.ask_nack_reason(),
                    )
                {
                    let _ = stream_handle
                        .write_header_and_payload_control_inline_immediate_nonblocking(
                            header,
                            16,
                            bytes::Bytes::new(),
                        )
                        .or_else(|_| {
                            stream_handle.write_header_and_payload_control_inline_nonblocking(
                                header,
                                16,
                                bytes::Bytes::new(),
                            )
                        });
                }
            }
        });
    } else {
        let Some(guard) = FallbackStreamingReplyGuard::try_acquire() else {
            warn!(
                peer = %peer_addr,
                correlation_id,
                "Fallback streaming reply cap reached; NACKing with backpressure"
            );
            let registry = Arc::clone(registry);
            let response_connection = response_connection.cloned();
            tokio::spawn(async move {
                send_ask_nack_nonblocking(
                    &registry,
                    peer_addr,
                    response_connection.as_ref(),
                    correlation_id,
                    crate::framing::AskNackReason::Backpressure,
                );
            });
            return;
        };
        let registry = Arc::clone(registry);
        tokio::spawn(async move {
            let _guard = guard;
            send_streaming_response(&registry, peer_addr, correlation_id, response).await;
        });
    }
}

/// Non-blocking aligned inline response emission safe to invoke directly on
/// `io_task`. Falls back to `send_inline_response_aligned` only when no
/// `LockFreeStreamHandle` exists.
async fn send_inline_response_aligned_nonblocking(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    correlation_id: u32,
    response: crate::AlignedBytes,
) {
    if let Some(stream_handle) =
        resolve_response_stream_handle(registry, peer_addr, response_connection)
    {
        if let Err(e) =
            stream_handle.try_write_inline_response_immediate(correlation_id, response.into_bytes())
        {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id,
                "Failed to enqueue non-blocking aligned inline response"
            );
        }
    } else {
        send_inline_response_aligned(registry, peer_addr, correlation_id, response).await;
    }
}

/// Non-blocking pooled inline response emission safe to invoke directly on
/// `io_task`. Falls back to `send_pooled_response` only when no
/// `LockFreeStreamHandle` exists.
async fn send_pooled_response_nonblocking(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    correlation_id: u32,
    payload: crate::typed::PooledPayload,
    prefix: Option<[u8; 16]>,
    payload_len: usize,
) {
    if let Some(stream_handle) =
        resolve_response_stream_handle(registry, peer_addr, response_connection)
    {
        if let Err(e) = stream_handle.try_write_pooled_response_immediate(
            correlation_id,
            payload,
            prefix,
            payload_len,
        ) {
            warn!(
                peer = %peer_addr,
                error = %e,
                correlation_id,
                "Failed to enqueue non-blocking pooled response"
            );
        }
    } else {
        send_pooled_response(
            registry,
            peer_addr,
            correlation_id,
            payload,
            prefix,
            payload_len,
        )
        .await;
    }
}

enum ResponseMode {
    InlineOnly,
    AutoStream,
}

fn should_stream_response(
    registry: &Arc<GossipRegistry>,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    response_len: usize,
    response_mode: ResponseMode,
) -> bool {
    // Absolute correctness bound: the reader rejects frames larger than max_message_size.
    // `msg_len` on the wire is ASK_RESPONSE_HEADER_LEN + payload_len (length prefix excluded).
    let inline_payload_limit = registry
        .config
        .max_message_size
        .saturating_sub(crate::framing::ASK_RESPONSE_HEADER_LEN);
    if response_len > inline_payload_limit {
        return true;
    }

    match response_mode {
        ResponseMode::InlineOnly => false,
        ResponseMode::AutoStream => {
            // Prefer streaming for large-ish payloads to avoid huge inline frames.
            let _ = response_connection; // threshold is currently a global constant
            let threshold = crate::connection_pool::STREAMING_THRESHOLD;
            response_len > threshold
        }
    }
}

fn resolve_sync_ask_result(
    result: Result<crate::registry::AskDisposition>,
    guard_slot: &crate::ask_responder::AskContextGuardSlot,
) -> Result<Option<ActorResponse>> {
    match result {
        Ok(crate::registry::AskDisposition::Deferred) => Ok(None),
        Ok(disposition) => {
            if !guard_slot.claim_for_sync_disposition() {
                return Ok(None);
            }
            match disposition {
                crate::registry::AskDisposition::Immediate(response) => Ok(Some(response)),
                crate::registry::AskDisposition::ImmediateBytes(response) => {
                    Ok(Some(ActorResponse::Bytes(response)))
                }
                crate::registry::AskDisposition::ImmediateAligned(response) => {
                    Ok(Some(ActorResponse::Aligned(response)))
                }
                crate::registry::AskDisposition::ImmediatePooled {
                    payload,
                    prefix,
                    payload_len,
                } => Ok(Some(ActorResponse::Pooled {
                    payload,
                    prefix,
                    payload_len,
                })),
                crate::registry::AskDisposition::Deferred => Ok(None),
                crate::registry::AskDisposition::Nack(reason) => {
                    Err(GossipError::AskNacked(reason))
                }
            }
        }
        Err(err) => {
            if !guard_slot.claim_for_sync_disposition() {
                return Ok(None);
            }
            Err(err)
        }
    }
}

async fn handle_assembled_message(
    registry: &Arc<GossipRegistry>,
    peer_addr: SocketAddr,
    authenticated_peer_id: Option<&PeerId>,
    actor_id: u64,
    type_hash: u32,
    complete_data: crate::AlignedBytes,
    corr_id: u32,
    request_id: Option<u64>,
    _schema_hash: Option<u64>,
    response_connection: Option<&Arc<crate::connection_pool::LockFreeConnection>>,
    response_mode: ResponseMode,
) {
    // Complete message assembled - route to actor
    // corr_id == 0 means tell (fire-and-forget), non-zero means ask (expects response)
    let correlation_opt = if corr_id == 0 { None } else { Some(corr_id) };
    let response = if corr_id == 0 {
        if let Some(cell) = registry.actor_tell_handler_sync_context.load_full() {
            cell.handle(
                actor_id,
                type_hash,
                complete_data,
                crate::TellContext::new(authenticated_peer_id),
            )
            .map(|_| None)
        } else if let Some(cell) = registry.actor_tell_handler_sync.load_full() {
            cell.handle(actor_id, type_hash, complete_data)
                .map(|_| None)
        } else {
            registry
                .handle_actor_message(actor_id, type_hash, complete_data, correlation_opt)
                .await
        }
    } else if let Some(cell) = registry.actor_ask_immediate_handler_sync.load_full() {
        if cell.can_handle(actor_id, type_hash) {
            cell.handle(actor_id, type_hash, complete_data).and_then(
                |disposition| match disposition {
                    crate::registry::AskDisposition::Immediate(response) => Ok(Some(response)),
                    crate::registry::AskDisposition::ImmediateBytes(response) => {
                        Ok(Some(ActorResponse::Bytes(response)))
                    }
                    crate::registry::AskDisposition::ImmediateAligned(response) => {
                        Ok(Some(ActorResponse::Aligned(response)))
                    }
                    crate::registry::AskDisposition::ImmediatePooled {
                        payload,
                        prefix,
                        payload_len,
                    } => Ok(Some(ActorResponse::Pooled {
                        payload,
                        prefix,
                        payload_len,
                    })),
                    crate::registry::AskDisposition::Deferred => Ok(None),
                    crate::registry::AskDisposition::Nack(reason) => {
                        Err(GossipError::AskNacked(reason))
                    }
                },
            )
        } else if let Some(cell) = registry.actor_ask_handler_sync.load_full() {
            if let Some(stream_handle) =
                response_connection.and_then(|conn| conn.stream_handle.as_ref().cloned())
            {
                let guard_slot = crate::ask_responder::AskContextGuardSlot::new();
                let context = crate::AskContext::from_stream_handle_with_guard_slot(
                    corr_id,
                    &stream_handle,
                    authenticated_peer_id,
                    request_id,
                    &guard_slot,
                );
                resolve_sync_ask_result(
                    cell.handle(actor_id, type_hash, complete_data, context),
                    &guard_slot,
                )
            } else {
                registry
                    .handle_actor_message(actor_id, type_hash, complete_data, correlation_opt)
                    .await
            }
        } else {
            registry
                .handle_actor_message(actor_id, type_hash, complete_data, correlation_opt)
                .await
        }
    } else if let Some(cell) = registry.actor_ask_handler_sync.load_full() {
        if let Some(stream_handle) =
            response_connection.and_then(|conn| conn.stream_handle.as_ref().cloned())
        {
            let guard_slot = crate::ask_responder::AskContextGuardSlot::new();
            let context = crate::AskContext::from_stream_handle_with_guard_slot(
                corr_id,
                &stream_handle,
                authenticated_peer_id,
                request_id,
                &guard_slot,
            );
            resolve_sync_ask_result(
                cell.handle(actor_id, type_hash, complete_data, context),
                &guard_slot,
            )
        } else {
            registry
                .handle_actor_message(actor_id, type_hash, complete_data, correlation_opt)
                .await
        }
    } else {
        registry
            .handle_actor_message(actor_id, type_hash, complete_data, correlation_opt)
            .await
    };

    match response {
        Ok(Some(response)) => {
            // Only send response for asks (non-zero correlation_id)
            if corr_id != 0 {
                match response {
                    ActorResponse::Bytes(response) => {
                        if should_stream_response(
                            registry,
                            response_connection,
                            response.len(),
                            response_mode,
                        ) {
                            spawn_streaming_response_nonblocking(
                                registry,
                                peer_addr,
                                response_connection,
                                corr_id,
                                response,
                            );
                        } else {
                            send_inline_response_nonblocking(
                                registry,
                                peer_addr,
                                response_connection,
                                corr_id,
                                response,
                            );
                        }
                    }
                    ActorResponse::Aligned(response) => {
                        if should_stream_response(
                            registry,
                            response_connection,
                            response.len(),
                            response_mode,
                        ) {
                            let bytes = response.into_bytes();
                            spawn_streaming_response_nonblocking(
                                registry,
                                peer_addr,
                                response_connection,
                                corr_id,
                                bytes,
                            );
                        } else {
                            send_inline_response_aligned_nonblocking(
                                registry,
                                peer_addr,
                                response_connection,
                                corr_id,
                                response,
                            )
                            .await;
                        }
                    }
                    ActorResponse::Pooled {
                        payload,
                        prefix,
                        payload_len,
                    } => {
                        if should_stream_response(
                            registry,
                            response_connection,
                            payload_len,
                            response_mode,
                        ) {
                            // Fallback to copying for oversize pooled responses so the caller doesn't
                            // time out on a valid response.
                            let mut buf = bytes::BytesMut::with_capacity(payload_len);
                            if let Some(p) = prefix {
                                buf.extend_from_slice(&p); // ALLOW_COPY
                            }
                            let mut payload = payload;
                            while payload.has_remaining() {
                                let chunk = payload.chunk();
                                if chunk.is_empty() {
                                    break;
                                }
                                buf.extend_from_slice(chunk); // ALLOW_COPY
                                let len = chunk.len();
                                payload.advance(len);
                            }
                            let bytes = buf.freeze();

                            spawn_streaming_response_nonblocking(
                                registry,
                                peer_addr,
                                response_connection,
                                corr_id,
                                bytes,
                            );
                        } else {
                            send_pooled_response_nonblocking(
                                registry,
                                peer_addr,
                                response_connection,
                                corr_id,
                                payload,
                                prefix,
                                payload_len,
                            )
                            .await;
                        }
                    }
                }
            }
        }
        Ok(None) => {}
        Err(e) => {
            // Only NACK asks (non-zero correlation_id); a tell has no waiter.
            if corr_id != 0 {
                send_ask_nack_nonblocking(
                    registry,
                    peer_addr,
                    response_connection,
                    corr_id,
                    e.ask_nack_reason(),
                );
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use tokio::io::AsyncReadExt;

    /// Item 2: a DirectAsk has no registered application handler in any
    /// build mode. Before this fix, test/test-helpers/debug builds echoed
    /// the request bytes back as a fabricated DirectResponse, so a debug
    /// binary and a release binary answered the same request differently.
    /// Now every build mode NACKs identically -- no fabricated reply, ever.
    #[tokio::test]
    async fn direct_ask_never_echoes_and_always_nacks() {
        let addr: SocketAddr = "127.0.0.1:19996".parse().unwrap();
        let config = crate::GossipConfig {
            key_pair: Some(crate::KeyPair::new_for_testing(
                "direct-ask-never-echoes-self",
            )),
            ..Default::default()
        };
        let registry = crate::registry::GossipRegistry::<()>::new(addr, config);

        let (io, mut peer_io) = tokio::io::duplex(256);
        let (stream_handle, _writer_task, _reader_task) =
            crate::connection_pool::LockFreeStreamHandle::new(
                io,
                addr,
                crate::connection_pool::ChannelId::Global,
                crate::connection_pool::BufferConfig::default(),
                None,
                None,
            );
        let mut conn = crate::connection_pool::LockFreeConnection::new(
            addr,
            crate::connection_pool::ConnectionDirection::Inbound,
        );
        conn.stream_handle = Some(Arc::new(stream_handle));
        conn.set_state(crate::connection_pool::ConnectionState::Connected);
        let peer_id = crate::KeyPair::new_for_testing("direct-ask-never-echoes-peer").peer_id();
        registry
            .connection_pool
            .add_connection_by_peer_id(peer_id, addr, Arc::new(conn));

        let registry = Arc::new(registry);
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let request_payload = b"do-not-echo-me-back";
        let mut streaming_state = StreamingState::new();
        process_read_result(
            MessageReadResult::DirectAsk {
                correlation_id: 4242,
                request_id: 99,
                payload: crate::AlignedBytes::from_pooled_slice(request_payload, pool),
            },
            &mut streaming_state,
            &registry,
            addr,
            addr,
            None,
            None,
            None,
        )
        .await
        .unwrap();

        let mut frame = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN];
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            peer_io.read_exact(&mut frame),
        )
        .await
        .expect("a NACK must be sent immediately, not left to a timeout")
        .expect("peer must receive the NACK frame");

        let control = crate::framing::decode_control(frame[..4].try_into().unwrap())
            .expect("valid control word");
        // Never a DirectResponse (which would carry the echoed bytes as its
        // payload): always the NACK-flagged Response frame.
        assert_eq!(control.kind, crate::framing::WireKind::Response);
        assert_eq!(u32::from_be_bytes(frame[4..8].try_into().unwrap()), 4242);
        assert_eq!(
            crate::framing::ask_nack_reason(&frame[4..]),
            Some(crate::framing::AskNackReason::NoDispatcher)
        );
    }

    #[test]
    fn streaming_rejects_oversize() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let header = crate::StreamHeader {
            stream_id: 1,
            total_size: (crate::MAX_STREAM_SIZE as u64) + 1,
            chunk_size: 0,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };

        assert!(
            state
                .start_stream_with_correlation(header, 1, pool, None)
                .is_err()
        );
    }

    #[test]
    fn streaming_enforces_per_connection_inflight_budget() {
        // A peer must not be able to force unbounded eager allocation by opening
        // many max-size streams: the SUM of declared in-flight sizes is capped.
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let per = crate::MAX_STREAM_SIZE as u64;
        let allowed = crate::MAX_INFLIGHT_STREAM_BYTES / crate::MAX_STREAM_SIZE;

        for i in 0..allowed as u64 {
            let header = crate::StreamHeader {
                stream_id: i,
                total_size: per,
                chunk_size: 0,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .start_stream_with_correlation(header, 1, pool.clone(), None)
                .expect("streams within the budget are accepted");
        }

        // One more max-size stream would push the aggregate over the budget.
        let header = crate::StreamHeader {
            stream_id: 9999,
            total_size: per,
            chunk_size: 0,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        assert!(
            state
                .start_stream_with_correlation(header, 1, pool, None)
                .is_err(),
            "aggregate in-flight stream allocation must be bounded per connection"
        );
    }

    #[test]
    fn streaming_reassembles_into_final_buffer() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let start = crate::StreamHeader {
            stream_id: 42,
            total_size: 8,
            chunk_size: 0,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 7,
        };
        state
            .start_stream_with_correlation(start, 9, pool.clone(), None)
            .unwrap();

        let chunk0 = crate::StreamHeader {
            stream_id: 42,
            total_size: 8,
            chunk_size: 4,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 7,
        };
        let chunk1 = crate::StreamHeader {
            stream_id: 42,
            total_size: 8,
            chunk_size: 4,
            chunk_index: 1,
            type_hash: 1,
            actor_id: 7,
        };

        assert!(
            state
                .add_chunk_with_correlation(chunk0, Bytes::from_static(b"abcd"), None)
                .unwrap()
                .is_none()
        );
        let assembled = state
            .add_chunk_with_correlation(chunk1, Bytes::from_static(b"efgh"), None)
            .unwrap()
            .expect("assembled");
        assert_eq!(assembled.0.as_ref(), b"abcdefgh");
        assert_eq!(assembled.1, 9);
        assert_eq!(assembled.2, None);
    }

    #[test]
    fn finalize_incomplete_stream_is_rejected() {
        // ACTOR_REM_2 R9: a StreamEnd arriving before all declared bytes are
        // received must NOT deliver the pre-allocated, zero-padded buffer as a
        // complete message.
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let start = crate::StreamHeader {
            stream_id: 7,
            total_size: 8,
            chunk_size: 0,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 2,
        };
        state
            .start_stream_with_correlation(start, 3, pool.clone(), None)
            .unwrap();

        // Only 4 of the declared 8 bytes are delivered.
        let chunk0 = crate::StreamHeader {
            stream_id: 7,
            total_size: 8,
            chunk_size: 4,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 2,
        };
        assert!(
            state
                .add_chunk_with_correlation(chunk0, Bytes::from_static(b"abcd"), None)
                .unwrap()
                .is_none(),
            "a 4-of-8 stream is not complete"
        );

        // StreamEnd (finalize) arrives early: must error, not deliver padding.
        assert!(
            state.finalize_stream_with_correlation(7, None).is_err(),
            "R9: finalizing an incomplete stream must be rejected"
        );
    }

    #[test]
    fn finalize_empty_stream_is_allowed() {
        // A legitimately zero-length payload (total_size == 0) is complete on
        // finalize and must not be rejected by the R9 completeness check.
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let start = crate::StreamHeader {
            stream_id: 8,
            total_size: 0,
            chunk_size: 0,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 2,
        };
        state
            .start_stream_with_correlation(start, 5, pool.clone(), None)
            .unwrap();
        let out = state
            .finalize_stream_with_correlation(8, None)
            .expect("empty stream finalizes")
            .expect("empty stream yields a message");
        assert_eq!(out.0.as_ref(), b"");
        assert_eq!(out.1, 5);
    }

    #[test]
    fn finalize_empty_stream_survives_exhausted_pool() {
        let pool = Arc::new(crate::AlignedBytesPool::new(2));
        let _checked_out: Vec<_> =
            std::iter::from_fn(|| (pool.available_count() > 0).then(|| pool.get_buffer(64)))
                .collect();
        assert_eq!(pool.available_count(), 0, "pool must be fully checked out");

        let mut state = StreamingState::new();
        let start = crate::StreamHeader {
            stream_id: 99,
            total_size: 0,
            chunk_size: 0,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 2,
        };
        state
            .start_stream_with_correlation(start, 11, pool, None)
            .expect("zero-length stream must start with an exhausted pool");
        let out = state
            .finalize_stream_with_correlation(99, None)
            .expect("zero-length stream must finalize")
            .expect("empty stream yields a message");
        assert_eq!(out.0.as_ref(), b"");
        assert_eq!(out.1, 11);
    }

    /// Helpers for the chunk-integrity tests below.
    mod chunk_integrity {
        use super::*;

        pub(super) const STRIDE: usize = 8;

        pub(super) fn start(state: &mut StreamingState, stream_id: u64, total_size: u64) {
            let pool = Arc::new(crate::AlignedBytesPool::default());
            let header = crate::StreamHeader {
                stream_id,
                total_size,
                chunk_size: 0,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .start_stream_with_correlation(header, 7, pool, None)
                .expect("stream start is accepted");
        }

        pub(super) fn chunk(
            state: &mut StreamingState,
            stream_id: u64,
            total_size: u64,
            chunk_index: u32,
            payload: &[u8],
        ) -> Result<Option<(Bytes, u32, Option<u64>)>> {
            let header = crate::StreamHeader {
                stream_id,
                total_size,
                chunk_size: payload.len() as u32,
                chunk_index,
                type_hash: 0,
                actor_id: 0,
            };
            state.add_chunk_with_correlation(header, Bytes::copy_from_slice(payload), None)
        }
    }

    /// A duplicated chunk must not be able to stand in for a chunk that never
    /// arrived. Counting only received *bytes* let `received_size` reach
    /// `total_size` while a hole in the pre-allocated (zero-filled) buffer was
    /// never written, so a corrupt, zero-padded payload was delivered to the
    /// actor as a complete message.
    #[test]
    fn duplicate_chunk_never_substitutes_for_a_missing_chunk() {
        use chunk_integrity::{STRIDE, chunk, start};

        let mut state = StreamingState::new();
        let total = (STRIDE * 2) as u64;
        start(&mut state, 1, total);

        let first = [0xAAu8; STRIDE];
        assert!(
            chunk(&mut state, 1, total, 0, &first)
                .expect("first chunk is accepted")
                .is_none(),
            "a single chunk of a two-chunk stream must not complete it"
        );

        // Chunk 0 again -- a retransmit. Chunk 1 never arrives.
        let completed = chunk(&mut state, 1, total, 0, &first);

        match completed {
            Err(_) => {}
            Ok(None) => {}
            Ok(Some((data, _, _))) => panic!(
                "stream completed on a duplicated chunk while chunk 1 was never \
                 received; delivered {} bytes with tail {:?}",
                data.len(),
                &data[STRIDE..]
            ),
        }
    }

    /// A duplicate that arrives alongside the full set must not corrupt the
    /// payload or the accounting: the assembled message is still byte-exact.
    #[test]
    fn duplicate_chunk_does_not_corrupt_a_complete_stream() {
        use chunk_integrity::{STRIDE, chunk, start};

        let mut state = StreamingState::new();
        let total = (STRIDE * 2) as u64;
        start(&mut state, 2, total);

        let first = [0xAAu8; STRIDE];
        let second = [0xBBu8; STRIDE];

        assert!(chunk(&mut state, 2, total, 0, &first).unwrap().is_none());
        // Retransmit of chunk 0 before chunk 1 lands.
        let _ = chunk(&mut state, 2, total, 0, &first);
        let completed = chunk(&mut state, 2, total, 1, &second)
            .expect("final chunk is accepted")
            .expect("stream completes once every chunk has arrived");

        let mut expected = Vec::new();
        expected.extend_from_slice(&first);
        expected.extend_from_slice(&second);
        assert_eq!(
            completed.0.as_ref(),
            expected.as_slice(),
            "assembled payload must be byte-exact despite the duplicate"
        );
    }

    /// Over ordered TCP/TLS, out-of-order chunk arrival is invalid and must be
    /// rejected rather than allocating a sparse bitmap or jumping ahead in the
    /// receive buffer (`REMOTE-P0-1`).
    #[test]
    fn out_of_order_chunks_are_rejected_on_ordered_transport() {
        use chunk_integrity::{STRIDE, chunk, start};

        let mut state = StreamingState::new();
        let total = (STRIDE * 3) as u64;
        start(&mut state, 3, total);

        let c2 = [0x33u8; STRIDE];
        assert!(
            chunk(&mut state, 3, total, 2, &c2).is_err(),
            "out-of-order chunk index 2 before chunk 0 must be rejected"
        );
    }

    /// A chunk index past the declared end of the stream must be rejected
    /// rather than silently ignored or written out of range.
    #[test]
    fn chunk_index_beyond_declared_length_is_rejected() {
        use chunk_integrity::{STRIDE, chunk, start};

        let mut state = StreamingState::new();
        let total = (STRIDE * 2) as u64;
        start(&mut state, 4, total);

        let payload = [0xCCu8; STRIDE];
        assert!(
            chunk(&mut state, 4, total, 7, &payload).is_err(),
            "chunk_index 7 of a two-chunk stream must be rejected"
        );
    }

    /// A stream that keeps receiving chunks must not be reaped just because it
    /// has been running a long time. Reaping keyed on age-since-start killed
    /// legitimately slow or large transfers mid-flight, failing the sender's
    /// ask with no server-side diagnostic.
    #[test]
    fn actively_progressing_stream_survives_past_the_idle_timeout() {
        use chunk_integrity::{STRIDE, chunk, start};
        use std::time::Duration;

        let idle_timeout = Duration::from_millis(40);
        // Wide enough that this test's ~60ms run never crosses it: this test
        // is about the idle check alone, not the rate floor.
        let rate_window = Duration::from_secs(3600);

        let mut state = StreamingState::new();
        let total = (STRIDE * 4) as u64;
        start(&mut state, 10, total);

        // Trickle chunks, each comfortably inside the idle window, but let the
        // stream's total age pass the idle timeout several times over.
        for idx in 0..4u32 {
            std::thread::sleep(Duration::from_millis(15));
            let payload = [0x5Au8; STRIDE];
            let _ = chunk(&mut state, 10, total, idx, &payload);
            let _ = state.cleanup_stale_with(idle_timeout, rate_window, 1);
            if idx < 3 {
                assert_eq!(
                    state.active_stream_count(),
                    1,
                    "a stream that received a chunk {}ms ago was reaped while still progressing",
                    15
                );
            }
        }
    }

    /// A stream that sustains at least the minimum required rate survives
    /// across many tumbling rate windows, no matter how many reaper ticks
    /// land while it is transferring. This is the positive side of the
    /// minimum-sustained-rate check: a slow-but-adequate transfer is never
    /// mistaken for the drip attack `stream_below_the_rate_floor_is_reaped_despite_dodging_the_idle_check`
    /// guards against below.
    #[test]
    fn stream_meeting_the_rate_floor_survives_across_many_windows() {
        use chunk_integrity::{STRIDE, chunk, start};
        use std::time::Duration;

        let idle_timeout = Duration::from_secs(3600); // not under test here
        let rate_window = Duration::from_millis(30);
        let min_bytes_per_window = 1; // any chunk at all clears it

        let mut state = StreamingState::new();
        // Declares far more chunks than the loop sends, so the stream never
        // completes mid-test.
        let total = (STRIDE * 1000) as u64;
        start(&mut state, 14, total);

        for idx in 0..12u32 {
            std::thread::sleep(Duration::from_millis(10));
            let payload = [0x5Au8; STRIDE];
            let _ = chunk(&mut state, 14, total, idx, &payload);
            let _ = state.cleanup_stale_with(idle_timeout, rate_window, min_bytes_per_window);
            assert_eq!(
                state.active_stream_count(),
                1,
                "a stream clearing the minimum rate every window must not be reaped"
            );
        }
    }

    /// The bound that keeps "any progress resets the clock" from being
    /// exploitable: a stream that sends real, nonzero progress on every
    /// single reaper tick -- so the zero-progress idle check alone never
    /// fires -- must still be reaped once it fails to sustain
    /// `min_bytes_per_window` across a full rate window. Without this
    /// check, a peer trickling one chunk just under the idle timeout could
    /// hold its slot and inflight-byte reservation forever for the cost of
    /// a few bytes a tick.
    ///
    /// This test genuinely fails if the rate-floor check is removed, or
    /// inverted to require only nonzero (rather than sufficient) progress
    /// per window: with either of those, this stream would never be
    /// reaped and the loop would exhaust its iterations still active.
    #[test]
    fn stream_below_the_rate_floor_is_reaped_despite_dodging_the_idle_check() {
        use chunk_integrity::{STRIDE, chunk, start};
        use std::time::Duration;

        let idle_timeout = Duration::from_millis(50); // never crossed: a chunk lands every tick
        let rate_window = Duration::from_millis(30);
        // One STRIDE-sized chunk per tick delivers STRIDE bytes per window at
        // best; demanding far more than that per window makes the floor
        // unmeetable by this drip, regardless of exact tick timing.
        let min_bytes_per_window = STRIDE * 100;

        let mut state = StreamingState::new();
        let total = (STRIDE * 1000) as u64;
        start(&mut state, 15, total);

        let mut reaped = false;
        for idx in 0..40u32 {
            std::thread::sleep(Duration::from_millis(5));
            let payload = [0x5Au8; STRIDE];
            // The drip keeps making real, nonzero progress every tick, which
            // is enough to defeat a zero-progress-only idle check.
            let _ = chunk(&mut state, 15, total, idx, &payload);
            let _ = state.cleanup_stale_with(idle_timeout, rate_window, min_bytes_per_window);
            if state.active_stream_count() == 0 {
                reaped = true;
                break;
            }
        }
        assert!(
            reaped,
            "a stream making only trickle progress every tick must eventually be reaped \
             for failing to sustain the minimum transfer rate, even though it never goes \
             idle long enough to trip the zero-progress check alone"
        );
    }

    /// The reaper must still collect a stream that genuinely stalls, and
    /// release both its slot and its reserved inflight-byte budget.
    #[test]
    fn idle_stream_is_reaped_and_releases_its_slot_and_reserved_bytes() {
        use std::time::Duration;

        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let per = crate::MAX_STREAM_SIZE as u64;
        let allowed = crate::MAX_INFLIGHT_STREAM_BYTES / crate::MAX_STREAM_SIZE;

        // Fully commit the per-connection inflight budget across the max
        // number of max-size streams it allows, none of which ever receive
        // a chunk.
        for i in 0..allowed as u64 {
            let header = crate::StreamHeader {
                stream_id: i,
                total_size: per,
                chunk_size: 0,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .start_stream_with_correlation(header, 1, pool.clone(), None)
                .expect("streams within the budget are accepted");
        }
        assert_eq!(state.active_stream_count(), allowed);

        // The budget is fully committed: one more max-size stream must be
        // rejected while the others are still active.
        let blocked = crate::StreamHeader {
            stream_id: 999,
            total_size: per,
            chunk_size: 0,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        assert!(
            state
                .start_stream_with_correlation(blocked, 1, pool.clone(), None)
                .is_err(),
            "inflight budget must be fully committed by the existing streams"
        );

        std::thread::sleep(Duration::from_millis(30));
        let _ = state.cleanup_stale_with(Duration::from_millis(10), Duration::from_secs(3600), 1);

        assert_eq!(
            state.active_stream_count(),
            0,
            "streams with no activity past the idle timeout must be reaped"
        );

        // Every slot and its reserved bytes must be released: the full set
        // of max-size streams can be admitted again from scratch.
        for i in 1000..(1000 + allowed as u64) {
            let header = crate::StreamHeader {
                stream_id: i,
                total_size: per,
                chunk_size: 0,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .start_stream_with_correlation(header, 1, pool.clone(), None)
                .expect("reaping stalled streams must release their reserved inflight bytes");
        }
        assert_eq!(state.active_stream_count(), allowed);
    }

    /// The existing zero-length stream contract must keep working.
    #[test]
    fn empty_stream_finalizes_without_chunks() {
        use chunk_integrity::start;

        let mut state = StreamingState::new();
        start(&mut state, 5, 0);

        let completed = state
            .finalize_stream_with_correlation(5, None)
            .expect("empty stream finalizes")
            .expect("empty stream yields a message");
        assert_eq!(completed.0.len(), 0);
    }

    #[test]
    fn v5_direct_read_commits_the_final_allocation_without_a_chunk_copy() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::new(1));
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;
        let tail_len = 2;
        let total_size = stride + tail_len;
        let start = crate::StreamHeader {
            stream_id: 77,
            total_size: total_size as u64,
            chunk_size: stride as u32,
            chunk_index: 0,
            type_hash: 9,
            actor_id: 11,
        };
        let first = state
            .begin_v5_stream(start, 13, pool, false, stride)
            .expect("reserve start chunk");
        let first_ptr = {
            let target = state.v5_chunk_target(first, 0).expect("first target");
            target.fill(b'a');
            target.as_ptr()
        };
        assert!(state.commit_v5_chunk(first).unwrap().is_none());

        let second = state
            .reserve_v5_chunk(77, 1, tail_len)
            .expect("reserve tail");
        {
            let target = state.v5_chunk_target(second, 0).expect("tail target");
            target.copy_from_slice(b"de");
        }
        let complete = state
            .commit_v5_chunk(second)
            .unwrap()
            .expect("complete stream");
        assert_eq!(complete.payload.len(), total_size);
        assert!(
            complete.payload.as_ref()[..stride]
                .iter()
                .all(|&b| b == b'a')
        );
        assert_eq!(&complete.payload.as_ref()[stride..], b"de");
        assert_eq!(complete.payload.as_ref().as_ptr(), first_ptr);
        assert_eq!(
            (complete.payload.as_ref().as_ptr() as usize) % crate::PAYLOAD_ALIGNMENT,
            0
        );
    }

    #[test]
    fn v5_abort_discards_partial_assembly_without_delivery() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::new(1));
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;
        let reservation = state
            .begin_v5_stream(
                crate::StreamHeader {
                    stream_id: 88,
                    total_size: (stride + 2) as u64,
                    chunk_size: stride as u32,
                    chunk_index: 0,
                    type_hash: 1,
                    actor_id: 2,
                },
                3,
                pool,
                false,
                stride,
            )
            .unwrap();
        state.v5_chunk_target(reservation, 0).unwrap().fill(b'a');
        assert!(state.abort_stream(88));
        assert!(!state.abort_stream(88));
        assert!(state.commit_v5_chunk(reservation).is_err());
    }

    #[test]
    fn qa_r8_resource_rejection_tombstones_trailing_chunks() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::new(1));
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;

        for stream_id in 1..=16 {
            let reservation = state
                .begin_v5_stream(
                    crate::StreamHeader {
                        stream_id,
                        total_size: 1,
                        chunk_size: 1,
                        chunk_index: 0,
                        type_hash: 0,
                        actor_id: 0,
                    },
                    0,
                    pool.clone(),
                    false,
                    1,
                )
                .expect("fill the active-stream budget");
            let target = state.v5_chunk_target(reservation, 0).unwrap();
            target[0] = 1;
        }

        let rejected = state
            .begin_v5_stream_or_discard(
                crate::StreamHeader {
                    stream_id: 17,
                    total_size: (stride + 1) as u64,
                    chunk_size: stride as u32,
                    chunk_index: 0,
                    type_hash: 0,
                    actor_id: 0,
                },
                0,
                pool,
                false,
                stride,
            )
            .expect("resource pressure is a stream-local rejection");
        assert!(rejected.is_none());
        assert!(
            state
                .reserve_v5_chunk_or_discard(17, 1, 1)
                .expect("trailing chunk is discarded")
                .is_none()
        );
        assert_eq!(state.active_stream_count(), 16);

        // Once pressure clears, a later StreamStart is a new generation on
        // the ordered transport and must not be silently discarded because
        // its old generation was tombstoned.
        assert!(state.abort_stream(1));
        assert!(
            state
                .begin_v5_stream_or_discard(
                    crate::StreamHeader {
                        stream_id: 17,
                        total_size: 1,
                        chunk_size: 1,
                        chunk_index: 0,
                        type_hash: 0,
                        actor_id: 0,
                    },
                    0,
                    Arc::new(crate::AlignedBytesPool::new(1)),
                    false,
                    1,
                )
                .expect("a retry start is valid after pressure clears")
                .is_some()
        );
    }

    #[test]
    fn rejected_stream_table_never_evicts_incomplete_tombstones_no_matter_how_many_are_reaped() {
        let mut state = StreamingState::new();
        const REAPED_COUNT: u64 = 96; // several multiples of the old 32-entry cap
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;

        for stream_id in 0..REAPED_COUNT {
            // chunk 0 already committed (`next_chunk_index = 1`), chunk 1
            // still outstanding -- genuinely incomplete, so it must survive.
            state.tombstone_reaped_stream(stream_id, (stride * 2) as u64, Some(stride), Some(2), 1);
        }

        assert_eq!(
            state.rejected_stream_count(),
            REAPED_COUNT as usize,
            "no incomplete tombstone may be evicted merely because more streams were reaped afterward"
        );

        assert!(
            state
                .reserve_v5_chunk_or_discard(0, 1, stride)
                .expect("the first reaped id's trailing chunk must still be discarded cleanly")
                .is_none(),
            "the first reaped id must not have been evicted by the reaps that followed it"
        );
        // Completing its declared size removes the tombstone.
        assert_eq!(state.rejected_stream_count(), REAPED_COUNT as usize - 1);
    }

    #[test]
    fn reject_stream_never_fails_and_never_evicts_an_earlier_incomplete_tombstone() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;

        // Fill max_concurrent_streams (16) with real, tiny active streams so
        // every further begin_v5_stream_or_discard call hits the
        // resource-pressure path deterministically.
        for stream_id in 0..16u64 {
            let header = crate::StreamHeader {
                stream_id,
                total_size: 8,
                chunk_size: 8,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .begin_v5_stream_or_discard(header, 1, pool.clone(), false, 8)
                .expect("connection has room for the first 16 streams")
                .expect("must be admitted, not discarded");
        }

        let first_rejected = crate::StreamHeader {
            stream_id: 17,
            total_size: (stride * 2) as u64,
            chunk_size: stride as u32,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        assert!(
            state
                .begin_v5_stream_or_discard(first_rejected, 1, pool.clone(), false, stride)
                .expect("resource pressure is a stream-local rejection")
                .is_none()
        );

        for stream_id in 1000..1033u64 {
            let header = crate::StreamHeader {
                stream_id,
                total_size: (stride * 2) as u64,
                chunk_size: stride as u32,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            let result = state.begin_v5_stream_or_discard(header, 1, pool.clone(), false, stride);
            assert!(
                result.is_ok(),
                "resource-pressure rejection #{stream_id} must be a clean discard, not a fatal error: {result:?}"
            );
            assert!(
                result.unwrap().is_none(),
                "a resource-pressure-rejected stream must not be admitted"
            );
        }

        let trailing = state.reserve_v5_chunk_or_discard(17, 1, stride);
        assert!(
            trailing.is_ok(),
            "the first rejected stream's trailing chunk must not be a fatal unknown-stream error: {trailing:?}"
        );
        assert!(
            trailing.unwrap().is_none(),
            "the first rejected stream's trailing chunk must be discarded, not accepted as fresh"
        );
    }

    #[test]
    fn tombstone_budget_exhaustion_closes_the_connection_without_evicting_an_existing_tombstone() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;

        for stream_id in 0..16u64 {
            let header = crate::StreamHeader {
                stream_id,
                total_size: 8,
                chunk_size: 8,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .begin_v5_stream_or_discard(header, 1, pool.clone(), false, 8)
                .expect("connection has room for the first 16 streams")
                .expect("must be admitted, not discarded");
        }

        // First modest legitimate multi-frame rejection -- this tombstone must
        // survive everything that follows.
        let first_rejected = crate::StreamHeader {
            stream_id: 17,
            total_size: (stride * 2) as u64,
            chunk_size: stride as u32,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        assert!(
            state
                .begin_v5_stream_or_discard(first_rejected, 1, pool.clone(), false, stride)
                .expect("resource pressure is a stream-local rejection")
                .is_none()
        );

        // Sub-stride multi-chunk declaration (8B stride on 64 MiB) is now
        // rejected immediately as fatal InvalidData without touching tombstones.
        let sub_stride = crate::StreamHeader {
            stream_id: 18,
            total_size: crate::MAX_STREAM_SIZE as u64,
            chunk_size: 8,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let result = state.begin_v5_stream_or_discard(sub_stride, 1, pool, false, 8);
        assert!(
            result.is_err(),
            "sub-stride multi-chunk declaration must be rejected as fatal InvalidData: {result:?}"
        );

        // The *first* rejection's tombstone must still be intact.
        let trailing = state.reserve_v5_chunk_or_discard(17, 1, stride);
        assert!(
            matches!(trailing, Ok(None)),
            "rejection must never evict an existing tombstone: {trailing:?}"
        );
    }

    /// Review finding: a legacy stream reaped before its stride was ever
    /// established -- a header-only `StreamStart` (`chunk_size == 0`, the
    /// dispatcher's `chunk_data.is_empty()` short-circuit) with no
    /// `StreamData` chunk following before the idle reaper catches it -- used
    /// to be tombstoned with an empty completion bitmap: zero bitmap words,
    /// entirely invisible to `REJECTED_STREAMS_BITMAP_WORD_BUDGET`. Worse,
    /// nothing removes it afterward: legacy chunk delivery gates on
    /// `active_streams` alone (`metadata_for`), never on `rejected_streams`,
    /// and legacy's own `StreamStart` entry point
    /// (`start_stream_with_correlation_and_kind`) never clears an existing
    /// tombstone the way `begin_v5_stream_or_discard` does for V5. A peer
    /// repeating this -- well past `max_concurrent_streams`, since each
    /// cycle reaps its batch before the next one starts -- used to grow
    /// `rejected_streams` without bound: the same shape as the zero-stride
    /// hole closed on the V5 path (`begin_v5_stream`'s `first_chunk_len ==
    /// 0` check), just reached through legacy's header-only short-circuit
    /// instead.
    ///
    /// Asserts the bound holds throughout every cycle, not merely that some
    /// later insertion eventually gets refused: the bug is that these
    /// insertions were never refused, or budgeted, at all.
    #[test]
    fn header_only_legacy_streams_never_accumulate_tombstones() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut next_stream_id = 1u64;

        for cycle in 0..300 {
            for _ in 0..16 {
                let header = crate::StreamHeader {
                    stream_id: next_stream_id,
                    total_size: 64,
                    chunk_size: 0,
                    chunk_index: 0,
                    type_hash: 0,
                    actor_id: 0,
                };
                next_stream_id += 1;
                state
                    .start_stream_with_correlation_and_kind(header, 1, pool.clone(), None, false)
                    .expect("header-only legacy StreamStart is accepted while capacity allows");
            }
            std::thread::sleep(std::time::Duration::from_millis(1));
            let _ = state.cleanup_stale_with(
                std::time::Duration::ZERO,
                std::time::Duration::from_secs(3600),
                1,
            );
            assert_eq!(
                state.rejected_stream_count(),
                0,
                "cycle {cycle}: a stride-less legacy stream must never be tombstoned -- it can \
                 never be removed (legacy chunk delivery never consults rejected_streams, and \
                 legacy's StreamStart never clears it either), so tombstoning it can only \
                 accumulate"
            );
        }

        assert_eq!(
            state.active_stream_count(),
            0,
            "every header-only stream must have been reaped by the end"
        );
    }

    #[test]
    fn entry_budget_bounds_the_table_independent_of_bitmap_words() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;

        // Fill max_concurrent_streams (16) so every further start hits the
        // resource-pressure path.
        for stream_id in 0..16u64 {
            let header = crate::StreamHeader {
                stream_id,
                total_size: 8,
                chunk_size: 8,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .begin_v5_stream_or_discard(header, 1, pool.clone(), false, 8)
                .expect("connection has room for the first 16 streams")
                .expect("must be admitted, not discarded");
        }

        let mut refused_at = None;
        for i in 0..=REJECTED_STREAMS_ENTRY_BUDGET {
            let header = crate::StreamHeader {
                stream_id: 1000 + i as u64,
                total_size: (stride * 2) as u64,
                chunk_size: stride as u32,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            let result = state.begin_v5_stream_or_discard(header, 1, pool.clone(), false, stride);
            if result.is_err() {
                refused_at = Some(i);
                break;
            }
        }

        assert_eq!(
            refused_at,
            Some(REJECTED_STREAMS_ENTRY_BUDGET),
            "the entry-count budget must refuse the (REJECTED_STREAMS_ENTRY_BUDGET + 1)-th tombstone"
        );
    }

    /// REMOTE-P0-1: `RejectedStreamTombstone` uses sequential `u32` counters
    /// (zero heap bitmap allocation), and 1-byte stride multi-chunk V5 starts
    /// are rejected as fatal `InvalidData` without creating any tombstone.
    #[test]
    fn reject_stream_has_zero_bitmap_allocation_and_rejects_one_byte_stride() {
        assert!(
            std::mem::size_of::<RejectedStreamTombstone>() <= 48,
            "tombstone must be fixed-size without a Vec bitmap"
        );
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let malicious = crate::StreamHeader {
            stream_id: 1,
            total_size: crate::MAX_STREAM_SIZE as u64,
            chunk_size: 1,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let err = state
            .begin_v5_stream_or_discard(malicious, 1, pool, false, 1)
            .expect_err("1-byte stride multi-chunk V5 start must fail with InvalidData");
        assert!(
            matches!(err, GossipError::Network(ref io) if io.kind() == std::io::ErrorKind::InvalidData),
            "expected InvalidData, got {err:?}"
        );
        assert_eq!(state.active_stream_count(), 0);
        assert_eq!(state.rejected_stream_count(), 0);
    }

    /// Review finding: `begin_v5_stream_or_discard` reclassified
    /// `start_stream_with_correlation_and_kind`'s `ResourceBusy` into a
    /// clean, stream-local discard -- and built a `RejectedStreamTombstone`
    /// from the request's own declared `total_size`/`first_chunk_len` --
    /// *before* that function had validated `total_size` at all, since the
    /// capacity check ran first. A peer could pair a tiny first chunk with a
    /// declared size many times over `MAX_STREAM_SIZE` and have the
    /// resulting tombstone's completion bitmap sized directly off that
    /// unvalidated value. Uses a size well past `MAX_STREAM_SIZE` (8x) --
    /// large enough to prove the bug (the old code actually performs a
    /// multi-ten-megabyte allocation for it) without needing to attempt an
    /// astronomical allocation in the test process itself to make the point.
    #[test]
    fn oversized_declared_size_is_fatal_even_when_capacity_pressure_would_otherwise_discard_it() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());

        // Fill max_concurrent_streams (16) so the next start hits the
        // resource-pressure path.
        for stream_id in 0..16u64 {
            let header = crate::StreamHeader {
                stream_id,
                total_size: 8,
                chunk_size: 8,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .begin_v5_stream_or_discard(header, 1, pool.clone(), false, 8)
                .expect("connection has room for the first 16 streams")
                .expect("must be admitted, not discarded");
        }

        // Capacity is now full, so this would ordinarily hit the
        // resource-pressure discard path -- except its declared size is 8x
        // MAX_STREAM_SIZE with a one-byte first chunk, which is malformed
        // regardless of capacity and must never reach tombstone
        // construction.
        const OVERSIZED: u64 = crate::MAX_STREAM_SIZE as u64 * 8;
        let malicious = crate::StreamHeader {
            stream_id: 999,
            total_size: OVERSIZED,
            chunk_size: 1,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let result = state.begin_v5_stream_or_discard(malicious, 1, pool, false, 1);
        assert!(
            result.is_err(),
            "a declared size far past MAX_STREAM_SIZE must be a fatal protocol error, not a \
             resource-pressure discard that builds a tombstone sized off the unvalidated \
             value: {result:?}"
        );
    }

    /// Review finding: `begin_v5_stream`'s own validation only checked
    /// `first_chunk_len > total_size`, never `first_chunk_len == 0` -- and
    /// `reserve_v5_chunk`'s existing "V5 stream chunk is empty" rejection
    /// for that shape is never reached in the resource-pressure path
    /// (capacity fails first). `RejectedStreamTombstone::establish_stride`
    /// treats a zero length as "stride unknown" and leaves `received_chunks`
    /// empty, so that tombstone charges *zero* words against
    /// `REJECTED_STREAMS_BITMAP_WORD_BUDGET`. A peer at capacity could
    /// therefore send unlimited distinct header-only `StreamStart`s and
    /// grow `rejected_streams` without bound, straight past the budget
    /// meant to prevent exactly that -- the exact hole the budget exists to
    /// close, just via a different field than `total_size`.
    #[test]
    fn header_only_stream_start_is_fatal_even_when_capacity_pressure_would_otherwise_discard_it() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());

        for stream_id in 0..16u64 {
            let header = crate::StreamHeader {
                stream_id,
                total_size: 8,
                chunk_size: 8,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .begin_v5_stream_or_discard(header, 1, pool.clone(), false, 8)
                .expect("connection has room for the first 16 streams")
                .expect("must be admitted, not discarded");
        }

        // Capacity is now full, so this would ordinarily hit the
        // resource-pressure discard path -- except its first chunk is
        // empty, which is malformed regardless of capacity and must never
        // reach tombstone construction.
        let header_only = crate::StreamHeader {
            stream_id: 999,
            total_size: 64,
            chunk_size: 0,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let result = state.begin_v5_stream_or_discard(header_only, 1, pool, false, 0);
        assert!(
            result.is_err(),
            "a header-only StreamStart (an empty first chunk) must be a fatal protocol error, \
             not a resource-pressure discard that builds a zero-budget tombstone: {result:?}"
        );
        assert_eq!(
            state.rejected_stream_count(),
            0,
            "a rejected header-only StreamStart must not leave any tombstone behind -- a \
             zero-budget entry defeats the aggregate cap regardless of how small it looks"
        );
    }

    /// Review finding (P2): when the `StreamStart`'s own inline first chunk
    /// already covers the entire declared size, `RejectedStreamTombstone::rejected`
    /// produces an already-complete tombstone -- but `reject_stream` used to
    /// insert it anyway. Nothing will ever arrive to remove it (completion
    /// is already true, so it can never re-trigger; the only other removal
    /// path is a retry of this exact `stream_id`, which a peer that never
    /// reuses ids will never do), so every ordinary one-frame rejection
    /// leaked one map entry forever.
    #[test]
    fn single_frame_rejection_does_not_leak_an_already_complete_tombstone() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());

        for stream_id in 0..16u64 {
            let header = crate::StreamHeader {
                stream_id,
                total_size: 8,
                chunk_size: 8,
                chunk_index: 0,
                type_hash: 0,
                actor_id: 0,
            };
            state
                .begin_v5_stream_or_discard(header, 1, pool.clone(), false, 8)
                .expect("connection has room for the first 16 streams")
                .expect("must be admitted, not discarded");
        }

        // total_size == first_chunk_len: the entire declared stream fits in
        // the StreamStart's own inline payload -- an ordinary single-frame
        // rejection, not malformed at all.
        let single_frame = crate::StreamHeader {
            stream_id: 999,
            total_size: 8,
            chunk_size: 8,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let result = state.begin_v5_stream_or_discard(single_frame, 1, pool, false, 8);
        assert!(
            result
                .expect("a single-frame rejection is a clean resource-pressure discard, not fatal")
                .is_none(),
            "a single-frame rejection must not be admitted"
        );

        assert_eq!(
            state.rejected_stream_count(),
            0,
            "a tombstone that is already complete at construction must not be inserted at all \
             -- it can never be removed by completion (already true) and may never be retried, \
             leaking a map entry forever otherwise"
        );
    }

    /// A single large chunk that trickles in slowly must not be reaped
    /// mid-read while the reader holds a live reservation. Progress must be
    /// recorded explicitly via `record_v5_chunk_progress` -- mirroring what
    /// the IO reader does after each successful partial read -- rather than
    /// as a side effect of merely asking for the next write target, since a
    /// chunk larger than one idle window (e.g. a 1 MiB chunk at <17 KB/s) is
    /// polled for its target many times before any of those polls actually
    /// transfers a byte.
    #[test]
    fn partial_v5_chunk_progress_keeps_stream_alive_past_idle_timeout() {
        use std::time::Duration;

        let idle_timeout = Duration::from_millis(40);

        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let header = crate::StreamHeader {
            stream_id: 200,
            total_size: 64,
            chunk_size: 64,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let reservation = state
            .begin_v5_stream(header, 1, pool, false, 64)
            .expect("reserve the single large chunk");

        // Trickle the one large chunk in small pieces, each comfortably
        // inside the idle window, but let total elapsed time cross the idle
        // window several times over before the chunk ever fully commits.
        let mut read = 0usize;
        for _ in 0..4 {
            std::thread::sleep(Duration::from_millis(15));
            let target = state
                .v5_chunk_target(reservation, read)
                .expect("reservation is still live");
            target[..8].copy_from_slice(&[0xAB; 8]);
            read += 8;
            state.record_v5_chunk_progress(reservation, 8);
            let _ = state.cleanup_stale_with(idle_timeout, Duration::from_secs(3600), 1);
            assert_eq!(
                state.active_stream_count(),
                1,
                "a stream receiving partial-chunk byte progress must not be reaped mid-read"
            );
        }
    }

    /// The minimum-sustained-rate window must be credited by bytes actually
    /// read, not just bytes committed. A single large chunk that never
    /// fully commits during this test still trickles in real, steady
    /// partial progress every tick; the rate window must see that progress
    /// and let the stream survive across several windows, exactly like
    /// `partial_v5_chunk_progress_keeps_stream_alive_past_idle_timeout`
    /// proves for the idle check.
    ///
    /// This fails against a `cleanup_stale_with` that credits the rate
    /// window off `received_size` alone: `received_size` stays 0 for the
    /// whole test (the chunk never commits), so the very first rate window
    /// to elapse would see zero bytes and reap the stream mid-transfer --
    /// reintroducing, through the rate bound, the mid-chunk reap this whole
    /// change exists to prevent.
    #[test]
    fn steady_partial_progress_through_one_large_chunk_survives_several_rate_windows() {
        use std::time::Duration;

        let idle_timeout = Duration::from_secs(3600); // not under test here
        let rate_window = Duration::from_millis(15);
        let min_bytes_per_window = 4;

        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let header = crate::StreamHeader {
            stream_id: 220,
            // Large enough that 8 ticks of 8 bytes each (64 bytes total)
            // never completes it, so `received_size` never advances at all
            // during this test -- any survival here is entirely down to
            // crediting the in-flight partial read.
            total_size: 128,
            chunk_size: 128,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let reservation = state
            .begin_v5_stream(header, 1, pool, false, 128)
            .expect("reserve the single large chunk");

        let mut read = 0usize;
        for tick in 0..8 {
            std::thread::sleep(Duration::from_millis(5));
            let target = state
                .v5_chunk_target(reservation, read)
                .expect("reservation is still live");
            target[..8].copy_from_slice(&[0xCDu8; 8]);
            read += 8;
            state.record_v5_chunk_progress(reservation, 8);
            let _ = state.cleanup_stale_with(idle_timeout, rate_window, min_bytes_per_window);
            assert_eq!(
                state.active_stream_count(),
                1,
                "tick {tick}: steady partial progress through an uncommitted chunk must survive \
                 the rate-window check"
            );
        }
    }

    /// Merely asking for the write target (polling, with no bytes actually
    /// transferred) must not count as progress -- otherwise a peer that
    /// opens a stream's reservation and then never sends another byte would
    /// still get its idle timer refreshed on every poll of the IO reader,
    /// pinning the slot and its reservation forever.
    #[test]
    fn polling_the_chunk_target_without_reading_bytes_does_not_refresh_activity() {
        use std::time::Duration;

        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let header = crate::StreamHeader {
            stream_id: 210,
            total_size: 64,
            chunk_size: 64,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let reservation = state
            .begin_v5_stream(header, 1, pool, false, 64)
            .expect("reserve the chunk");

        std::thread::sleep(Duration::from_millis(15));
        // The reader is polled repeatedly (e.g. the socket is not yet
        // readable) but no byte is ever transferred, so progress is never
        // recorded.
        for _ in 0..5 {
            let _ = state
                .v5_chunk_target(reservation, 0)
                .expect("reservation is still live");
        }

        let _ = state.cleanup_stale_with(Duration::from_millis(10), Duration::from_secs(3600), 1);
        assert_eq!(
            state.active_stream_count(),
            0,
            "polling for a write target without transferring bytes must not block idle reaping"
        );
    }

    /// Once the reaper removes a stream (idle timeout, no absolute cap), the
    /// sender's next in-flight chunk for that id must be a clean per-stream
    /// rejection, not a fatal "unknown stream_id" that tears down the whole
    /// connection. This requires the reaped id to be tombstoned into
    /// `rejected_streams`, mirroring the existing resource-pressure
    /// rejection path.
    #[test]
    fn reaped_stream_tombstones_so_late_chunk_is_a_clean_rejection_not_a_fatal_teardown() {
        use std::time::Duration;

        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;
        let header = crate::StreamHeader {
            stream_id: 201,
            total_size: (stride * 2) as u64,
            chunk_size: stride as u32,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let _ = state
            .begin_v5_stream(header, 1, pool, false, stride)
            .expect("start stream and reserve its first chunk");

        // Idle out with nothing further arriving for this stream, then reap.
        std::thread::sleep(Duration::from_millis(20));
        let _ = state.cleanup_stale_with(Duration::from_millis(5), Duration::from_secs(3600), 1);
        assert_eq!(
            state.active_stream_count(),
            0,
            "the stream must have been reaped for the test to be meaningful"
        );

        // The sender, unaware the stream was reaped, sends its next chunk.
        let result = state.reserve_v5_chunk_or_discard(201, 1, stride);
        assert!(
            result.is_ok(),
            "a late chunk for a reaped stream must not be a fatal protocol error: {result:?}"
        );
        assert!(
            result.unwrap().is_none(),
            "a late chunk for a reaped stream must be discarded, not accepted as a fresh reservation"
        );
    }

    /// A tombstone must never be pruned by wall-clock age alone: it is
    /// removed only once proven complete or superseded by a retry, never by
    /// a TTL swept by `cleanup_stale_with` (see `RejectedStreamTombstone`'s
    /// invariant, and `rejected_stream_table_never_evicts_incomplete_tombstones_no_matter_how_many_are_reaped`
    /// for the companion "no capacity eviction either" property). A sender
    /// that keeps trickling chunks into a reaped id must keep getting them
    /// silently discarded no matter how many cleanup sweeps run in between
    /// or how long the gaps between hits are -- there is no window in which
    /// the tombstone can have "aged out" on its own.
    #[test]
    fn tombstone_survives_repeated_cleanup_sweeps_regardless_of_elapsed_time() {
        use std::time::Duration;

        let idle_timeout = Duration::from_millis(30);

        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let header = crate::StreamHeader {
            stream_id: 301,
            total_size: 8,
            chunk_size: 8,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let _ = state
            .begin_v5_stream(header, 1, pool, false, 8)
            .expect("start stream and reserve its first chunk");

        // Wants elapsed >= idle_timeout to force the reap: `sleep` only
        // guarantees a lower bound, so any overshoot only makes the reap
        // more certain.
        std::thread::sleep(idle_timeout + Duration::from_millis(10));
        let _ = state.cleanup_stale_with(idle_timeout, Duration::from_secs(3600), 1);
        assert_eq!(
            state.active_stream_count(),
            0,
            "stream must be reaped first"
        );
        assert_eq!(state.rejected_stream_count(), 1);

        // Repeated cleanup sweeps, each well past the old TTL this table
        // used to be pruned by, must never remove the tombstone on their
        // own -- only its own completion or a retry can.
        for _ in 0..4 {
            std::thread::sleep(idle_timeout * 3);
            let _ = state.cleanup_stale_with(idle_timeout, Duration::from_secs(3600), 1);
            assert_eq!(
                state.rejected_stream_count(),
                1,
                "a cleanup sweep must never prune a tombstone by age alone"
            );
        }

        // The tombstone is still live after all of that: a late chunk is
        // still a clean discard, not a fatal "unknown stream_id".
        let result = state
            .reserve_v5_chunk_or_discard(301, 1, 8)
            .expect("a late chunk for a still-tombstoned id must never be a fatal protocol error");
        assert!(
            result.is_none(),
            "a late chunk for a reaped stream must be discarded, not accepted as fresh"
        );
    }

    /// The production `io_task` loop calls `cleanup_stale` once per turn
    /// *before* draining any new frames (see `cleanup_stale_with`'s doc
    /// comment) -- so an arbitrary number of cleanup sweeps can run between
    /// a stream being reaped and its sender's next chunk being read, with no
    /// refreshing hit in between. A version of this test that hit the
    /// tombstone (refreshing it) before each cleanup sweep -- the reverse of
    /// production order -- could never observe a prune-before-classify race
    /// and would pass whether or not `rejected_streams` was ever pruned by
    /// age at all. This one drives cleanup, cleanup, cleanup, *then* the
    /// late chunk, matching production exactly.
    #[test]
    fn late_chunk_is_a_clean_discard_after_cleanup_sweeps_ahead_of_it_with_no_refresh() {
        use std::time::Duration;

        let idle_timeout = Duration::from_millis(30);

        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::default());
        let header = crate::StreamHeader {
            stream_id: 401,
            total_size: 8,
            chunk_size: 8,
            chunk_index: 0,
            type_hash: 0,
            actor_id: 0,
        };
        let _ = state
            .begin_v5_stream(header, 1, pool, false, 8)
            .expect("start stream and reserve its first chunk");

        std::thread::sleep(idle_timeout + Duration::from_millis(10));
        let _ = state.cleanup_stale_with(idle_timeout, Duration::from_secs(3600), 1);
        assert_eq!(
            state.active_stream_count(),
            0,
            "stream must be reaped first"
        );

        // Several more cleanup sweeps run, each well past what the
        // tombstone's TTL used to be, with no chunk arriving -- and so no
        // refresh -- in between. This is the production ordering: `io_task`
        // calls `cleanup_stale` on every turn regardless of whether a frame
        // is waiting to be read.
        for _ in 0..3 {
            std::thread::sleep(idle_timeout * 3);
            let _ = state.cleanup_stale_with(idle_timeout, Duration::from_secs(3600), 1);
        }

        // *Now* the late chunk arrives -- after cleanup has already swept
        // ahead of it, never before it. Under wall-clock-TTL pruning this
        // tombstone would already be gone by this point, and this call
        // would return the fatal "unknown stream_id" network error instead
        // of a clean discard.
        let result = state.reserve_v5_chunk_or_discard(401, 1, 8);
        assert!(
            result.is_ok(),
            "a late chunk must not become a fatal protocol error just because cleanup swept \
             ahead of it with no intervening refresh: {result:?}"
        );
        assert!(
            result.unwrap().is_none(),
            "a late chunk for a reaped stream must be discarded, not accepted as a fresh reservation"
        );
    }

    #[test]
    fn v5_direct_read_keeps_alternating_streams_byte_exact() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::new(2));
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;
        let total = stride + 2;
        let reserve_start = |state: &mut StreamingState, id, pool: Arc<crate::AlignedBytesPool>| {
            state.begin_v5_stream(
                crate::StreamHeader {
                    stream_id: id,
                    total_size: total as u64,
                    chunk_size: stride as u32,
                    chunk_index: 0,
                    type_hash: id as u32,
                    actor_id: id,
                },
                id as u32,
                pool,
                false,
                stride,
            )
        };
        let a0 = reserve_start(&mut state, 100, pool.clone()).unwrap();
        state.v5_chunk_target(a0, 0).unwrap().fill(b'a');
        let b0 = reserve_start(&mut state, 200, pool).unwrap();
        state.v5_chunk_target(b0, 0).unwrap().fill(b'1');
        assert!(state.commit_v5_chunk(b0).unwrap().is_none());
        assert!(state.commit_v5_chunk(a0).unwrap().is_none());

        let a1 = state.reserve_v5_chunk(100, 1, 2).unwrap();
        state.v5_chunk_target(a1, 0).unwrap().copy_from_slice(b"cd");
        let b1 = state.reserve_v5_chunk(200, 1, 2).unwrap();
        state.v5_chunk_target(b1, 0).unwrap().copy_from_slice(b"34");
        let b = state.commit_v5_chunk(b1).unwrap().unwrap();
        let a = state.commit_v5_chunk(a1).unwrap().unwrap();
        assert_eq!(a.payload.len(), total);
        assert!(a.payload.as_ref()[..stride].iter().all(|&x| x == b'a'));
        assert_eq!(&a.payload.as_ref()[stride..], b"cd");
        assert_eq!(b.payload.len(), total);
        assert!(b.payload.as_ref()[..stride].iter().all(|&x| x == b'1'));
        assert_eq!(&b.payload.as_ref()[stride..], b"34");
    }

    /// REMOTE-5 / A2: `process_read_result_with_instance` can run on `io_task`
    /// itself, so a DirectAsk NACK must never suspend awaiting a full
    /// `write_queue`.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r3_process_read_result_direct_ask_nack_never_blocks_on_full_write_queue() {
        let addr: SocketAddr = "127.0.0.1:49311".parse().unwrap();
        let config = crate::GossipConfig {
            key_pair: Some(crate::KeyPair::new_for_testing("qa-r3-direct-ask-nack")),
            ..Default::default()
        };
        let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(addr, config));
        let (io, mut peer_io) = tokio::io::duplex(4096);
        let (stream_handle, writer_task, _) = crate::connection_pool::LockFreeStreamHandle::new(
            io,
            addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default().with_write_queue_capacity(128),
            None,
            None,
        );
        let stream_handle = Arc::new(stream_handle);
        let mut conn = crate::connection_pool::LockFreeConnection::new(
            addr,
            crate::connection_pool::ConnectionDirection::Inbound,
        );
        conn.stream_handle = Some(stream_handle.clone());
        conn.set_state(crate::connection_pool::ConnectionState::Connected);
        let peer_id = crate::KeyPair::new_for_testing("qa-r3-direct-ask-peer").peer_id();
        registry
            .connection_pool
            .add_connection_by_peer_id(peer_id, addr, Arc::new(conn));

        // Saturate write_queue synchronously before the writer task is polled.
        let pad_header = crate::framing::write_gossip_frame_prefix(4);
        let mut pad = Vec::with_capacity(pad_header.len() + 4);
        pad.extend_from_slice(&pad_header);
        pad.extend_from_slice(b"pads");
        let pad = bytes::Bytes::from(pad);
        while stream_handle.write_bytes_nonblocking(pad.clone()).is_ok() {}

        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut streaming_state = StreamingState::new();
        let mut fut = Box::pin(process_read_result_with_instance(
            MessageReadResult::DirectAsk {
                correlation_id: 7711,
                request_id: 1,
                payload: crate::AlignedBytes::from_pooled_slice(b"req", pool),
            },
            &mut streaming_state,
            &registry,
            addr,
            addr,
            None,
            None,
            None,
            None,
        ));
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);
        let polled = fut.as_mut().poll(&mut cx);
        assert!(
            matches!(polled, std::task::Poll::Ready(Ok(()))),
            "DirectAsk NACK must complete without suspending on a full write_queue, got {polled:?}"
        );
        drop(fut);

        // Once writer runs, the NACK must arrive first via immediate_write_queue.
        let mut frame = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN];
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            peer_io.read_exact(&mut frame),
        )
        .await
        .expect("NACK must arrive via immediate lane")
        .expect("read NACK frame");
        let control = crate::framing::decode_control(frame[..4].try_into().unwrap()).unwrap();
        assert_eq!(control.kind, crate::framing::WireKind::Response);
        assert_eq!(u32::from_be_bytes(frame[4..8].try_into().unwrap()), 7711);
        assert_eq!(
            crate::framing::ask_nack_reason(&frame[4..]),
            Some(crate::framing::AskNackReason::NoDispatcher)
        );
        stream_handle.shutdown();
        writer_task.abort();
    }

    /// REMOTE-5 / A2: `handle_assembled_message` inline response & error NACK
    /// must never suspend awaiting a full `write_queue`.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r3_process_read_result_actor_ask_inline_response_and_nack_never_block_on_full_write_queue()
     {
        struct TestHandler;
        impl crate::registry::ActorMessageHandlerSync for TestHandler {
            fn handle_actor_message_sync(
                &self,
                actor_id: u64,
                _type_hash: u32,
                _payload: crate::AlignedBytes,
                _correlation_id: Option<u32>,
            ) -> Result<Option<crate::registry::ActorResponse>> {
                if actor_id == 1 {
                    Ok(Some(crate::registry::ActorResponse::Bytes(
                        bytes::Bytes::from_static(b"ok"),
                    )))
                } else {
                    Err(GossipError::ActorNotFound(format!("actor-{actor_id}")))
                }
            }
        }

        let addr: SocketAddr = "127.0.0.1:49312".parse().unwrap();
        let config = crate::GossipConfig {
            key_pair: Some(crate::KeyPair::new_for_testing("qa-r3-actor-ask-nack")),
            ..Default::default()
        };
        let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(addr, config));
        registry
            .set_actor_message_handler_sync(Arc::new(TestHandler))
            .await;

        let (io, mut peer_io) = tokio::io::duplex(4096);
        let (stream_handle, writer_task, _) = crate::connection_pool::LockFreeStreamHandle::new(
            io,
            addr,
            crate::connection_pool::ChannelId::Global,
            crate::connection_pool::BufferConfig::default().with_write_queue_capacity(128),
            None,
            None,
        );
        let stream_handle = Arc::new(stream_handle);
        let mut conn = crate::connection_pool::LockFreeConnection::new(
            addr,
            crate::connection_pool::ConnectionDirection::Inbound,
        );
        conn.stream_handle = Some(stream_handle.clone());
        conn.set_state(crate::connection_pool::ConnectionState::Connected);
        let peer_id = crate::KeyPair::new_for_testing("qa-r3-actor-ask-peer").peer_id();
        registry
            .connection_pool
            .add_connection_by_peer_id(peer_id, addr, Arc::new(conn));

        let pad_header = crate::framing::write_gossip_frame_prefix(4);
        let mut pad = Vec::with_capacity(pad_header.len() + 4);
        pad.extend_from_slice(&pad_header);
        pad.extend_from_slice(b"pads");
        let pad = bytes::Bytes::from(pad);
        while stream_handle.write_bytes_nonblocking(pad.clone()).is_ok() {}

        let pool = Arc::new(crate::AlignedBytesPool::default());
        let mut streaming_state = StreamingState::new();
        let waker = futures::task::noop_waker();
        let mut cx = std::task::Context::from_waker(&waker);

        // 1) Inline response path (actor_id = 1)
        let mut resp_fut = Box::pin(process_read_result_with_instance(
            MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorAsk as u8,
                correlation_id: 8801,
                actor_id: 1,
                type_hash: 1,
                request_id: None,
                schema_hash: None,
                payload: crate::AlignedBytes::from_pooled_slice(b"ask1", pool.clone()),
            },
            &mut streaming_state,
            &registry,
            addr,
            addr,
            None,
            None,
            None,
            None,
        ));
        let polled = resp_fut.as_mut().poll(&mut cx);
        assert!(
            matches!(polled, std::task::Poll::Ready(Ok(()))),
            "inline response must not suspend on full write_queue, got {polled:?}"
        );
        drop(resp_fut);

        // 2) Error NACK path (actor_id = 2)
        let mut nack_fut = Box::pin(process_read_result_with_instance(
            MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorAsk as u8,
                correlation_id: 8802,
                actor_id: 2,
                type_hash: 1,
                request_id: None,
                schema_hash: None,
                payload: crate::AlignedBytes::from_pooled_slice(b"ask2", pool),
            },
            &mut streaming_state,
            &registry,
            addr,
            addr,
            None,
            None,
            None,
            None,
        ));
        let polled = nack_fut.as_mut().poll(&mut cx);
        assert!(
            matches!(polled, std::task::Poll::Ready(Ok(()))),
            "error NACK must not suspend on full write_queue, got {polled:?}"
        );
        drop(nack_fut);

        // Verify both frames arrive ahead of the saturated write_queue via immediate lane.
        let mut hdr1 = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN];
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            peer_io.read_exact(&mut hdr1),
        )
        .await
        .expect("inline response must arrive")
        .expect("read hdr1");
        assert_eq!(u32::from_be_bytes(hdr1[4..8].try_into().unwrap()), 8801);
        let mut body1 = [0u8; 2];
        peer_io.read_exact(&mut body1).await.unwrap();
        assert_eq!(&body1, b"ok");

        let mut hdr2 = [0u8; crate::framing::ASK_RESPONSE_FRAME_HEADER_LEN];
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            peer_io.read_exact(&mut hdr2),
        )
        .await
        .expect("NACK must arrive")
        .expect("read hdr2");
        assert_eq!(u32::from_be_bytes(hdr2[4..8].try_into().unwrap()), 8802);
        assert!(crate::framing::ask_nack_reason(&hdr2[4..]).is_some());

        stream_handle.shutdown();
        writer_task.abort();
    }

    /// PR #265 [P1]: When BOTH `immediate_write_queue` and `write_queue` are
    /// full during a protocol reply or ask NACK, the connection must be
    /// deterministically retired instead of silently dropping the terminal
    /// outcome while leaving the remote peer open to hang until timeout.
    #[tokio::test(flavor = "current_thread")]
    async fn qa_r3_double_full_write_queues_retire_connection_instead_of_dropping_reply_or_nack() {
        struct ReplyKindHandler;
        impl crate::registry::ActorMessageHandlerSync for ReplyKindHandler {
            fn handle_actor_message_sync(
                &self,
                actor_id: u64,
                _type_hash: u32,
                _payload: crate::AlignedBytes,
                _correlation_id: Option<u32>,
            ) -> Result<Option<crate::registry::ActorResponse>> {
                match actor_id {
                    1 => Ok(Some(crate::registry::ActorResponse::Bytes(
                        bytes::Bytes::from_static(b"ok"),
                    ))),
                    2 => {
                        let payload =
                            crate::typed::PooledPayload::try_from_pooled_bytes(2, |buf| {
                                buf.extend_from_slice(b"ok");
                            })
                            .expect("test pooled payload");
                        Ok(Some(crate::registry::ActorResponse::Pooled {
                            payload,
                            prefix: None,
                            payload_len: 2,
                        }))
                    }
                    _ => Err(GossipError::ActorNotFound(format!("actor-{actor_id}"))),
                }
            }
        }

        async fn run_case(port: u16, msg: MessageReadResult) {
            let addr: SocketAddr = format!("127.0.0.1:{port}").parse().unwrap();
            let config = crate::GossipConfig {
                key_pair: Some(crate::KeyPair::new_for_testing(format!(
                    "qa-r3-double-full-{port}"
                ))),
                ..Default::default()
            };
            let registry = Arc::new(crate::registry::GossipRegistry::<()>::new(addr, config));
            registry
                .set_actor_message_handler_sync(Arc::new(ReplyKindHandler))
                .await;

            let (io, _peer_io) = tokio::io::duplex(4096);
            let (stream_handle, writer_task, _) = crate::connection_pool::LockFreeStreamHandle::new(
                io,
                addr,
                crate::connection_pool::ChannelId::Global,
                crate::connection_pool::BufferConfig::default().with_write_queue_capacity(128),
                None,
                None,
            );
            let stream_handle = Arc::new(stream_handle);
            let mut conn = crate::connection_pool::LockFreeConnection::new(
                addr,
                crate::connection_pool::ConnectionDirection::Inbound,
            );
            conn.stream_handle = Some(stream_handle.clone());
            conn.set_state(crate::connection_pool::ConnectionState::Connected);
            let peer_id =
                crate::KeyPair::new_for_testing(format!("qa-r3-double-full-peer-{port}")).peer_id();
            registry
                .connection_pool
                .add_connection_by_peer_id(peer_id, addr, Arc::new(conn));

            // Saturate BOTH `write_queue` and `immediate_write_queue` before
            // the current-thread writer task is polled.
            let pad_header = crate::framing::write_gossip_frame_prefix(4);
            let mut pad = Vec::with_capacity(pad_header.len() + 4);
            pad.extend_from_slice(&pad_header);
            pad.extend_from_slice(b"pads");
            let pad = bytes::Bytes::from(pad);
            while stream_handle.write_bytes_nonblocking(pad.clone()).is_ok() {}
            // Fill `immediate_write_queue` to its exact capacity (128) without
            // triggering overflow yet.
            for imm_id in 1..=128u32 {
                stream_handle
                    .try_write_ask_nack_immediate(
                        imm_id,
                        crate::framing::AskNackReason::Backpressure,
                    )
                    .expect("128 immediate entries fit within immediate_write_queue capacity");
            }
            // Connection must still be live (WriteQueueFull, NOT Shutdown) right
            // before the overflowing terminal reply/NACK arrives.
            assert!(
                matches!(
                    stream_handle.write_bytes_nonblocking(pad.clone()),
                    Err(GossipError::WriteQueueFull)
                ),
                "connection must still be live with write_queue full before overflow"
            );

            let mut streaming_state = StreamingState::new();
            let mut fut = Box::pin(process_read_result_with_instance(
                msg,
                &mut streaming_state,
                &registry,
                addr,
                addr,
                None,
                None,
                None,
                None,
            ));
            let waker = futures::task::noop_waker();
            let mut cx = std::task::Context::from_waker(&waker);
            let polled = fut.as_mut().poll(&mut cx);
            assert!(
                matches!(polled, std::task::Poll::Ready(Ok(()))),
                "reply/NACK on double-full queues must not suspend io_task, got {polled:?}"
            );
            drop(fut);

            // Both queues were saturated, so the connection must be retired
            // rather than silently dropping the reply while staying open.
            tokio::time::timeout(std::time::Duration::from_millis(500), writer_task)
                .await
                .expect(
                    "double-full queue overflow on terminal reply/NACK must deterministically retire the connection",
                )
                .expect("retired writer task exits cleanly");
        }

        let pool = Arc::new(crate::AlignedBytesPool::default());
        // 1) DirectAsk NACK path
        run_case(
            49351,
            MessageReadResult::DirectAsk {
                correlation_id: 9101,
                request_id: 1,
                payload: crate::AlignedBytes::from_pooled_slice(b"req", pool.clone()),
            },
        )
        .await;
        // 2) Inline Bytes response path
        run_case(
            49352,
            MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorAsk as u8,
                correlation_id: 9102,
                actor_id: 1,
                type_hash: 1,
                request_id: None,
                schema_hash: None,
                payload: crate::AlignedBytes::from_pooled_slice(b"req", pool.clone()),
            },
        )
        .await;
        // 3) Inline Pooled response path
        run_case(
            49353,
            MessageReadResult::Actor {
                msg_type: crate::MessageType::ActorAsk as u8,
                correlation_id: 9103,
                actor_id: 2,
                type_hash: 1,
                request_id: None,
                schema_hash: None,
                payload: crate::AlignedBytes::from_pooled_slice(b"req", pool),
            },
        )
        .await;
    }

    /// C-06c: starting a large V5 stream must cap initial allocation at 64 KiB
    /// instead of eagerly allocating/zero-filling the full declared size, and
    /// grow cleanly while preserving 16-byte payload alignment on completion.
    #[test]
    fn qa_r3_incremental_stream_allocation_caps_initial_buffer_and_preserves_alignment() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::new(2));
        let total_size = 512 * 1024; // 512 KiB (> 64 KiB)
        let chunk_size = 128 * 1024;
        let res0 = state
            .begin_v5_stream(
                crate::StreamHeader {
                    stream_id: 9001,
                    total_size: total_size as u64,
                    chunk_size: chunk_size as u32,
                    chunk_index: 0,
                    type_hash: 7,
                    actor_id: 9,
                },
                11,
                pool,
                false,
                chunk_size,
            )
            .expect("begin large stream");

        let initial_alloc = state
            .active_streams
            .get(&9001)
            .expect("stream active")
            .buffer
            .as_ref()
            .len();
        assert!(
            initial_alloc <= 64 * 1024,
            "initial stream buffer allocation ({initial_alloc}) must be capped at 64 KiB for {total_size}-byte stream"
        );

        // Fill all 4 chunks incrementally (just like ReadStreamPayload).
        let mut expected = Vec::with_capacity(total_size);
        for chunk_idx in 0..4u32 {
            let res = if chunk_idx == 0 {
                res0
            } else {
                state.reserve_v5_chunk(9001, chunk_idx, chunk_size).unwrap()
            };
            let fill = (chunk_idx as u8).wrapping_add(0x31);
            let mut read = 0usize;
            while read < res.len() {
                let target = state.v5_chunk_target(res, read).unwrap();
                assert!(!target.is_empty());
                target.fill(fill);
                let n = target.len();
                read += n;
                state.record_v5_chunk_progress(res, n);
            }
            expected.extend(std::iter::repeat_n(fill, chunk_size));
            let done = state.commit_v5_chunk(res).unwrap();
            if chunk_idx < 3 {
                assert!(done.is_none());
            } else {
                let completed = done.expect("final chunk completes stream");
                assert_eq!(completed.payload.len(), total_size);
                assert_eq!(
                    (completed.payload.as_ref().as_ptr() as usize) % crate::PAYLOAD_ALIGNMENT,
                    0,
                    "completed stream payload must remain 16-byte aligned"
                );
                assert_eq!(completed.payload.as_ref(), expected.as_slice());
            }
        }
    }

    /// REMOTE-P0-1: 1-byte stride multi-chunk V5 StartData and out-of-order
    /// high `chunk_index` must both be rejected immediately with `InvalidData`
    /// (zero multi-MiB bitmap or buffer jump), single-chunk 1-byte streams
    /// remain allowed, and the global active stream byte budget releases via
    /// RAII on completion/abort/drop.
    #[test]
    fn qa_r1_v5_one_byte_stride_out_of_order_and_global_budget_raii() {
        let mut state = StreamingState::new();
        let pool = Arc::new(crate::AlignedBytesPool::new(2));

        // 1) 1-byte stride with 64 MiB declared size -> rejected before allocation.
        let tiny_stride = crate::StreamHeader {
            stream_id: 1,
            total_size: crate::MAX_STREAM_SIZE as u64,
            chunk_size: 1,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 1,
        };
        let err = state
            .begin_v5_stream(tiny_stride, 1, pool.clone(), false, 1)
            .expect_err("1-byte stride multi-chunk V5 stream must fail closed");
        assert!(
            matches!(err, GossipError::Network(ref io) if io.kind() == std::io::ErrorKind::InvalidData)
        );
        assert_eq!(state.active_stream_count(), 0);

        // 2) Valid 16 KiB stride followed by out-of-order final chunk_index ->
        // rejected with InvalidData without growing buffer past 64 KiB.
        let stride = MIN_V5_MULTI_CHUNK_STRIDE;
        let start_ok = crate::StreamHeader {
            stream_id: 2,
            total_size: crate::MAX_STREAM_SIZE as u64,
            chunk_size: stride as u32,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 1,
        };
        let res0 = state
            .begin_v5_stream(start_ok, 2, pool.clone(), false, stride)
            .expect("16 KiB stride must be accepted");
        state.v5_chunk_target(res0, 0).unwrap().fill(0xAA);
        assert!(state.commit_v5_chunk(res0).unwrap().is_none());

        let high_idx = (crate::MAX_STREAM_SIZE / stride) as u32 - 1;
        let ooo_err = state
            .reserve_v5_chunk(2, high_idx, stride)
            .expect_err("out-of-order high chunk_index must be rejected");
        assert!(
            matches!(ooo_err, GossipError::Network(ref io) if io.kind() == std::io::ErrorKind::InvalidData)
        );
        let allocated_len = state.active_streams.get(&2).unwrap().buffer.as_ref().len();
        assert!(
            allocated_len <= INCREMENTAL_STREAM_INITIAL_CAP,
            "buffer must not grow past 64 KiB on rejected out-of-order chunk (len={allocated_len})"
        );
        assert!(state.abort_stream(2));

        // 3) Single-chunk stream (first_chunk_len == total_size == 1) stays allowed.
        let single = crate::StreamHeader {
            stream_id: 3,
            total_size: 1,
            chunk_size: 1,
            chunk_index: 0,
            type_hash: 1,
            actor_id: 1,
        };
        let single_res = state
            .begin_v5_stream(single, 3, pool, false, 1)
            .expect("single-chunk 1-byte stream must remain allowed");
        state.v5_chunk_target(single_res, 0).unwrap()[0] = 0x42;
        let done = state
            .commit_v5_chunk(single_res)
            .unwrap()
            .expect("single-chunk stream completes on chunk 0");
        assert_eq!(done.payload.as_ref(), &[0x42]);
        assert!(state.next_reap_delay().is_none());

        // 4) Global budget guard RAII accounting.
        let cap = global_active_stream_bytes().saturating_add(4096);
        let g1 = GlobalStreamBytesGuard::try_acquire_with_cap(4096, cap)
            .expect("reservation within cap succeeds");
        assert!(
            GlobalStreamBytesGuard::try_acquire_with_cap(1, cap).is_none(),
            "reservation exceeding cap must fail"
        );
        drop(g1);
        let g2 = GlobalStreamBytesGuard::try_acquire_with_cap(4096, cap)
            .expect("RAII drop must release global active stream bytes");
        drop(g2);
    }
}
