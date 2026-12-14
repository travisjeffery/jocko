use crate::batch::{
    BatchMeta, ValidatedBatchSpans, build_control_batch, decode_control_marker_details,
    parse_batch_v2_header, patch_batch_v2, patch_batch_v2_in_place, split_and_normalize_batches,
    validate_batches_v2_in_place,
};
use crate::cleaner::{CleanupStats, run_delete_retention, run_log_compaction};
use crate::config::{CompressionConfig, LogConfig};
use crate::error::{Result, StorageError};
use crate::producer_state::{AbortedTransaction, ActiveProducerInfo, ProducerStateStore};
use crate::segment::{LOG_SUFFIX, Segment, SegmentSlice, sync_dir};
use bytes::Bytes;
use kafka_protocol::records::{NO_PRODUCER_ID, NO_SEQUENCE};
use parking_lot::RwLock;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;

/// Kafka Fetch isolation level (`0 = read_uncommitted`, `1 = read_committed`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IsolationLevel {
    #[default]
    ReadUncommitted = 0,
    ReadCommitted = 1,
}

impl IsolationLevel {
    pub fn from_i8(v: i8) -> Self {
        match v {
            1 => Self::ReadCommitted,
            _ => Self::ReadUncommitted,
        }
    }
}

/// Result of appending one or more RecordBatches to a partition log.
#[derive(Debug, Clone, Copy)]
pub struct AppendResult {
    pub base_offset: i64,
    pub last_offset: i64,
    pub log_append_time: i64,
    pub log_start_offset: i64,
    pub record_count: i32,
    pub duplicate: bool,
}

/// Result of reading records from a partition log.
#[derive(Debug, Clone)]
pub struct ReadResult {
    pub records: Bytes,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
    pub aborted_transactions: Vec<AbortedTransaction>,
}

/// Result of a zero-allocation single-segment slice lookup (`PartitionLog::read_single_slice`).
#[derive(Debug, Clone)]
pub enum SingleSliceRead {
    /// Complete result from zero or one segment (common case; zero heap allocation).
    Single {
        slice: Option<SegmentSlice>,
        high_watermark: i64,
        last_stable_offset: i64,
        log_start_offset: i64,
    },
    /// Data spans multiple segments; caller should fall back to `read_slices`.
    MultiSegment,
}

/// Result of locating contiguous segment file slices for zero-copy streaming of a partition read.
#[derive(Debug, Clone)]
pub struct ReadSlicesResult {
    pub slices: Vec<SegmentSlice>,
    pub total_bytes: usize,
    pub high_watermark: i64,
    pub last_stable_offset: i64,
    pub log_start_offset: i64,
    pub aborted_transactions: Vec<AbortedTransaction>,
}

/// Special Kafka `ListOffsets` timestamp constants.
pub const EARLIEST_TIMESTAMP: i64 = -2;
pub const LATEST_TIMESTAMP: i64 = -1;
pub const MAX_TIMESTAMP: i64 = -3;
pub const EARLIEST_LOCAL_TIMESTAMP: i64 = -4;

pub fn now_epoch_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

#[derive(Debug)]
struct PartitionLogInner {
    dir: PathBuf,
    config: LogConfig,
    segments: Vec<Segment>,
    log_start_offset: i64,
    high_watermark: i64,
    producer_state: ProducerStateStore,
    unflushed_messages: u64,
    last_flush_ms: i64,
}

/// Thread-safe, durable Kafka-compatible partition commit log.
///
/// Supports:
/// - RecordBatch v2 (plus legacy MessageSet v0/v1 upconversion)
/// - All Kafka compression codecs (`none`, `gzip`, `snappy`, `lz4`, `zstd`)
/// - Sparse `.index` and `.timeindex` binary lookups
/// - Idempotent producer 5-batch sliding window deduplication & epoch fencing
/// - Transactional COMMIT/ABORT control batches, LSO tracking, and `read_committed` isolation
/// - Leader epoch checkpointing (`OffsetForLeaderEpoch`) and follower truncation
/// - Delete retention (`retention.ms`, `retention.bytes`, `retention.disk.percent`) and log compaction
/// - Async notification (`Notify`) for zero-polling Fetch purgatory and replication waiters
#[derive(Debug, Clone)]
pub struct PartitionLog {
    inner: Arc<RwLock<PartitionLogInner>>,
    append_notify: Arc<Notify>,
    max_message_bytes: Arc<AtomicUsize>,
    compression_type: Arc<AtomicU8>,
}

impl PartitionLog {
    /// Open or create a partition commit log directory.
    pub fn open(dir: impl Into<PathBuf>, config: LogConfig) -> Result<Self> {
        let dir = dir.into();
        fs::create_dir_all(&dir)?;

        let mut base_offsets = Vec::new();
        for entry in fs::read_dir(&dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            if let Some(stem) = name_str.strip_suffix(LOG_SUFFIX)
                && let Ok(base_offset) = stem.parse::<i64>()
                && base_offset >= 0
            {
                base_offsets.push(base_offset);
            }
        }
        base_offsets.sort_unstable();

        let now = now_epoch_ms();
        let mut segments = Vec::new();
        if base_offsets.is_empty() {
            segments.push(Segment::open(&dir, 0, config.index_interval_bytes, now)?);
            sync_dir(&dir)?;
        } else {
            for base in base_offsets {
                segments.push(Segment::open(&dir, base, config.index_interval_bytes, now)?);
            }
        }

        let first_segment_base = segments.first().map(|s| s.base_offset).unwrap_or(0);
        let leo = segments
            .last()
            .map(|s| s.next_offset)
            .unwrap_or(first_segment_base);
        let (mut producer_state, has_snapshot_file) = ProducerStateStore::load_with_presence(&dir)?;
        let log_start_offset = producer_state
            .log_start_offset
            .clamp(first_segment_base, leo);
        let replay_from = match producer_state.snapshot_offset {
            Some(snap) if snap >= first_segment_base && snap <= leo => snap,
            Some(_) => {
                // Snapshot offset is out of range (e.g. post-crash truncation); rebuild from log
                // while preserving the durable logical `log_start_offset`.
                producer_state = ProducerStateStore::default();
                first_segment_base
            }
            None if has_snapshot_file => {
                // Legacy snapshot without `snapshot_offset`: trust only up to the highest offset
                // actually recorded in the snapshot and replay any un-snapshotted tail.
                match producer_state.max_recorded_offset() {
                    Some(snap) if snap >= first_segment_base && snap <= leo => snap,
                    Some(snap) if snap > leo => {
                        producer_state = ProducerStateStore::default();
                        first_segment_base
                    }
                    _ => first_segment_base,
                }
            }
            None => first_segment_base,
        };
        producer_state.log_start_offset = log_start_offset;
        if replay_from < leo {
            let seg_start = segments.partition_point(|s| s.next_offset <= replay_from);
            for seg in &segments[seg_start..] {
                seg.replay_headers_from(replay_from, &mut |meta, control| {
                    producer_state
                        .assign_leader_epoch(meta.partition_leader_epoch, meta.base_offset);
                    if meta.is_control_batch() {
                        if let Some((is_commit, coordinator_epoch)) = control {
                            producer_state.record_control_batch(
                                meta.producer_id,
                                meta.producer_epoch,
                                coordinator_epoch,
                                meta.base_offset,
                                is_commit,
                                meta.max_timestamp,
                            );
                        }
                    } else {
                        producer_state.record_data_batch(
                            meta.producer_id,
                            meta.producer_epoch,
                            meta.base_sequence,
                            meta.last_sequence(),
                            meta.base_offset,
                            meta.last_offset(),
                            meta.max_timestamp,
                            meta.is_transactional(),
                        );
                    }
                })?;
            }
        }
        producer_state.prune_below(log_start_offset);
        if producer_state.leader_epochs.is_empty() && leo > 0 {
            producer_state.assign_leader_epoch(0, log_start_offset);
        }

        let max_message_bytes = Arc::new(AtomicUsize::new(config.max_message_bytes));
        let compression_type = Arc::new(AtomicU8::new(config.compression_type.to_u8()));

        Ok(Self {
            inner: Arc::new(RwLock::new(PartitionLogInner {
                dir,
                config,
                segments,
                log_start_offset,
                high_watermark: leo,
                producer_state,
                unflushed_messages: 0,
                last_flush_ms: now,
            })),
            append_notify: Arc::new(Notify::new()),
            max_message_bytes,
            compression_type,
        })
    }

    /// Return a shared notifier triggered whenever new records or high-watermark updates arrive.
    pub fn notifier(&self) -> Arc<Notify> {
        Arc::clone(&self.append_notify)
    }

    pub fn dir(&self) -> PathBuf {
        self.inner.read().dir.clone()
    }

    pub fn config(&self) -> LogConfig {
        self.inner.read().config.clone()
    }

    pub fn update_config(&self, config: LogConfig) {
        let max_bytes = config.max_message_bytes;
        let compression = config.compression_type.to_u8();
        self.inner.write().config = config;
        self.max_message_bytes.store(max_bytes, Ordering::Release);
        self.compression_type.store(compression, Ordering::Release);
    }

    pub fn log_start_offset(&self) -> i64 {
        self.inner.read().log_start_offset
    }

    pub fn log_end_offset(&self) -> i64 {
        let g = self.inner.read();
        g.segments
            .last()
            .map(|s| s.next_offset)
            .unwrap_or(g.log_start_offset)
    }

    pub fn high_watermark(&self) -> i64 {
        self.inner.read().high_watermark
    }

    pub fn last_stable_offset(&self) -> i64 {
        let g = self.inner.read();
        match g.producer_state.first_unstable_offset() {
            Some(first_unstable) => g.high_watermark.min(first_unstable),
            None => g.high_watermark,
        }
    }

    /// Advance the partition high watermark monotonically (capped at LEO) and wake waiting fetchers.
    pub fn set_high_watermark(&self, hw: i64) {
        let mut g = self.inner.write();
        let leo = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        let low = g.log_start_offset.min(leo);
        let clamped = hw.clamp(low, leo);
        if clamped > g.high_watermark {
            g.high_watermark = clamped;
            drop(g);
            self.append_notify.notify_waiters();
        }
    }

    /// Zero-copy, lock-free-CRC append for a caller-owned mutable Produce records buffer.
    ///
    /// Validates CRC32C and parses RecordBatch v2 headers outside the partition write lock, then
    /// patches `baseOffset` / `partitionLeaderEpoch` (and `LogAppendTime` when configured) in place
    /// before writing the contiguous frame directly to the active segment.
    pub fn append_client_batches_mut(
        &self,
        raw_records: &mut [u8],
        leader_epoch: i32,
        advance_hw: bool,
    ) -> Result<AppendResult> {
        let now = now_epoch_ms();
        let snap_max_bytes = self.max_message_bytes.load(Ordering::Acquire);
        let snap_compression =
            CompressionConfig::from_u8(self.compression_type.load(Ordering::Acquire));

        if raw_records.len() > snap_max_bytes {
            return Err(StorageError::MessageTooLarge {
                size: raw_records.len(),
                max: snap_max_bytes,
            });
        }

        // Validate CRC32C and parse batch headers in parallel outside `self.inner.write()`.
        let mut validated_opt = validate_batches_v2_in_place(raw_records, snap_compression)?;

        let mut g = self.inner.write();
        if g.config.max_message_bytes != snap_max_bytes
            || g.config.compression_type != snap_compression
        {
            if raw_records.len() > g.config.max_message_bytes {
                return Err(StorageError::MessageTooLarge {
                    size: raw_records.len(),
                    max: g.config.max_message_bytes,
                });
            }
            validated_opt = validate_batches_v2_in_place(raw_records, g.config.compression_type)?;
        }

        let Some(mut spans) = validated_opt else {
            // Fallback for legacy MessageSet v0/v1 upconversion or broker recompression.
            let frames = split_and_normalize_batches(raw_records, g.config.compression_type)?;
            return self.append_owned_frames_locked(g, frames, leader_epoch, advance_hw, now);
        };

        if spans.is_empty() {
            let leo = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            return Ok(AppendResult {
                base_offset: leo,
                last_offset: leo - 1,
                log_append_time: -1,
                log_start_offset: g.log_start_offset,
                record_count: 0,
                duplicate: false,
            });
        }

        // Validate idempotent sequence/epoch across all batches before mutating the log.
        if let Some(dup) = validate_batch_sequence(
            &g.producer_state,
            g.log_start_offset,
            spans.as_slice().iter().map(|s| &s.meta),
        )? {
            return Ok(dup);
        }

        let first_base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        g.producer_state
            .assign_leader_epoch(leader_epoch, first_base_offset);

        let mut last_offset = first_base_offset;
        let mut log_append_time = -1i64;
        let mut total_records = 0i32;

        let ts_type = g.config.message_timestamp_type;
        for span in spans.as_mut_slice() {
            let frame = &mut raw_records[span.start..span.end];
            Self::maybe_roll_segment(&mut g, frame.len() as u64, now)?;
            let base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            let append_ts = patch_batch_v2_in_place(
                frame,
                &mut span.meta,
                base_offset,
                leader_epoch,
                ts_type,
                now,
            );
            if append_ts >= 0 {
                log_append_time = append_ts;
            }
            let meta = &span.meta;
            let flushed = Self::append_frame_locked(&mut g, frame, meta, now)?;
            g.producer_state.record_data_batch(
                meta.producer_id,
                meta.producer_epoch,
                meta.base_sequence,
                meta.last_sequence(),
                meta.base_offset,
                meta.last_offset(),
                meta.max_timestamp,
                meta.is_transactional(),
            );
            if flushed {
                let dir = g.dir.clone();
                g.producer_state.persist_at(&dir, meta.next_offset())?;
            }
            last_offset = meta.last_offset();
            total_records += meta.records_count.max(meta.last_offset_delta + 1);
        }

        let new_leo = last_offset + 1;
        if advance_hw {
            g.high_watermark = new_leo;
        }
        let log_start_offset = g.log_start_offset;
        drop(g);
        self.append_notify.notify_waiters();

        Ok(AppendResult {
            base_offset: first_base_offset,
            last_offset,
            log_append_time,
            log_start_offset,
            record_count: total_records,
            duplicate: false,
        })
    }

    /// Group-commit vectored append for multiple pipelined Produce requests targeting the same
    /// partition. Validates CRC32C outside the partition lock, acquires `self.inner.write()` once
    /// per chunk of up to 8 requests, patches headers in place, and writes contiguous eligible
    /// frames in a single `writev` syscall while preserving exact per-request idempotency,
    /// error isolation, segment rolling, and flush durability.
    pub fn append_client_batches_group_mut(
        &self,
        items: &mut [&mut [u8]],
        leader_epoch: i32,
        advance_hw: bool,
        results: &mut Vec<Result<AppendResult>>,
    ) {
        const GROUP_CHUNK: usize = 8;

        results.clear();
        results.reserve(items.len());
        if items.is_empty() {
            return;
        }

        for chunk in items.chunks_mut(GROUP_CHUNK) {
            self.append_group_chunk_mut(chunk, leader_epoch, advance_hw, results);
        }
    }

    fn append_group_chunk_mut(
        &self,
        chunk: &mut [&mut [u8]],
        leader_epoch: i32,
        advance_hw: bool,
        results: &mut Vec<Result<AppendResult>>,
    ) {
        const MAX_CHUNK: usize = 8;
        debug_assert!(chunk.len() <= MAX_CHUNK);

        let now = now_epoch_ms();
        let snap_max_bytes = self.max_message_bytes.load(Ordering::Acquire);
        let snap_compression =
            CompressionConfig::from_u8(self.compression_type.load(Ordering::Acquire));

        // 1. Validate CRC32C and parse RecordBatch v2 headers outside the partition write lock.
        let mut pre_validated: [Option<Result<Option<ValidatedBatchSpans>>>; MAX_CHUNK] =
            std::array::from_fn(|_| None);
        for (i, raw) in chunk.iter().enumerate() {
            pre_validated[i] = Some(if raw.len() > snap_max_bytes {
                Err(StorageError::MessageTooLarge {
                    size: raw.len(),
                    max: snap_max_bytes,
                })
            } else {
                validate_batches_v2_in_place(raw, snap_compression)
            });
        }

        // 2. Acquire partition write lock once for the entire chunk.
        let mut g = self.inner.write();
        if g.config.max_message_bytes != snap_max_bytes
            || g.config.compression_type != snap_compression
        {
            for (i, raw) in chunk.iter().enumerate() {
                pre_validated[i] = Some(if raw.len() > g.config.max_message_bytes {
                    Err(StorageError::MessageTooLarge {
                        size: raw.len(),
                        max: g.config.max_message_bytes,
                    })
                } else {
                    validate_batches_v2_in_place(raw, g.config.compression_type)
                });
            }
        }

        let base_res_idx = results.len();
        let mut any_written = false;

        struct PendingEntry {
            chunk_idx: usize,
            res_idx: usize,
            start: usize,
            end: usize,
            meta: BatchMeta,
        }
        let mut pending: [Option<PendingEntry>; MAX_CHUNK] = std::array::from_fn(|_| None);
        let mut pending_len = 0usize;
        let mut pending_bytes = 0u64;
        let mut pending_unflushed = 0u64;
        let mut running_next_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);

        let flush_pending = |pending: &mut [Option<PendingEntry>; MAX_CHUNK],
                             pending_len: &mut usize,
                             pending_bytes: &mut u64,
                             pending_unflushed: &mut u64,
                             chunk: &[&mut [u8]],
                             g: &mut PartitionLogInner,
                             results: &mut [Result<AppendResult>],
                             any_written: &mut bool| {
            let count = *pending_len;
            if count == 0 {
                return;
            }
            let mut slices: [(&[u8], &BatchMeta); MAX_CHUNK] =
                std::array::from_fn(|_| (&[][..], &pending[0].as_ref().expect("non-empty").meta));
            for slot in 0..count {
                let entry = pending[slot].as_ref().expect("pending slot populated");
                slices[slot] = (&chunk[entry.chunk_idx][entry.start..entry.end], &entry.meta);
            }
            let write_res = match g.segments.last_mut() {
                Some(active) => active.append_vectored(&slices[..count]),
                None => Err(StorageError::Io(std::io::Error::other("no active segment"))),
            };
            match write_res {
                Ok(()) => {
                    *any_written = true;
                    for slot in pending.iter_mut().take(count) {
                        let entry = slot.take().expect("pending slot populated");
                        let meta = &entry.meta;
                        g.producer_state
                            .assign_leader_epoch(leader_epoch, meta.base_offset);
                        g.producer_state.record_data_batch(
                            meta.producer_id,
                            meta.producer_epoch,
                            meta.base_sequence,
                            meta.last_sequence(),
                            meta.base_offset,
                            meta.last_offset(),
                            meta.max_timestamp,
                            meta.is_transactional(),
                        );
                        g.unflushed_messages += meta.records_count.max(1) as u64;
                    }
                }
                Err(e) => {
                    let msg = e.to_string();
                    for slot in pending.iter_mut().take(count) {
                        let entry = slot.take().expect("pending slot populated");
                        results[entry.res_idx] =
                            Err(StorageError::Io(std::io::Error::other(msg.clone())));
                    }
                }
            }
            *pending_len = 0;
            *pending_bytes = 0;
            *pending_unflushed = 0;
        };

        let ts_type = g.config.message_timestamp_type;
        let flush_messages = g.config.flush_messages;
        let flush_ms = g.config.flush_ms;
        let segment_bytes = g.config.segment_bytes;
        let segment_ms = g.config.segment_ms;

        for i in 0..chunk.len() {
            let validated = match pre_validated[i].take().expect("pre_validated populated") {
                Ok(v) => v,
                Err(e) => {
                    results.push(Err(e));
                    continue;
                }
            };

            match validated {
                Some(ValidatedBatchSpans::Single(mut span)) => {
                    let frame_len = (span.end - span.start) as u64;
                    let rec_cnt = span.meta.records_count.max(1) as u64;

                    // Flush queued slices before rolling a segment or crossing an explicit flush policy.
                    let would_roll = if let Some(active) = g.segments.last() {
                        let projected = active.size_bytes + pending_bytes;
                        projected > 0
                            && (projected + frame_len > segment_bytes
                                || (segment_ms > 0
                                    && now.saturating_sub(active.created_ms) >= segment_ms))
                    } else {
                        true
                    };
                    let would_flush = g.unflushed_messages + pending_unflushed + rec_cnt
                        >= flush_messages
                        || (flush_ms >= 0 && now.saturating_sub(g.last_flush_ms) >= flush_ms);

                    if pending_len > 0 && (would_roll || would_flush) {
                        flush_pending(
                            &mut pending,
                            &mut pending_len,
                            &mut pending_bytes,
                            &mut pending_unflushed,
                            chunk,
                            &mut g,
                            results,
                            &mut any_written,
                        );
                        running_next_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
                    }

                    // Validate idempotent sequence/epoch against pending uncommitted frames or committed state.
                    if span.meta.producer_id != NO_PRODUCER_ID
                        && span.meta.base_sequence != NO_SEQUENCE
                    {
                        let mut matched_pending = false;
                        let mut need_flush_before_validate = false;
                        for slot in (0..pending_len).rev() {
                            let prev = &pending[slot].as_ref().expect("pending slot").meta;
                            if prev.producer_id == span.meta.producer_id {
                                matched_pending = true;
                                if is_pipelined_sequence_continuation(prev, &span.meta) {
                                    // Valid in-order pipelined continuation for this PID.
                                } else {
                                    need_flush_before_validate = true;
                                }
                                break;
                            }
                        }
                        if need_flush_before_validate {
                            flush_pending(
                                &mut pending,
                                &mut pending_len,
                                &mut pending_bytes,
                                &mut pending_unflushed,
                                chunk,
                                &mut g,
                                results,
                                &mut any_written,
                            );
                            running_next_offset =
                                g.segments.last().map(|s| s.next_offset).unwrap_or(0);
                            matched_pending = false;
                        }
                        if !matched_pending {
                            match g.producer_state.validate_append(
                                span.meta.producer_id,
                                span.meta.producer_epoch,
                                span.meta.base_sequence,
                                span.meta.last_sequence(),
                            ) {
                                Ok(()) => {}
                                Err(StorageError::DuplicateSequenceNumber {
                                    base_offset,
                                    last_offset,
                                    timestamp,
                                }) => {
                                    results.push(Ok(AppendResult {
                                        base_offset,
                                        last_offset,
                                        log_append_time: timestamp,
                                        log_start_offset: g.log_start_offset,
                                        record_count: (last_offset - base_offset + 1) as i32,
                                        duplicate: true,
                                    }));
                                    continue;
                                }
                                Err(e) => {
                                    results.push(Err(e));
                                    continue;
                                }
                            }
                        }
                    }

                    // If we have an explicit flush trigger or needed a roll, handle this single item directly.
                    if pending_len == 0 && (would_roll || would_flush) {
                        if let Err(e) = Self::maybe_roll_segment(&mut g, frame_len, now) {
                            results.push(Err(e));
                            continue;
                        }
                        let base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
                        g.producer_state
                            .assign_leader_epoch(leader_epoch, base_offset);
                        let frame = &mut chunk[i][span.start..span.end];
                        let append_ts = patch_batch_v2_in_place(
                            frame,
                            &mut span.meta,
                            base_offset,
                            leader_epoch,
                            ts_type,
                            now,
                        );
                        match Self::append_frame_locked(&mut g, frame, &span.meta, now) {
                            Ok(flushed) => {
                                any_written = true;
                                g.producer_state.record_data_batch(
                                    span.meta.producer_id,
                                    span.meta.producer_epoch,
                                    span.meta.base_sequence,
                                    span.meta.last_sequence(),
                                    span.meta.base_offset,
                                    span.meta.last_offset(),
                                    span.meta.max_timestamp,
                                    span.meta.is_transactional(),
                                );
                                if flushed {
                                    let dir = g.dir.clone();
                                    if let Err(e) =
                                        g.producer_state.persist_at(&dir, span.meta.next_offset())
                                    {
                                        results.push(Err(e));
                                        running_next_offset =
                                            g.segments.last().map(|s| s.next_offset).unwrap_or(0);
                                        continue;
                                    }
                                }
                                let record_count =
                                    span.meta.records_count.max(span.meta.last_offset_delta + 1);
                                running_next_offset = span.meta.next_offset();
                                results.push(Ok(AppendResult {
                                    base_offset,
                                    last_offset: span.meta.last_offset(),
                                    log_append_time: append_ts,
                                    log_start_offset: g.log_start_offset,
                                    record_count,
                                    duplicate: false,
                                }));
                            }
                            Err(e) => {
                                results.push(Err(e));
                                running_next_offset =
                                    g.segments.last().map(|s| s.next_offset).unwrap_or(0);
                            }
                        }
                        continue;
                    }

                    // Queue into vectored writev group.
                    let base_offset = running_next_offset;
                    let frame = &mut chunk[i][span.start..span.end];
                    let append_ts = patch_batch_v2_in_place(
                        frame,
                        &mut span.meta,
                        base_offset,
                        leader_epoch,
                        ts_type,
                        now,
                    );
                    let last_offset = span.meta.last_offset();
                    let record_count = span.meta.records_count.max(span.meta.last_offset_delta + 1);
                    running_next_offset = span.meta.next_offset();

                    let res_idx = results.len();
                    results.push(Ok(AppendResult {
                        base_offset,
                        last_offset,
                        log_append_time: append_ts,
                        log_start_offset: g.log_start_offset,
                        record_count,
                        duplicate: false,
                    }));
                    pending[pending_len] = Some(PendingEntry {
                        chunk_idx: i,
                        res_idx,
                        start: span.start,
                        end: span.end,
                        meta: span.meta,
                    });
                    pending_len += 1;
                    pending_bytes += frame_len;
                    pending_unflushed += rec_cnt;
                }
                Some(ValidatedBatchSpans::Empty) => {
                    let leo = running_next_offset;
                    results.push(Ok(AppendResult {
                        base_offset: leo,
                        last_offset: leo - 1,
                        log_append_time: -1,
                        log_start_offset: g.log_start_offset,
                        record_count: 0,
                        duplicate: false,
                    }));
                }
                Some(ValidatedBatchSpans::Many(mut spans)) => {
                    flush_pending(
                        &mut pending,
                        &mut pending_len,
                        &mut pending_bytes,
                        &mut pending_unflushed,
                        chunk,
                        &mut g,
                        results,
                        &mut any_written,
                    );
                    let res = Self::append_validated_spans_locked(
                        &mut g,
                        chunk[i],
                        &mut spans,
                        leader_epoch,
                        now,
                    );
                    if let Ok(ref r) = res
                        && !r.duplicate
                        && r.record_count > 0
                    {
                        any_written = true;
                    }
                    results.push(res);
                    running_next_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
                }
                None => {
                    flush_pending(
                        &mut pending,
                        &mut pending_len,
                        &mut pending_bytes,
                        &mut pending_unflushed,
                        chunk,
                        &mut g,
                        results,
                        &mut any_written,
                    );
                    let frames_res =
                        split_and_normalize_batches(chunk[i], g.config.compression_type);
                    let res = match frames_res {
                        Ok(frames) => Self::append_owned_frames_in_place_locked(
                            &mut g,
                            frames,
                            leader_epoch,
                            now,
                        ),
                        Err(e) => Err(e),
                    };
                    if let Ok(ref r) = res
                        && !r.duplicate
                        && r.record_count > 0
                    {
                        any_written = true;
                    }
                    results.push(res);
                    running_next_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
                }
            }
        }

        flush_pending(
            &mut pending,
            &mut pending_len,
            &mut pending_bytes,
            &mut pending_unflushed,
            chunk,
            &mut g,
            results,
            &mut any_written,
        );

        let _ = base_res_idx;
        if any_written && advance_hw {
            g.high_watermark = g
                .segments
                .last()
                .map(|s| s.next_offset)
                .unwrap_or(g.log_start_offset);
        }
        drop(g);
        if any_written {
            self.append_notify.notify_waiters();
        }
    }

    fn append_validated_spans_locked(
        g: &mut PartitionLogInner,
        raw_records: &mut [u8],
        spans: &mut [crate::batch::ValidatedBatchSpan],
        leader_epoch: i32,
        now: i64,
    ) -> Result<AppendResult> {
        if let Some(dup) = validate_batch_sequence(
            &g.producer_state,
            g.log_start_offset,
            spans.iter().map(|s| &s.meta),
        )? {
            return Ok(dup);
        }

        let first_base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        g.producer_state
            .assign_leader_epoch(leader_epoch, first_base_offset);

        let mut last_offset = first_base_offset;
        let mut log_append_time = -1i64;
        let mut total_records = 0i32;
        let ts_type = g.config.message_timestamp_type;

        for span in spans.iter_mut() {
            let frame = &mut raw_records[span.start..span.end];
            Self::maybe_roll_segment(g, frame.len() as u64, now)?;
            let base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            let append_ts = patch_batch_v2_in_place(
                frame,
                &mut span.meta,
                base_offset,
                leader_epoch,
                ts_type,
                now,
            );
            if append_ts >= 0 {
                log_append_time = append_ts;
            }
            let meta = &span.meta;
            let flushed = Self::append_frame_locked(g, frame, meta, now)?;
            g.producer_state.record_data_batch(
                meta.producer_id,
                meta.producer_epoch,
                meta.base_sequence,
                meta.last_sequence(),
                meta.base_offset,
                meta.last_offset(),
                meta.max_timestamp,
                meta.is_transactional(),
            );
            if flushed {
                let dir = g.dir.clone();
                g.producer_state.persist_at(&dir, meta.next_offset())?;
            }
            last_offset = meta.last_offset();
            total_records += meta.records_count.max(meta.last_offset_delta + 1);
        }

        Ok(AppendResult {
            base_offset: first_base_offset,
            last_offset,
            log_append_time,
            log_start_offset: g.log_start_offset,
            record_count: total_records,
            duplicate: false,
        })
    }

    fn append_owned_frames_in_place_locked(
        g: &mut PartitionLogInner,
        mut frames: Vec<Vec<u8>>,
        leader_epoch: i32,
        now: i64,
    ) -> Result<AppendResult> {
        if frames.is_empty() {
            let leo = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            return Ok(AppendResult {
                base_offset: leo,
                last_offset: leo - 1,
                log_append_time: -1,
                log_start_offset: g.log_start_offset,
                record_count: 0,
                duplicate: false,
            });
        }

        let metas: Vec<BatchMeta> = frames
            .iter()
            .map(|frame| parse_batch_v2_header(frame, false))
            .collect::<Result<Vec<_>>>()?;
        if let Some(dup) =
            validate_batch_sequence(&g.producer_state, g.log_start_offset, metas.iter())?
        {
            return Ok(dup);
        }

        let first_base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        g.producer_state
            .assign_leader_epoch(leader_epoch, first_base_offset);

        let mut last_offset = first_base_offset;
        let mut log_append_time = -1i64;
        let mut total_records = 0i32;
        let ts_type = g.config.message_timestamp_type;

        for frame in &mut frames {
            Self::maybe_roll_segment(g, frame.len() as u64, now)?;
            let base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            let (meta, append_ts) = patch_batch_v2(frame, base_offset, leader_epoch, ts_type, now)?;
            if append_ts >= 0 {
                log_append_time = append_ts;
            }
            let flushed = Self::append_frame_locked(g, frame, &meta, now)?;
            g.producer_state.record_data_batch(
                meta.producer_id,
                meta.producer_epoch,
                meta.base_sequence,
                meta.last_sequence(),
                meta.base_offset,
                meta.last_offset(),
                meta.max_timestamp,
                meta.is_transactional(),
            );
            if flushed {
                let dir = g.dir.clone();
                g.producer_state.persist_at(&dir, meta.next_offset())?;
            }
            last_offset = meta.last_offset();
            total_records += meta.records_count.max(meta.last_offset_delta + 1);
        }

        Ok(AppendResult {
            base_offset: first_base_offset,
            last_offset,
            log_append_time,
            log_start_offset: g.log_start_offset,
            record_count: total_records,
            duplicate: false,
        })
    }
    ///
    /// If `advance_hw` is true (e.g., RF=1 / single-broker ISR), high watermark immediately
    /// advances to the new LEO. For RF>1 replicated partitions, pass `advance_hw = false` and
    /// let the leader ISR tracker advance HW once followers fetch.
    pub fn append_client_batches(
        &self,
        raw_records: &[u8],
        leader_epoch: i32,
        advance_hw: bool,
    ) -> Result<AppendResult> {
        let now = now_epoch_ms();
        let snap_max_bytes = self.max_message_bytes.load(Ordering::Acquire);
        let snap_compression =
            CompressionConfig::from_u8(self.compression_type.load(Ordering::Acquire));

        if raw_records.len() > snap_max_bytes {
            return Err(StorageError::MessageTooLarge {
                size: raw_records.len(),
                max: snap_max_bytes,
            });
        }

        let mut frames = split_and_normalize_batches(raw_records, snap_compression)?;
        let g = self.inner.write();
        if g.config.max_message_bytes != snap_max_bytes
            || g.config.compression_type != snap_compression
        {
            if raw_records.len() > g.config.max_message_bytes {
                return Err(StorageError::MessageTooLarge {
                    size: raw_records.len(),
                    max: g.config.max_message_bytes,
                });
            }
            frames = split_and_normalize_batches(raw_records, g.config.compression_type)?;
        }
        self.append_owned_frames_locked(g, frames, leader_epoch, advance_hw, now)
    }

    fn append_owned_frames_locked(
        &self,
        mut g: parking_lot::RwLockWriteGuard<'_, PartitionLogInner>,
        mut frames: Vec<Vec<u8>>,
        leader_epoch: i32,
        advance_hw: bool,
        now: i64,
    ) -> Result<AppendResult> {
        if frames.is_empty() {
            let leo = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            return Ok(AppendResult {
                base_offset: leo,
                last_offset: leo - 1,
                log_append_time: -1,
                log_start_offset: g.log_start_offset,
                record_count: 0,
                duplicate: false,
            });
        }

        // Validate idempotent sequence/epoch across all batches before mutating the log.
        let metas: Vec<BatchMeta> = frames
            .iter()
            .map(|frame| parse_batch_v2_header(frame, false))
            .collect::<Result<Vec<_>>>()?;
        if let Some(dup) =
            validate_batch_sequence(&g.producer_state, g.log_start_offset, metas.iter())?
        {
            return Ok(dup);
        }

        let first_base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        g.producer_state
            .assign_leader_epoch(leader_epoch, first_base_offset);

        let mut last_offset = first_base_offset;
        let mut log_append_time = -1i64;
        let mut total_records = 0i32;

        let ts_type = g.config.message_timestamp_type;
        for frame in &mut frames {
            Self::maybe_roll_segment(&mut g, frame.len() as u64, now)?;
            let base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            let (meta, append_ts) = patch_batch_v2(frame, base_offset, leader_epoch, ts_type, now)?;
            if append_ts >= 0 {
                log_append_time = append_ts;
            }
            let flushed = Self::append_frame_locked(&mut g, frame, &meta, now)?;
            g.producer_state.record_data_batch(
                meta.producer_id,
                meta.producer_epoch,
                meta.base_sequence,
                meta.last_sequence(),
                meta.base_offset,
                meta.last_offset(),
                meta.max_timestamp,
                meta.is_transactional(),
            );
            if flushed {
                let dir = g.dir.clone();
                g.producer_state.persist_at(&dir, meta.next_offset())?;
            }
            last_offset = meta.last_offset();
            total_records += meta.records_count.max(meta.last_offset_delta + 1);
        }

        let new_leo = last_offset + 1;
        if advance_hw {
            g.high_watermark = new_leo;
        }
        let log_start_offset = g.log_start_offset;
        drop(g);
        self.append_notify.notify_waiters();

        Ok(AppendResult {
            base_offset: first_base_offset,
            last_offset,
            log_append_time,
            log_start_offset,
            record_count: total_records,
            duplicate: false,
        })
    }

    /// Append a Kafka Transaction COMMIT or ABORT control batch to this partition log.
    #[allow(clippy::too_many_arguments)]
    pub fn append_control_batch(
        &self,
        leader_epoch: i32,
        producer_id: i64,
        producer_epoch: i16,
        is_commit: bool,
        coordinator_epoch: i32,
        advance_hw: bool,
    ) -> Result<i64> {
        let now = now_epoch_ms();
        let mut g = self.inner.write();
        let base_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        g.producer_state
            .assign_leader_epoch(leader_epoch, base_offset);

        let frame = build_control_batch(
            base_offset,
            leader_epoch,
            producer_id,
            producer_epoch,
            is_commit,
            coordinator_epoch,
            now,
        )?;
        let meta = parse_batch_v2_header(&frame, false)?;
        Self::maybe_roll_segment(&mut g, frame.len() as u64, now)?;
        Self::append_frame_locked(&mut g, &frame, &meta, now)?;

        g.producer_state.record_control_batch(
            producer_id,
            producer_epoch,
            coordinator_epoch,
            base_offset,
            is_commit,
            now,
        );
        if advance_hw {
            g.high_watermark = meta.next_offset();
        }
        let leo = meta.next_offset();
        let dir = g.dir.clone();
        g.producer_state.persist_at(&dir, leo)?;
        drop(g);
        self.append_notify.notify_waiters();
        Ok(base_offset)
    }

    /// Append exact raw RecordBatch v2 frames fetched by a follower replica from the leader.
    pub fn append_follower_batches(&self, raw_records: &[u8], leader_hw: i64) -> Result<i64> {
        let now = now_epoch_ms();
        let mut g = self.inner.write();

        let mut pos = 0usize;
        while pos < raw_records.len() {
            let slice = &raw_records[pos..];
            let meta = parse_batch_v2_header(slice, true)?;
            let frame_len = meta.total_len();
            let frame = &slice[..frame_len];
            pos += frame_len;

            let expected_leo = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            if meta.last_offset() < expected_leo {
                // Already have this batch — skip idempotently.
                continue;
            }
            if meta.base_offset != expected_leo {
                return Err(StorageError::OffsetOutOfRange {
                    requested: meta.base_offset,
                    earliest: g.log_start_offset,
                    latest: expected_leo,
                });
            }

            Self::maybe_roll_segment(&mut g, frame_len as u64, now)?;
            g.producer_state
                .assign_leader_epoch(meta.partition_leader_epoch, meta.base_offset);
            let flushed = Self::append_frame_locked(&mut g, frame, &meta, now)?;

            if meta.is_control_batch() {
                if let Some((is_commit, coordinator_epoch)) = decode_control_marker_details(frame) {
                    g.producer_state.record_control_batch(
                        meta.producer_id,
                        meta.producer_epoch,
                        coordinator_epoch,
                        meta.base_offset,
                        is_commit,
                        meta.max_timestamp,
                    );
                }
            } else {
                g.producer_state.record_data_batch(
                    meta.producer_id,
                    meta.producer_epoch,
                    meta.base_sequence,
                    meta.last_sequence(),
                    meta.base_offset,
                    meta.last_offset(),
                    meta.max_timestamp,
                    meta.is_transactional(),
                );
            }
            if flushed {
                let dir = g.dir.clone();
                g.producer_state.persist_at(&dir, meta.next_offset())?;
            }
        }

        let new_leo = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        let low = g.log_start_offset.min(new_leo);
        let clamped_hw = leader_hw.clamp(low, new_leo);
        if clamped_hw > g.high_watermark {
            g.high_watermark = clamped_hw;
        }
        drop(g);
        self.append_notify.notify_waiters();
        Ok(new_leo)
    }

    /// Zero-allocation fast path for `ReadUncommitted` client fetches whose result fits in a
    /// single segment (99.9%+ of sustained consume traffic).
    pub fn read_single_slice(
        &self,
        fetch_offset: i64,
        max_bytes: usize,
        allow_single_oversize: bool,
    ) -> Result<SingleSliceRead> {
        let g = self.inner.read();
        let leo = g
            .segments
            .last()
            .map(|s| s.next_offset)
            .unwrap_or(g.log_start_offset);
        let hw = g.high_watermark;
        let lso = match g.producer_state.first_unstable_offset() {
            Some(u) => hw.min(u),
            None => hw,
        };

        if fetch_offset < g.log_start_offset || fetch_offset > leo {
            return Err(StorageError::OffsetOutOfRange {
                requested: fetch_offset,
                earliest: g.log_start_offset,
                latest: leo,
            });
        }

        if fetch_offset >= hw || max_bytes == 0 {
            return Ok(SingleSliceRead::Single {
                slice: None,
                high_watermark: hw,
                last_stable_offset: lso,
                log_start_offset: g.log_start_offset,
            });
        }

        let seg_start = g
            .segments
            .partition_point(|s| s.next_offset <= fetch_offset);
        for (rel_idx, seg) in g.segments[seg_start..].iter().enumerate() {
            if seg.next_offset <= fetch_offset {
                continue;
            }
            if seg.base_offset >= hw {
                break;
            }
            let Some(slice) =
                seg.locate_read_slice(fetch_offset, hw, max_bytes, allow_single_oversize)?
            else {
                break;
            };
            // Check whether a later segment could contribute more bytes within `max_bytes`.
            if slice.len < max_bytes && slice.next_offset < hw {
                let next_idx = seg_start + rel_idx + 1;
                if let Some(next_seg) = g.segments.get(next_idx)
                    && next_seg.base_offset < hw
                {
                    return Ok(SingleSliceRead::MultiSegment);
                }
            }
            return Ok(SingleSliceRead::Single {
                slice: Some(slice),
                high_watermark: hw,
                last_stable_offset: lso,
                log_start_offset: g.log_start_offset,
            });
        }

        Ok(SingleSliceRead::Single {
            slice: None,
            high_watermark: hw,
            last_stable_offset: lso,
            log_start_offset: g.log_start_offset,
        })
    }

    /// Locate contiguous segment file slice(s) starting at `fetch_offset` respecting
    /// `isolation_level` and `max_bytes`, without copying record bytes into user space.
    pub fn read_slices(
        &self,
        fetch_offset: i64,
        max_bytes: usize,
        isolation_level: IsolationLevel,
        is_follower: bool,
        allow_single_oversize: bool,
    ) -> Result<ReadSlicesResult> {
        let g = self.inner.read();
        let leo = g
            .segments
            .last()
            .map(|s| s.next_offset)
            .unwrap_or(g.log_start_offset);
        let hw = g.high_watermark;
        let lso = match g.producer_state.first_unstable_offset() {
            Some(u) => hw.min(u),
            None => hw,
        };

        if fetch_offset < g.log_start_offset || fetch_offset > leo {
            return Err(StorageError::OffsetOutOfRange {
                requested: fetch_offset,
                earliest: g.log_start_offset,
                latest: leo,
            });
        }

        let max_visible_offset = if is_follower {
            leo
        } else {
            match isolation_level {
                IsolationLevel::ReadUncommitted => hw,
                IsolationLevel::ReadCommitted => lso,
            }
        };

        if fetch_offset >= max_visible_offset || max_bytes == 0 {
            return Ok(ReadSlicesResult {
                slices: Vec::new(),
                total_bytes: 0,
                high_watermark: hw,
                last_stable_offset: lso,
                log_start_offset: g.log_start_offset,
                aborted_transactions: Vec::new(),
            });
        }

        let mut slices = Vec::new();
        let mut total_bytes = 0usize;
        let mut cursor_offset = fetch_offset;
        let mut remaining = max_bytes;

        let seg_start = g
            .segments
            .partition_point(|s| s.next_offset <= cursor_offset);
        for seg in &g.segments[seg_start..] {
            if seg.next_offset <= cursor_offset {
                continue;
            }
            if seg.base_offset >= max_visible_offset {
                break;
            }
            let Some(slice) = seg.locate_read_slice(
                cursor_offset,
                max_visible_offset,
                remaining,
                allow_single_oversize && total_bytes == 0,
            )?
            else {
                break;
            };
            cursor_offset = slice.next_offset;
            total_bytes += slice.len;
            slices.push(slice);
            if total_bytes >= max_bytes {
                break;
            }
            remaining = max_bytes.saturating_sub(total_bytes);
        }

        let aborted_transactions =
            if !is_follower && isolation_level == IsolationLevel::ReadCommitted {
                g.producer_state
                    .aborted_transactions_in_range(fetch_offset, cursor_offset.max(fetch_offset))
            } else {
                Vec::new()
            };

        Ok(ReadSlicesResult {
            slices,
            total_bytes,
            high_watermark: hw,
            last_stable_offset: lso,
            log_start_offset: g.log_start_offset,
            aborted_transactions,
        })
    }

    /// Read RecordBatch v2 frames starting at `fetch_offset` respecting `isolation_level` and `max_bytes`.
    ///
    /// When `is_follower` is true, reads up to LEO instead of HW/LSO so followers can replicate
    /// uncommitted leader records and advance HW.
    pub fn read(
        &self,
        fetch_offset: i64,
        max_bytes: usize,
        isolation_level: IsolationLevel,
        is_follower: bool,
        allow_single_oversize: bool,
    ) -> Result<ReadResult> {
        let located = self.read_slices(
            fetch_offset,
            max_bytes,
            isolation_level,
            is_follower,
            allow_single_oversize,
        )?;

        let records = match located.slices.as_slice() {
            [] => Bytes::new(),
            [single] => single.read_bytes()?,
            many => {
                let mut buf = vec![0u8; located.total_bytes];
                let mut offset = 0usize;
                for slice in many {
                    slice.read_into(&mut buf[offset..offset + slice.len])?;
                    offset += slice.len;
                }
                Bytes::from(buf)
            }
        };

        Ok(ReadResult {
            records,
            high_watermark: located.high_watermark,
            last_stable_offset: located.last_stable_offset,
            log_start_offset: located.log_start_offset,
            aborted_transactions: located.aborted_transactions,
        })
    }

    /// Kafka `ListOffsets` implementation (`EARLIEST`, `LATEST`, `MAX_TIMESTAMP`, or specific timestamp).
    /// Returns `(offset, timestamp, leader_epoch)`.
    pub fn list_offsets(
        &self,
        timestamp: i64,
        isolation_level: IsolationLevel,
    ) -> Result<(i64, i64, i32)> {
        let g = self.inner.read();
        let hw = g.high_watermark;
        let lso = match g.producer_state.first_unstable_offset() {
            Some(u) => hw.min(u),
            None => hw,
        };
        let visible_end = match isolation_level {
            IsolationLevel::ReadUncommitted => hw,
            IsolationLevel::ReadCommitted => lso,
        };
        let latest_epoch = g
            .producer_state
            .leader_epochs
            .last()
            .map(|e| e.epoch)
            .unwrap_or(0);

        match timestamp {
            EARLIEST_TIMESTAMP | EARLIEST_LOCAL_TIMESTAMP => Ok((g.log_start_offset, -1, 0)),
            LATEST_TIMESTAMP => Ok((visible_end, -1, latest_epoch)),
            MAX_TIMESTAMP => {
                let mut best_ts = -1i64;
                let mut best_off = -1i64;
                for seg in &g.segments {
                    if seg.max_timestamp > best_ts
                        && seg.max_timestamp_offset >= g.log_start_offset
                        && seg.max_timestamp_offset < visible_end
                    {
                        best_ts = seg.max_timestamp;
                        best_off = seg.max_timestamp_offset;
                    }
                }
                Ok((best_off, best_ts, latest_epoch))
            }
            ts => {
                for seg in &g.segments {
                    if let Some(found) =
                        seg.find_offset_by_timestamp_in_range(g.log_start_offset, ts, visible_end)?
                    {
                        return Ok(found);
                    }
                }
                Ok((-1, -1, -1))
            }
        }
    }

    /// Kafka `OffsetForLeaderEpoch` lookup.
    pub fn offset_for_leader_epoch(&self, leader_epoch: i32) -> (i32, i64) {
        let g = self.inner.read();
        let leo = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        g.producer_state.end_offset_for_epoch(leader_epoch, leo)
    }

    /// Kafka `DeleteRecords`: advance `log_start_offset` up to `target_offset` (or HW if `-1`)
    /// and immediately delete any closed segments completely below the new start offset.
    pub fn delete_records_before(&self, target_offset: i64) -> Result<i64> {
        let mut g = self.inner.write();
        let hw = g.high_watermark;
        let desired = if target_offset == -1 {
            hw
        } else if target_offset > hw {
            return Err(StorageError::OffsetOutOfRange {
                requested: target_offset,
                earliest: g.log_start_offset,
                latest: hw,
            });
        } else {
            target_offset
        };

        if desired > g.log_start_offset {
            g.log_start_offset = desired;
            // Remove closed segments completely below the new log_start_offset.
            while g.segments.len() > 1 && g.segments[0].next_offset <= g.log_start_offset {
                let removed = g.segments.remove(0);
                removed.delete_files()?;
            }
            let start = g.log_start_offset;
            let leo = g.segments.last().map(|s| s.next_offset).unwrap_or(start);
            let dir = g.dir.clone();
            g.producer_state.log_start_offset = start;
            g.producer_state.prune_below(start);
            g.producer_state.persist_at(&dir, leo)?;
        }
        Ok(g.log_start_offset)
    }

    /// Truncate log entries at or above `target_offset` (used on follower leader failover).
    pub fn truncate_to(&self, target_offset: i64) -> Result<()> {
        let mut g = self.inner.write();
        let leo = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        if target_offset >= leo {
            return Ok(());
        }

        // Remove segments completely at or above target_offset (always keep at least 1 segment).
        while g.segments.len() > 1 && g.segments.last().unwrap().base_offset >= target_offset {
            if let Some(removed) = g.segments.pop() {
                removed.delete_files()?;
            }
        }
        if let Some(last) = g.segments.last_mut() {
            last.truncate_to(target_offset)?;
        }
        let new_leo = g
            .segments
            .last()
            .map(|s| s.next_offset)
            .unwrap_or(g.log_start_offset);
        if g.log_start_offset > new_leo {
            g.log_start_offset = new_leo;
        }
        if g.high_watermark > new_leo {
            g.high_watermark = new_leo;
        }
        // Truncate producer state to the actual post-truncation LEO (`new_leo`) rather than raw
        // `target_offset`, since `Segment::truncate_to` retains a multi-record batch that straddles
        // `target_offset`.
        g.producer_state.log_start_offset = g.log_start_offset;
        g.producer_state.truncate_to(new_leo);
        let dir = g.dir.clone();
        g.producer_state.persist_at(&dir, new_leo)?;
        Ok(())
    }

    /// Execute retention (time, bytes, smart disk %) and log compaction policies.
    pub fn run_maintenance(&self) -> Result<CleanupStats> {
        let now = now_epoch_ms();
        let mut g = self.inner.write();
        let dir = g.dir.clone();
        let cfg = g.config.clone();

        let del_stats = run_delete_retention(&dir, &mut g.segments, &cfg, now)?;
        let cmp_stats = run_log_compaction(&dir, &mut g.segments, &cfg, now)?;

        if let Some(first) = g.segments.first()
            && first.base_offset > g.log_start_offset
        {
            g.log_start_offset = first.base_offset;
            let start = g.log_start_offset;
            let leo = g.segments.last().map(|s| s.next_offset).unwrap_or(start);
            g.producer_state.log_start_offset = start;
            g.producer_state.prune_below(start);
            g.producer_state.persist_at(&dir, leo)?;
        }

        Ok(CleanupStats {
            segments_deleted: del_stats.segments_deleted,
            bytes_freed: del_stats.bytes_freed + cmp_stats.bytes_freed,
            segments_compacted: cmp_stats.segments_compacted,
            records_removed_by_compaction: cmp_stats.records_removed_by_compaction,
        })
    }

    /// Force roll the active segment (useful for testing retention and compaction).
    pub fn force_roll_segment(&self) -> Result<()> {
        let now = now_epoch_ms();
        let mut g = self.inner.write();
        let next_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
        if let Some(active) = g.segments.last_mut() {
            if active.size_bytes == 0 {
                return Ok(());
            }
            active.flush()?;
        }
        let dir = g.dir.clone();
        g.producer_state.persist_at(&dir, next_offset)?;
        let new_seg = Segment::open(&g.dir, next_offset, g.config.index_interval_bytes, now)?;
        sync_dir(&g.dir)?;
        g.segments.push(new_seg);
        Ok(())
    }

    pub fn segment_count(&self) -> usize {
        self.inner.read().segments.len()
    }

    pub fn size_bytes(&self) -> u64 {
        self.inner
            .read()
            .segments
            .iter()
            .map(|s| s.size_bytes)
            .sum()
    }

    pub fn describe_producers(&self) -> Vec<ActiveProducerInfo> {
        self.inner.read().producer_state.active_producers()
    }

    pub fn flush(&self) -> Result<()> {
        let mut g = self.inner.write();
        for seg in &mut g.segments {
            seg.flush()?;
        }
        let leo = g
            .segments
            .last()
            .map(|s| s.next_offset)
            .unwrap_or(g.log_start_offset);
        let dir = g.dir.clone();
        g.producer_state.persist_at(&dir, leo)?;
        g.unflushed_messages = 0;
        g.last_flush_ms = now_epoch_ms();
        Ok(())
    }

    /// Remove the entire partition directory from disk (used by `DeleteTopics`).
    pub fn delete(self) -> Result<()> {
        let dir = self.inner.read().dir.clone();
        if dir.exists() {
            fs::remove_dir_all(&dir)?;
        }
        Ok(())
    }

    fn maybe_roll_segment(
        g: &mut PartitionLogInner,
        incoming_bytes: u64,
        now_ms: i64,
    ) -> Result<()> {
        let need_roll = if let Some(active) = g.segments.last() {
            active.size_bytes > 0
                && (active.size_bytes + incoming_bytes > g.config.segment_bytes
                    || (g.config.segment_ms > 0
                        && now_ms.saturating_sub(active.created_ms) >= g.config.segment_ms))
        } else {
            true
        };
        if need_roll {
            let next_offset = g.segments.last().map(|s| s.next_offset).unwrap_or(0);
            if let Some(active) = g.segments.last_mut() {
                active.flush()?;
            }
            let dir = g.dir.clone();
            g.producer_state.persist_at(&dir, next_offset)?;
            let seg = Segment::open(&g.dir, next_offset, g.config.index_interval_bytes, now_ms)?;
            sync_dir(&g.dir)?;
            g.segments.push(seg);
        }
        Ok(())
    }

    fn append_frame_locked(
        g: &mut PartitionLogInner,
        frame: &[u8],
        meta: &BatchMeta,
        now_ms: i64,
    ) -> Result<bool> {
        let active = g
            .segments
            .last_mut()
            .ok_or_else(|| StorageError::Io(std::io::Error::other("no active segment")))?;
        active.append(frame, meta)?;
        g.unflushed_messages += meta.records_count.max(1) as u64;
        let should_flush = g.unflushed_messages >= g.config.flush_messages
            || (g.config.flush_ms >= 0
                && now_ms.saturating_sub(g.last_flush_ms) >= g.config.flush_ms);
        if should_flush {
            active.flush()?;
            g.unflushed_messages = 0;
            g.last_flush_ms = now_ms;
            return Ok(true);
        }
        Ok(false)
    }
}

/// Validate idempotent producer sequence/epoch rules across one or more batches in a single
/// Produce payload before mutating the commit log.
///
/// Tracks intra-request `(producer_id, producer_epoch, last_sequence)` continuations so multi-batch
/// payloads from the same producer accept valid consecutive sequences and reject intra-request
/// duplicates or gaps atomically.
fn validate_batch_sequence<'a>(
    producer_state: &ProducerStateStore,
    log_start_offset: i64,
    mut metas: impl ExactSizeIterator<Item = &'a BatchMeta>,
) -> Result<Option<AppendResult>> {
    if metas.len() == 1
        && let Some(meta) = metas.next()
    {
        return match producer_state.validate_append(
            meta.producer_id,
            meta.producer_epoch,
            meta.base_sequence,
            meta.last_sequence(),
        ) {
            Ok(()) => Ok(None),
            Err(StorageError::DuplicateSequenceNumber {
                base_offset,
                last_offset,
                timestamp,
            }) => Ok(Some(AppendResult {
                base_offset,
                last_offset,
                log_append_time: timestamp,
                log_start_offset,
                record_count: (last_offset - base_offset + 1) as i32,
                duplicate: true,
            })),
            Err(e) => Err(e),
        };
    }

    let mut fresh_in_flight: Vec<(i64, i16, i32)> = Vec::new();
    let mut dup_in_flight: Vec<(i64, i16, i32)> = Vec::new();
    // (base_offset, last_offset, timestamp, record_count, first_dup_seq)
    let mut dup_span: Option<(i64, i64, i64, i32, i32)> = None;
    let mut all_duplicates = true;

    for meta in metas {
        if meta.producer_id == NO_PRODUCER_ID || meta.base_sequence == NO_SEQUENCE {
            if let Some((_, _, _, _, dup_seq)) = dup_span {
                let expected = dup_in_flight
                    .last()
                    .map(|&(_, _, seq)| ProducerStateStore::next_sequence(seq))
                    .unwrap_or(dup_seq);
                return Err(StorageError::OutOfOrderSequenceNumber {
                    expected,
                    actual: meta.base_sequence,
                });
            }
            all_duplicates = false;
            continue;
        }
        if let Some((_, prev_epoch, prev_last_seq)) = fresh_in_flight
            .iter_mut()
            .find(|(pid, _, _)| *pid == meta.producer_id)
        {
            all_duplicates = false;
            validate_in_flight_continuation(prev_epoch, prev_last_seq, meta)?;
            continue;
        }

        match producer_state.validate_append(
            meta.producer_id,
            meta.producer_epoch,
            meta.base_sequence,
            meta.last_sequence(),
        ) {
            Ok(()) => {
                if let Some((_, _, _, _, dup_seq)) = dup_span {
                    return Err(StorageError::OutOfOrderSequenceNumber {
                        expected: meta.base_sequence,
                        actual: dup_seq,
                    });
                }
                all_duplicates = false;
                fresh_in_flight.push((meta.producer_id, meta.producer_epoch, meta.last_sequence()));
            }
            Err(StorageError::DuplicateSequenceNumber {
                base_offset,
                last_offset,
                timestamp,
            }) => {
                if !all_duplicates {
                    let expected = producer_state
                        .producers
                        .get(&meta.producer_id)
                        .and_then(|entry| entry.recent_batches.back())
                        .map(|last| ProducerStateStore::next_sequence(last.last_sequence))
                        .unwrap_or(0);
                    return Err(StorageError::OutOfOrderSequenceNumber {
                        expected,
                        actual: meta.base_sequence,
                    });
                }
                if let Some((_, prev_epoch, prev_last_seq)) = dup_in_flight
                    .iter_mut()
                    .find(|(pid, _, _)| *pid == meta.producer_id)
                {
                    validate_in_flight_continuation(prev_epoch, prev_last_seq, meta)?;
                } else {
                    dup_in_flight.push((
                        meta.producer_id,
                        meta.producer_epoch,
                        meta.last_sequence(),
                    ));
                }
                let batch_records = (last_offset - base_offset + 1) as i32;
                dup_span = Some(match dup_span {
                    None => (
                        base_offset,
                        last_offset,
                        timestamp,
                        batch_records,
                        meta.base_sequence,
                    ),
                    Some((first_base, prev_last, _, total_records, first_seq)) => (
                        first_base.min(base_offset),
                        prev_last.max(last_offset),
                        timestamp,
                        total_records.saturating_add(batch_records),
                        first_seq,
                    ),
                });
            }
            Err(e) => return Err(e),
        }
    }

    if all_duplicates && let Some((base_offset, last_offset, timestamp, record_count, _)) = dup_span
    {
        return Ok(Some(AppendResult {
            base_offset,
            last_offset,
            log_append_time: timestamp,
            log_start_offset,
            record_count,
            duplicate: true,
        }));
    }
    Ok(None)
}

fn validate_in_flight_continuation(
    prev_epoch: &mut i16,
    prev_last_seq: &mut i32,
    meta: &BatchMeta,
) -> Result<()> {
    if meta.producer_epoch < *prev_epoch {
        return Err(StorageError::InvalidProducerEpoch {
            current: *prev_epoch,
            received: meta.producer_epoch,
        });
    }
    if meta.producer_epoch > *prev_epoch {
        if meta.base_sequence != 0 {
            return Err(StorageError::OutOfOrderSequenceNumber {
                expected: 0,
                actual: meta.base_sequence,
            });
        }
        *prev_epoch = meta.producer_epoch;
        *prev_last_seq = meta.last_sequence();
        return Ok(());
    }
    let expected = ProducerStateStore::next_sequence(*prev_last_seq);
    if meta.base_sequence != expected {
        return Err(StorageError::OutOfOrderSequenceNumber {
            expected,
            actual: meta.base_sequence,
        });
    }
    *prev_last_seq = meta.last_sequence();
    Ok(())
}

/// Returns whether `next` is an in-order pipelined idempotent continuation of `prev`
/// for the same producer within an uncommitted group-commit chunk.
#[inline]
fn is_pipelined_sequence_continuation(prev: &BatchMeta, next: &BatchMeta) -> bool {
    prev.base_sequence >= 0
        && next.base_sequence >= 0
        && next.producer_epoch == prev.producer_epoch
        && next.base_sequence == ProducerStateStore::next_sequence(prev.last_sequence())
}

/// Format a partition directory path `<data_dir>/<topic>-<partition>`.
pub fn partition_dir(data_dir: &Path, topic: &str, partition: i32) -> PathBuf {
    data_dir.join(format!("{topic}-{partition}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn meta_with_seq(producer_epoch: i16, base_sequence: i32, records_count: i32) -> BatchMeta {
        BatchMeta {
            base_offset: 0,
            batch_length: 49,
            partition_leader_epoch: 1,
            magic: 2,
            crc: 0,
            attributes: 0,
            last_offset_delta: (records_count - 1).max(0),
            base_timestamp: 1000,
            max_timestamp: 1000,
            producer_id: 77,
            producer_epoch,
            base_sequence,
            records_count,
        }
    }

    #[test]
    fn pipelined_sequence_continuation_requires_non_negative_sequences() {
        // Normal single-record, multi-record, and i32::MAX wraparound continuations.
        assert!(is_pipelined_sequence_continuation(
            &meta_with_seq(0, 0, 1),
            &meta_with_seq(0, 1, 1),
        ));
        assert!(is_pipelined_sequence_continuation(
            &meta_with_seq(0, 0, 3),
            &meta_with_seq(0, 3, 1),
        ));
        assert!(is_pipelined_sequence_continuation(
            &meta_with_seq(0, i32::MAX, 1),
            &meta_with_seq(0, 0, 1),
        ));

        // Negative prev.base_sequence (both NO_SEQUENCE and non-NO_SEQUENCE < 0) must never
        // match seq=0 as a fast continuation even though last_sequence() == NO_SEQUENCE (-1)
        // and next_sequence(-1) == 0.
        for neg_seq in [NO_SEQUENCE, -2, i32::MIN] {
            let prev = meta_with_seq(0, neg_seq, 1);
            assert_eq!(prev.last_sequence(), NO_SEQUENCE);
            assert!(!is_pipelined_sequence_continuation(
                &prev,
                &meta_with_seq(0, 0, 1),
            ));
        }

        // Negative next.base_sequence must also be rejected.
        for neg_seq in [NO_SEQUENCE, -2, i32::MIN] {
            assert!(!is_pipelined_sequence_continuation(
                &meta_with_seq(0, 0, 1),
                &meta_with_seq(0, neg_seq, 1),
            ));
        }

        // Epoch or sequence mismatches must fall back to flush + validate_append.
        assert!(!is_pipelined_sequence_continuation(
            &meta_with_seq(0, 0, 1),
            &meta_with_seq(1, 1, 1),
        ));
        assert!(!is_pipelined_sequence_continuation(
            &meta_with_seq(0, 0, 1),
            &meta_with_seq(0, 2, 1),
        ));
    }
}
