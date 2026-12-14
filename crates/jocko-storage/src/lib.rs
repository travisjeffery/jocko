//! Durable Kafka-compatible commit log storage engine for Jocko.

pub mod batch;
pub mod cleaner;
pub mod commit_log;
pub mod config;
pub mod error;
pub mod index;
pub mod producer_state;
pub mod segment;

pub use batch::{build_control_batch, encode_simple_batch, parse_batch_v2_header};
pub use cleaner::{CleanupStats, disk_usage_percent};
pub use commit_log::{
    AppendResult, EARLIEST_LOCAL_TIMESTAMP, EARLIEST_TIMESTAMP, IsolationLevel, LATEST_TIMESTAMP,
    MAX_TIMESTAMP, PartitionLog, ReadResult, ReadSlicesResult, SingleSliceRead, now_epoch_ms,
    partition_dir,
};
pub use config::{CleanupPolicy, CompressionConfig, LogConfig, TimestampTypeConfig};
pub use error::{Result, StorageError};
pub use producer_state::{AbortedTransaction, ActiveProducerInfo, EpochEntry};
pub use segment::SegmentSlice;

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{Bytes, BytesMut};
    use indexmap::IndexMap;
    use kafka_protocol::records::{
        Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions,
        TimestampType,
    };
    use tempfile::TempDir;

    fn make_idempotent_batch(
        pid: i64,
        epoch: i16,
        base_seq: i32,
        transactional: bool,
        pairs: &[(&[u8], Option<&[u8]>)],
        ts: i64,
    ) -> Bytes {
        let recs: Vec<Record> = pairs
            .iter()
            .enumerate()
            .map(|(i, (k, v))| Record {
                transactional,
                control: false,
                delete_horizon: false,
                partition_leader_epoch: 0,
                producer_id: pid,
                producer_epoch: epoch,
                timestamp_type: TimestampType::Creation,
                offset: i as i64,
                sequence: base_seq + i as i32,
                timestamp: ts,
                key: Some(Bytes::copy_from_slice(k)),
                value: v.map(Bytes::copy_from_slice),
                headers: IndexMap::new(),
            })
            .collect();
        let mut buf = BytesMut::new();
        RecordBatchEncoder::encode(
            &mut buf,
            recs.iter(),
            &RecordEncodeOptions {
                version: 2,
                compression: Compression::None,
            },
        )
        .unwrap();
        buf.freeze()
    }

    #[test]
    fn append_read_all_compressions_and_reopen() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        let codecs = [
            Compression::None,
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ];
        for (idx, codec) in codecs.iter().enumerate() {
            let k = format!("key-{idx}");
            let v = format!("val-{idx}");
            let batch = encode_simple_batch(
                &[(Some(k.as_bytes()), Some(v.as_bytes()))],
                1000 + idx as i64,
                *codec,
            )
            .unwrap();
            let res = log.append_client_batches(&batch, 1, true).unwrap();
            assert_eq!(res.base_offset, idx as i64);
        }
        assert_eq!(log.log_end_offset(), 5);

        // Reopen from disk and verify every record round-trips intact.
        drop(log);
        let reopened = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();
        assert_eq!(reopened.log_end_offset(), 5);
        let read = reopened
            .read(0, 1024 * 1024, IsolationLevel::ReadUncommitted, false, true)
            .unwrap();
        let mut cursor = read.records;
        let sets = RecordBatchDecoder::decode_all(&mut cursor).unwrap();
        let all_recs: Vec<Record> = sets.into_iter().flat_map(|s| s.records).collect();
        assert_eq!(all_recs.len(), 5);
        for (idx, rec) in all_recs.iter().enumerate() {
            assert_eq!(rec.offset, idx as i64);
            assert_eq!(rec.key.as_deref(), Some(format!("key-{idx}").as_bytes()));
            assert_eq!(rec.value.as_deref(), Some(format!("val-{idx}").as_bytes()));
        }
    }

    #[test]
    fn idempotent_producer_dedup_and_fencing() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        let b0 = make_idempotent_batch(42, 0, 0, false, &[(b"k", Some(b"v0"))], 1000);
        let r0 = log.append_client_batches(&b0, 1, true).unwrap();
        assert_eq!(r0.base_offset, 0);
        assert!(!r0.duplicate);

        // Exact duplicate returns original offset idempotently without growing log.
        let r0_dup = log.append_client_batches(&b0, 1, true).unwrap();
        assert_eq!(r0_dup.base_offset, 0);
        assert!(r0_dup.duplicate);
        assert_eq!(log.log_end_offset(), 1);

        // Out-of-order sequence rejected.
        let b2 = make_idempotent_batch(42, 0, 2, false, &[(b"k", Some(b"v2"))], 1001);
        let err = log.append_client_batches(&b2, 1, true).unwrap_err();
        assert!(matches!(err, StorageError::OutOfOrderSequenceNumber { .. }));

        // Sequential batch accepted.
        let b1 = make_idempotent_batch(42, 0, 1, false, &[(b"k", Some(b"v1"))], 1002);
        let r1 = log.append_client_batches(&b1, 1, true).unwrap();
        assert_eq!(r1.base_offset, 1);

        // Higher epoch resets sequence to 0; old epoch is fenced.
        let b_new_epoch = make_idempotent_batch(42, 1, 0, false, &[(b"k", Some(b"v_e1"))], 1003);
        let r2 = log.append_client_batches(&b_new_epoch, 1, true).unwrap();
        assert_eq!(r2.base_offset, 2);

        let stale = make_idempotent_batch(42, 0, 2, false, &[(b"k", Some(b"stale"))], 1004);
        let err = log.append_client_batches(&stale, 1, true).unwrap_err();
        assert!(matches!(err, StorageError::InvalidProducerEpoch { .. }));
    }

    #[test]
    fn transactional_read_committed_lso_and_abort() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        // 1. Non-transactional record at offset 0.
        let b0 =
            encode_simple_batch(&[(Some(b"k0"), Some(b"v0"))], 1000, Compression::None).unwrap();
        log.append_client_batches(&b0, 1, true).unwrap();
        assert_eq!(log.last_stable_offset(), 1);

        // 2. Transactional record at offset 1 (uncommitted -> LSO freezes at 1!).
        let b_txn = make_idempotent_batch(7, 0, 0, true, &[(b"kt", Some(b"vt"))], 1001);
        log.append_client_batches(&b_txn, 1, true).unwrap();
        assert_eq!(log.high_watermark(), 2);
        assert_eq!(log.last_stable_offset(), 1);

        // read_committed sees only offset 0 while txn is open.
        let rc = log
            .read(0, 1024 * 1024, IsolationLevel::ReadCommitted, false, true)
            .unwrap();
        assert_eq!(rc.last_stable_offset, 1);
        let sets = RecordBatchDecoder::decode_all(&mut rc.records.clone()).unwrap();
        assert_eq!(sets.len(), 1);

        // 3. Write ABORT marker at offset 2 -> LSO advances to 3 and aborted_transactions populated.
        let marker_off = log.append_control_batch(1, 7, 0, false, 1, true).unwrap();
        assert_eq!(marker_off, 2);
        assert_eq!(log.last_stable_offset(), 3);

        let rc_after = log
            .read(0, 1024 * 1024, IsolationLevel::ReadCommitted, false, true)
            .unwrap();
        assert_eq!(rc_after.aborted_transactions.len(), 1);
        assert_eq!(rc_after.aborted_transactions[0].producer_id, 7);
        assert_eq!(rc_after.aborted_transactions[0].first_offset, 1);
    }

    #[test]
    fn log_compaction_keeps_latest_key_and_drops_expired_tombstones() {
        let tmp = TempDir::new().unwrap();
        let cfg = LogConfig {
            cleanup_policy: CleanupPolicy::Compact,
            segment_bytes: 1024,
            delete_retention_ms: 1_000,
            ..Default::default()
        };
        let log = PartitionLog::open(tmp.path(), cfg).unwrap();

        let old_ts = now_epoch_ms() - 10_000;
        let b1 = encode_simple_batch(
            &[
                (Some(b"a"), Some(b"1")),
                (Some(b"b"), Some(b"1")),
                (Some(b"c"), Some(b"1")),
            ],
            old_ts,
            Compression::None,
        )
        .unwrap();
        log.append_client_batches(&b1, 1, true).unwrap();
        log.force_roll_segment().unwrap();

        let b2 = encode_simple_batch(
            &[
                (Some(b"a"), Some(b"2")),
                (Some(b"b"), None), // expired tombstone
            ],
            old_ts,
            Compression::None,
        )
        .unwrap();
        log.append_client_batches(&b2, 1, true).unwrap();
        log.force_roll_segment().unwrap();

        // Active segment holds a recent update so the first two segments are closed.
        let b3 = encode_simple_batch(
            &[(Some(b"a"), Some(b"3"))],
            now_epoch_ms(),
            Compression::None,
        )
        .unwrap();
        log.append_client_batches(&b3, 1, true).unwrap();

        let stats = log.run_maintenance().unwrap();
        assert!(stats.segments_compacted >= 1);
        assert!(stats.records_removed_by_compaction >= 3);

        let read = log
            .read(0, 1024 * 1024, IsolationLevel::ReadUncommitted, false, true)
            .unwrap();
        let sets = RecordBatchDecoder::decode_all(&mut read.records.clone()).unwrap();
        let recs: Vec<Record> = sets.into_iter().flat_map(|s| s.records).collect();
        let remaining: Vec<(Vec<u8>, Option<Vec<u8>>)> = recs
            .into_iter()
            .map(|r| (r.key.unwrap().to_vec(), r.value.map(|v| v.to_vec())))
            .collect();
        assert_eq!(
            remaining,
            vec![
                (b"c".to_vec(), Some(b"1".to_vec())),
                (b"a".to_vec(), Some(b"3".to_vec())),
            ]
        );
    }

    #[test]
    fn delete_retention_and_delete_records_and_truncation() {
        let tmp = TempDir::new().unwrap();
        let cfg = LogConfig {
            cleanup_policy: CleanupPolicy::Delete,
            retention_bytes: 200,
            ..Default::default()
        };
        let log = PartitionLog::open(tmp.path(), cfg).unwrap();

        for i in 0..5 {
            let payload = vec![b'x'; 120];
            let batch = encode_simple_batch(
                &[(Some(format!("k{i}").as_bytes()), Some(&payload))],
                1000 + i,
                Compression::None,
            )
            .unwrap();
            log.append_client_batches(&batch, 1, true).unwrap();
            if i < 4 {
                log.force_roll_segment().unwrap();
            }
        }
        assert_eq!(log.segment_count(), 5);

        let stats = log.run_maintenance().unwrap();
        assert!(stats.segments_deleted >= 3);
        assert!(log.log_start_offset() > 0);

        // DeleteRecords advances log_start_offset to current HW.
        let hw = log.high_watermark();
        let new_start = log.delete_records_before(hw).unwrap();
        assert_eq!(new_start, hw);

        // Truncate test on a fresh log.
        let tmp2 = TempDir::new().unwrap();
        let log2 = PartitionLog::open(tmp2.path(), LogConfig::default()).unwrap();
        for i in 0..4 {
            let b = encode_simple_batch(
                &[(Some(b"k"), Some(format!("v{i}").as_bytes()))],
                1000 + i,
                Compression::None,
            )
            .unwrap();
            log2.append_client_batches(&b, i as i32, true).unwrap();
        }
        assert_eq!(log2.offset_for_leader_epoch(2), (2, 3));
        log2.truncate_to(2).unwrap();
        assert_eq!(log2.log_end_offset(), 2);
        assert_eq!(log2.high_watermark(), 2);
    }

    fn flip_byte(path: &std::path::Path, offset: u64) {
        use std::io::{Read, Seek, SeekFrom, Write};
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        f.seek(SeekFrom::Start(offset)).unwrap();
        let mut byte = [0u8; 1];
        f.read_exact(&mut byte).unwrap();
        byte[0] ^= 0xFF;
        f.seek(SeekFrom::Start(offset)).unwrap();
        f.write_all(&byte).unwrap();
    }

    fn segment_log_path(dir: &std::path::Path, base_offset: i64) -> std::path::PathBuf {
        dir.join(format!("{base_offset:020}.log"))
    }

    fn segment_index_path(dir: &std::path::Path, base_offset: i64) -> std::path::PathBuf {
        dir.join(format!("{base_offset:020}.index"))
    }

    fn segment_recovery_path(dir: &std::path::Path, base_offset: i64) -> std::path::PathBuf {
        dir.join(format!("{base_offset:020}.recovery"))
    }

    /// Append `count` single-record batches with ~100-byte values, indexing every batch.
    fn append_indexed_batches(log: &PartitionLog, count: i64, first_ts: i64) -> usize {
        let payload = vec![b'x'; 100];
        let mut frame_len = 0usize;
        for i in 0..count {
            let batch = encode_simple_batch(
                &[(Some(b"k"), Some(payload.as_slice()))],
                first_ts + i,
                Compression::None,
            )
            .unwrap();
            frame_len = batch.len();
            log.append_client_batches(&batch, 1, true).unwrap();
        }
        frame_len
    }

    fn dense_index_config() -> LogConfig {
        LogConfig {
            index_interval_bytes: 1,
            ..Default::default()
        }
    }

    #[test]
    fn closed_segment_reopen_skips_body_scan() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log, 4, 1000);
        log.force_roll_segment().unwrap();
        append_indexed_batches(&log, 1, 2000);
        log.flush().unwrap();
        let closed_path = segment_log_path(tmp.path(), 0);
        let closed_len = std::fs::metadata(&closed_path).unwrap().len();
        drop(log);

        // Corrupt a byte inside the first batch's records (past its 61-byte
        // header) of the closed segment. A full CRC scan would truncate the
        // segment there; fast recovery must not read that body at all.
        flip_byte(&closed_path, 100);

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        assert_eq!(reopened.log_end_offset(), 5);
        assert_eq!(std::fs::metadata(&closed_path).unwrap().len(), closed_len);
    }

    #[test]
    fn closed_segment_without_checkpoint_reopen_skips_body_scan() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log, 4, 1000);
        log.force_roll_segment().unwrap();
        append_indexed_batches(&log, 1, 2000);
        drop(log);

        // Simulate a segment written before checkpoints existed.
        for entry in std::fs::read_dir(tmp.path()).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "recovery") {
                std::fs::remove_file(path).unwrap();
            }
        }
        let closed_path = segment_log_path(tmp.path(), 0);
        let closed_len = std::fs::metadata(&closed_path).unwrap().len();
        flip_byte(&closed_path, 100);

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        assert_eq!(reopened.log_end_offset(), 5);
        assert_eq!(std::fs::metadata(&closed_path).unwrap().len(), closed_len);
    }

    #[test]
    fn clean_shutdown_active_segment_reopen_skips_body_scan() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log, 4, 1000);
        // Flush records the clean state a graceful shutdown leaves behind.
        log.flush().unwrap();
        drop(log);

        flip_byte(&segment_log_path(tmp.path(), 0), 100);

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        assert_eq!(reopened.log_end_offset(), 4);
    }

    #[test]
    fn tail_corruption_in_active_segment_is_still_truncated() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        let frame_len = append_indexed_batches(&log, 4, 1000) as u64;
        log.flush().unwrap();
        drop(log);

        // Corrupt the last batch: even with a clean checkpoint, the tail is
        // CRC-validated on open and the corrupt batch is truncated.
        let path = segment_log_path(tmp.path(), 0);
        let file_len = std::fs::metadata(&path).unwrap().len();
        assert_eq!(file_len, frame_len * 4);
        flip_byte(&path, file_len - 1);

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        assert_eq!(reopened.log_end_offset(), 3);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), frame_len * 3);
    }

    #[test]
    fn unclean_active_segment_corruption_is_still_truncated() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        let frame_len = append_indexed_batches(&log, 4, 1000) as u64;
        // No flush: no checkpoint vouches for this segment, so reopening must
        // fully scan it and truncate at the first corrupt batch.
        drop(log);

        let path = segment_log_path(tmp.path(), 0);
        flip_byte(&path, frame_len + 100);

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        assert_eq!(reopened.log_end_offset(), 1);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), frame_len);
    }

    /// Build a compacted closed segment 0 whose base_offset batch (0) was dropped
    /// and whose remaining batches (offsets 1, 3, 5, 7) have offset gaps both
    /// before and inside the unindexed tail `[tail_pos..file_len]`.
    fn build_compacted_closed_segment(dir: &std::path::Path) -> (LogConfig, u64) {
        let payload = vec![b'x'; 100];
        let sample = encode_simple_batch(
            &[(Some(b"keep-1"), Some(payload.as_slice()))],
            1000,
            Compression::None,
        )
        .unwrap();
        let cfg = LogConfig {
            cleanup_policy: CleanupPolicy::Compact,
            // Index every other surviving batch (offsets 1 and 5), leaving
            // offsets 3 and 7 unindexed so the tail `[5, 7]` contains a gap.
            index_interval_bytes: sample.len() as u64 + 1,
            ..Default::default()
        };
        let log = PartitionLog::open(dir, cfg.clone()).unwrap();
        let old_ts = now_epoch_ms() - 10_000;
        let keys: [&[u8]; 8] = [
            b"dup", b"keep-1", b"dup", b"keep-2", b"dup", b"keep-3", b"dup", b"keep-4",
        ];
        for (i, key) in keys.iter().enumerate() {
            let batch = encode_simple_batch(
                &[(Some(*key), Some(payload.as_slice()))],
                old_ts + i as i64,
                Compression::None,
            )
            .unwrap();
            log.append_client_batches(&batch, 1, true).unwrap();
        }
        log.force_roll_segment().unwrap();
        // Supersede every "dup" record from segment 0 in the active segment.
        let active_batch = encode_simple_batch(
            &[(Some(b"dup"), Some(payload.as_slice()))],
            now_epoch_ms(),
            Compression::None,
        )
        .unwrap();
        log.append_client_batches(&active_batch, 1, true).unwrap();

        let stats = log.run_maintenance().unwrap();
        assert_eq!(stats.segments_compacted, 1);
        assert_eq!(stats.records_removed_by_compaction, 4);
        // Cleaner's post-swap Segment::open must accept and keep the checkpoint.
        assert!(segment_recovery_path(dir, 0).exists());
        assert_eq!(
            std::fs::metadata(segment_index_path(dir, 0)).unwrap().len(),
            2 * crate::index::OFFSET_INDEX_ENTRY_SIZE as u64
        );

        log.flush().unwrap();
        let closed_len = std::fs::metadata(segment_log_path(dir, 0)).unwrap().len();
        drop(log);
        (cfg, closed_len)
    }

    #[test]
    fn compacted_segment_reopen_skips_body_scan() {
        let tmp = TempDir::new().unwrap();
        let (cfg, closed_len) = build_compacted_closed_segment(tmp.path());
        let closed_path = segment_log_path(tmp.path(), 0);

        // Corrupt a byte inside the first surviving batch's body (offset 1,
        // before tail_pos at offset 5). Checkpoint fast recovery must validate
        // the gapped tail `[5, 7]` without scanning batch 1's body or dropping
        // the `.recovery` checkpoint.
        flip_byte(&closed_path, 100);

        let reopened = PartitionLog::open(tmp.path(), cfg).unwrap();
        assert_eq!(reopened.log_end_offset(), 9);
        assert_eq!(std::fs::metadata(&closed_path).unwrap().len(), closed_len);
        assert!(segment_recovery_path(tmp.path(), 0).exists());

        let tail = reopened
            .read(5, 1024 * 1024, IsolationLevel::ReadUncommitted, false, true)
            .unwrap();
        let sets = RecordBatchDecoder::decode_all(&mut tail.records.clone()).unwrap();
        let offsets: Vec<i64> = sets
            .into_iter()
            .flat_map(|s| s.records)
            .map(|r| r.offset)
            .collect();
        assert_eq!(offsets, vec![5, 7, 8]);
    }

    #[test]
    fn compacted_segment_without_checkpoint_reopen_skips_body_scan() {
        let tmp = TempDir::new().unwrap();
        let (cfg, closed_len) = build_compacted_closed_segment(tmp.path());
        let closed_path = segment_log_path(tmp.path(), 0);

        // Drop `.recovery` to force the closed-segment header-walk path over
        // the dropped base_offset batch and non-contiguous offsets.
        std::fs::remove_file(segment_recovery_path(tmp.path(), 0)).unwrap();
        flip_byte(&closed_path, 100);

        let reopened = PartitionLog::open(tmp.path(), cfg).unwrap();
        assert_eq!(reopened.log_end_offset(), 9);
        assert_eq!(std::fs::metadata(&closed_path).unwrap().len(), closed_len);

        let tail = reopened
            .read(5, 1024 * 1024, IsolationLevel::ReadUncommitted, false, true)
            .unwrap();
        let sets = RecordBatchDecoder::decode_all(&mut tail.records.clone()).unwrap();
        let offsets: Vec<i64> = sets
            .into_iter()
            .flat_map(|s| s.records)
            .map(|r| r.offset)
            .collect();
        assert_eq!(offsets, vec![5, 7, 8]);
    }

    #[test]
    fn compacted_segment_tail_corruption_is_still_truncated() {
        let tmp = TempDir::new().unwrap();
        let (cfg, closed_len) = build_compacted_closed_segment(tmp.path());
        let closed_path = segment_log_path(tmp.path(), 0);
        let frame_len = closed_len / 4;
        assert_eq!(frame_len * 4, closed_len);

        // Corrupt the last batch in the gapped tail: fast recovery must reject
        // the tail, drop `.recovery`, and truncate the corrupt batch.
        flip_byte(&closed_path, closed_len - 1);

        let reopened = PartitionLog::open(tmp.path(), cfg).unwrap();
        assert_eq!(reopened.log_end_offset(), 9);
        assert_eq!(
            std::fs::metadata(&closed_path).unwrap().len(),
            frame_len * 3
        );
        assert!(!segment_recovery_path(tmp.path(), 0).exists());
    }

    #[test]
    fn empty_segment_flush_does_not_write_recovery_checkpoint() {
        let tmp = TempDir::new().unwrap();
        let cfg = LogConfig {
            cleanup_policy: CleanupPolicy::Compact,
            ..Default::default()
        };
        let log = PartitionLog::open(tmp.path(), cfg.clone()).unwrap();
        log.flush().unwrap();
        assert!(!segment_recovery_path(tmp.path(), 0).exists());

        // Write a single key to segment 0, roll to an empty active segment 1,
        // and flush: segment 0 gets a checkpoint, empty segment 1 does not.
        let old_ts = now_epoch_ms() - 10_000;
        let b0 =
            encode_simple_batch(&[(Some(b"k"), Some(b"v0"))], old_ts, Compression::None).unwrap();
        log.append_client_batches(&b0, 1, true).unwrap();
        log.force_roll_segment().unwrap();
        log.flush().unwrap();
        assert!(segment_recovery_path(tmp.path(), 0).exists());
        assert!(!segment_recovery_path(tmp.path(), 1).exists());

        // Supersede segment 0 completely so compaction empties it and removes
        // its stale `.recovery` sidecar.
        let b1 = encode_simple_batch(
            &[(Some(b"k"), Some(b"v1"))],
            now_epoch_ms(),
            Compression::None,
        )
        .unwrap();
        log.append_client_batches(&b1, 1, true).unwrap();
        let stats = log.run_maintenance().unwrap();
        assert_eq!(stats.segments_compacted, 1);
        assert_eq!(
            std::fs::metadata(segment_log_path(tmp.path(), 0))
                .unwrap()
                .len(),
            0
        );
        assert!(!segment_recovery_path(tmp.path(), 0).exists());

        drop(log);
        let reopened = PartitionLog::open(tmp.path(), cfg).unwrap();
        assert_eq!(reopened.log_end_offset(), 2);
    }

    #[test]
    fn producer_state_recovers_after_unsnapshotted_restart() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        // Append two idempotent batches under leader epochs 1 and 2, flush to create a snapshot.
        let b0 = make_idempotent_batch(101, 1, 0, false, &[(b"k0", Some(b"v0"))], 1000);
        let r0 = log.append_client_batches(&b0, 1, true).unwrap();
        assert_eq!(r0.base_offset, 0);
        log.flush().unwrap();

        // Append two more batches (one normal idempotent, one transactional + aborted) WITHOUT
        // calling flush(), then delete producer-state.json to simulate a full un-snapshotted crash.
        let b1 = make_idempotent_batch(
            101,
            1,
            1,
            false,
            &[(b"k1", Some(b"v1")), (b"k2", Some(b"v2"))],
            1001,
        );
        let r1 = log.append_client_batches(&b1, 2, true).unwrap();
        assert_eq!(r1.base_offset, 1);

        let txn_b = make_idempotent_batch(202, 0, 0, true, &[(b"tk", Some(b"tv"))], 1002);
        let r_txn = log.append_client_batches(&txn_b, 2, true).unwrap();
        assert_eq!(r_txn.base_offset, 3);
        let abort_off = log.append_control_batch(2, 202, 0, false, 7, true).unwrap();
        assert_eq!(abort_off, 4);

        // Also leave an un-snapshotted batch AFTER the last persisted snapshot.
        let b2 = make_idempotent_batch(101, 1, 3, false, &[(b"k3", Some(b"v3"))], 1003);
        let r2 = log.append_client_batches(&b2, 3, true).unwrap();
        assert_eq!(r2.base_offset, 5);
        drop(log);

        // Case 1: Reopen with partial snapshot (snapshot at offset 5, tail at offset 5..6).
        let reopened_partial = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();
        // Duplicate of un-snapshotted batch b2 must be deduplicated cleanly.
        let dup_b2 = reopened_partial
            .append_client_batches(&b2, 3, true)
            .unwrap();
        assert!(dup_b2.duplicate);
        assert_eq!(dup_b2.base_offset, 5);
        // Stale epoch must be fenced.
        let stale = make_idempotent_batch(101, 0, 0, false, &[(b"s", Some(b"v"))], 1004);
        assert!(matches!(
            reopened_partial.append_client_batches(&stale, 3, true),
            Err(StorageError::InvalidProducerEpoch { .. })
        ));
        // Leader epoch 3 must be recovered from log tail.
        assert_eq!(reopened_partial.offset_for_leader_epoch(2), (2, 5));
        assert_eq!(reopened_partial.offset_for_leader_epoch(3), (3, 6));
        drop(reopened_partial);

        // Case 2: Delete producer-state.json completely and reopen -> full header replay rebuilds
        // producer sequences, epochs, aborted transactions, coordinator epoch, and leader epochs.
        std::fs::remove_file(tmp.path().join("producer-state.json")).unwrap();
        let reopened_full = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();
        let dup_b2 = reopened_full.append_client_batches(&b2, 3, true).unwrap();
        assert!(dup_b2.duplicate);
        assert_eq!(dup_b2.base_offset, 5);
        let dup_b1 = reopened_full.append_client_batches(&b1, 3, true).unwrap();
        assert!(dup_b1.duplicate);
        assert_eq!(dup_b1.base_offset, 1);
        assert_eq!(reopened_full.offset_for_leader_epoch(1), (1, 1));
        assert_eq!(reopened_full.offset_for_leader_epoch(2), (2, 5));
        assert_eq!(reopened_full.offset_for_leader_epoch(3), (3, 6));

        let read_rc = reopened_full
            .read(0, 1024 * 1024, IsolationLevel::ReadCommitted, false, true)
            .unwrap();
        assert_eq!(read_rc.aborted_transactions.len(), 1);
        assert_eq!(read_rc.aborted_transactions[0].producer_id, 202);
        assert_eq!(read_rc.aborted_transactions[0].first_offset, 3);
        let p202 = reopened_full
            .describe_producers()
            .into_iter()
            .find(|p| p.producer_id == 202)
            .unwrap();
        assert_eq!(p202.coordinator_epoch, 7);
    }

    #[test]
    fn group_commit_vectored_append_preserves_idempotency_errors_and_rolls() {
        let tmp = TempDir::new().unwrap();
        let cfg = LogConfig {
            segment_bytes: 220, // Force segment roll mid-group.
            ..LogConfig::default()
        };
        let log = PartitionLog::open(tmp.path(), cfg).unwrap();

        let mut b0 =
            make_idempotent_batch(55, 0, 0, false, &[(b"k0", Some(b"val-0"))], 1000).to_vec();
        let mut b1 =
            make_idempotent_batch(55, 0, 1, false, &[(b"k1", Some(b"val-1"))], 1001).to_vec();
        let mut b1_dup =
            make_idempotent_batch(55, 0, 1, false, &[(b"k1", Some(b"val-1"))], 1001).to_vec();
        let mut b_corrupt =
            make_idempotent_batch(55, 0, 2, false, &[(b"kc", Some(b"bad"))], 1002).to_vec();
        *b_corrupt.last_mut().unwrap() ^= 0xFF;
        let mut b_gap =
            make_idempotent_batch(55, 0, 9, false, &[(b"kg", Some(b"gap"))], 1003).to_vec();
        let mut b2 =
            make_idempotent_batch(55, 0, 2, false, &[(b"k2", Some(b"val-2"))], 1004).to_vec();
        let mut b3 =
            make_idempotent_batch(55, 0, 3, false, &[(b"k3", Some(b"val-3"))], 1005).to_vec();
        let mut b4 =
            make_idempotent_batch(55, 0, 4, false, &[(b"k4", Some(b"val-4"))], 1006).to_vec();

        let mut items: Vec<&mut [u8]> = vec![
            &mut b0,
            &mut b1,
            &mut b1_dup,
            &mut b_corrupt,
            &mut b_gap,
            &mut b2,
            &mut b3,
            &mut b4,
        ];
        let mut results = Vec::new();
        log.append_client_batches_group_mut(&mut items, 1, true, &mut results);
        assert_eq!(results.len(), 8);

        let r0 = results[0].as_ref().unwrap();
        assert_eq!((r0.base_offset, r0.duplicate), (0, false));
        let r1 = results[1].as_ref().unwrap();
        assert_eq!((r1.base_offset, r1.duplicate), (1, false));
        let r1d = results[2].as_ref().unwrap();
        assert_eq!((r1d.base_offset, r1d.duplicate), (1, true));
        assert!(matches!(results[3], Err(StorageError::CorruptMessage(_))));
        assert!(matches!(
            results[4],
            Err(StorageError::OutOfOrderSequenceNumber {
                expected: 2,
                actual: 9
            })
        ));
        let r2 = results[5].as_ref().unwrap();
        assert_eq!((r2.base_offset, r2.duplicate), (2, false));
        let r3 = results[6].as_ref().unwrap();
        assert_eq!((r3.base_offset, r3.duplicate), (3, false));
        let r4 = results[7].as_ref().unwrap();
        assert_eq!((r4.base_offset, r4.duplicate), (4, false));

        assert!(log.segment_count() >= 2, "expected segment roll mid-group");
        assert_eq!(log.log_end_offset(), 5);
        assert_eq!(log.high_watermark(), 5);

        let read = log
            .read(0, 1024 * 1024, IsolationLevel::ReadUncommitted, false, true)
            .unwrap();
        let mut cur = read.records;
        let decoded = RecordBatchDecoder::decode_all(&mut cur).unwrap();
        let values: Vec<&[u8]> = decoded
            .iter()
            .flat_map(|b| b.records.iter().filter_map(|r| r.value.as_deref()))
            .collect();
        assert_eq!(
            values,
            vec![
                b"val-0".as_slice(),
                b"val-1".as_slice(),
                b"val-2".as_slice(),
                b"val-3".as_slice(),
                b"val-4".as_slice(),
            ]
        );
    }

    #[test]
    fn unclean_reopen_rebuilds_partial_buffered_indexes() {
        let tmp = TempDir::new().unwrap();
        let cfg = LogConfig {
            index_interval_bytes: 1,
            ..LogConfig::default()
        };
        let log = PartitionLog::open(tmp.path(), cfg.clone()).unwrap();
        for i in 0..10i64 {
            let b = encode_simple_batch(
                &[(Some(format!("k{i}").as_bytes()), Some(b"payload"))],
                1000 + i * 10,
                Compression::None,
            )
            .unwrap();
            log.append_client_batches(&b, 1, true).unwrap();
        }
        drop(log);

        // Simulate SIGKILL leaving non-empty but truncated .index/.timeindex files behind .log.
        let idx_path = tmp.path().join("00000000000000000000.index");
        let tidx_path = tmp.path().join("00000000000000000000.timeindex");
        let full_idx_len = std::fs::metadata(&idx_path).unwrap().len();
        let full_tidx_len = std::fs::metadata(&tidx_path).unwrap().len();
        assert_eq!(full_idx_len, 10 * index::OFFSET_INDEX_ENTRY_SIZE as u64);
        assert_eq!(full_tidx_len, 10 * index::TIME_INDEX_ENTRY_SIZE as u64);

        std::fs::OpenOptions::new()
            .write(true)
            .open(&idx_path)
            .unwrap()
            .set_len(index::OFFSET_INDEX_ENTRY_SIZE as u64)
            .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&tidx_path)
            .unwrap()
            .set_len(index::TIME_INDEX_ENTRY_SIZE as u64)
            .unwrap();

        let reopened = PartitionLog::open(tmp.path(), cfg).unwrap();
        assert_eq!(reopened.log_end_offset(), 10);
        assert_eq!(
            std::fs::metadata(&idx_path).unwrap().len(),
            full_idx_len,
            "offset index must be rebuilt to cover all valid batches"
        );
        assert_eq!(
            std::fs::metadata(&tidx_path).unwrap().len(),
            full_tidx_len,
            "time index must be rebuilt to cover all valid batches"
        );
        let (off, ts, _) = reopened
            .list_offsets(1050, IsolationLevel::ReadUncommitted)
            .unwrap();
        assert_eq!((off, ts), (5, 1050));
    }

    #[test]
    fn group_commit_no_sequence_does_not_bypass_idempotent_validation() {
        use kafka_protocol::records::NO_SEQUENCE;

        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        // Seed existing idempotent producer P=77 epoch=0 with sequences 0 and 1.
        let b0 = make_idempotent_batch(77, 0, 0, false, &[(b"k0", Some(b"v0"))], 1000);
        let b1 = make_idempotent_batch(77, 0, 1, false, &[(b"k1", Some(b"v1"))], 1001);
        assert_eq!(
            log.append_client_batches(&b0, 1, true).unwrap().base_offset,
            0
        );
        assert_eq!(
            log.append_client_batches(&b1, 1, true).unwrap().base_offset,
            1
        );

        // Case 1: pipelined [NO_SEQUENCE, seq=0] while seq=0 is still in the 5-batch dedup window.
        // The second batch must be detected as a duplicate of offset 0, never appended as fresh.
        let mut no_seq_1 =
            make_idempotent_batch(77, 0, NO_SEQUENCE, false, &[(b"kn1", Some(b"vn1"))], 1002)
                .to_vec();
        assert_eq!(
            parse_batch_v2_header(&no_seq_1, true)
                .unwrap()
                .base_sequence,
            NO_SEQUENCE
        );
        let mut dup_seq_0 =
            make_idempotent_batch(77, 0, 0, false, &[(b"k0", Some(b"v0"))], 1003).to_vec();
        let mut items: Vec<&mut [u8]> = vec![&mut no_seq_1, &mut dup_seq_0];
        let mut results = Vec::new();
        log.append_client_batches_group_mut(&mut items, 1, true, &mut results);
        assert_eq!(results.len(), 2);
        let r_noseq = results[0].as_ref().unwrap();
        assert_eq!((r_noseq.base_offset, r_noseq.duplicate), (2, false));
        let r_dup = results[1].as_ref().unwrap();
        assert_eq!(
            (r_dup.base_offset, r_dup.duplicate),
            (0, true),
            "seq=0 after NO_SEQUENCE must hit duplicate detection"
        );
        assert_eq!(log.log_end_offset(), 3);

        // Advance sequences 2..=5 so seq=0 falls out of the 5-batch dedup window.
        for seq in 2..=5 {
            let b =
                make_idempotent_batch(77, 0, seq, false, &[(b"k", Some(b"v"))], 1010 + seq as i64);
            log.append_client_batches(&b, 1, true).unwrap();
        }
        assert_eq!(log.log_end_offset(), 7);

        // Case 2: pipelined [NO_SEQUENCE, seq=0] outside the 5-batch window must fail with
        // OutOfOrderSequenceNumber instead of bypassing validate_append.
        let mut no_seq_2 =
            make_idempotent_batch(77, 0, NO_SEQUENCE, false, &[(b"kn2", Some(b"vn2"))], 1020)
                .to_vec();
        let mut ooo_seq_0 =
            make_idempotent_batch(77, 0, 0, false, &[(b"ko", Some(b"vo"))], 1021).to_vec();
        let mut items2: Vec<&mut [u8]> = vec![&mut no_seq_2, &mut ooo_seq_0];
        let mut results2 = Vec::new();
        log.append_client_batches_group_mut(&mut items2, 1, true, &mut results2);
        assert_eq!(results2.len(), 2);
        let r_noseq2 = results2[0].as_ref().unwrap();
        assert_eq!((r_noseq2.base_offset, r_noseq2.duplicate), (7, false));
        assert!(matches!(
            results2[1],
            Err(StorageError::OutOfOrderSequenceNumber {
                expected: 6,
                actual: 0
            })
        ));
        assert_eq!(log.log_end_offset(), 8);
    }

    #[test]
    fn group_commit_negative_base_sequence_does_not_bypass_validation() {
        use kafka_protocol::records::NO_SEQUENCE;

        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        // Case 1: fresh producer receiving pipelined [base_sequence=-2, seq=0] rejects -2
        // without corrupting subsequent seq=0 validation.
        let mut neg_fresh =
            make_idempotent_batch(88, 0, -2, false, &[(b"kn0", Some(b"vn0"))], 1000).to_vec();
        assert_eq!(
            parse_batch_v2_header(&neg_fresh, true)
                .unwrap()
                .base_sequence,
            -2
        );
        let mut seq0 =
            make_idempotent_batch(88, 0, 0, false, &[(b"k0", Some(b"v0"))], 1001).to_vec();
        let mut items: Vec<&mut [u8]> = vec![&mut neg_fresh, &mut seq0];
        let mut results = Vec::new();
        log.append_client_batches_group_mut(&mut items, 1, true, &mut results);
        assert_eq!(results.len(), 2);
        assert!(matches!(
            results[0],
            Err(StorageError::OutOfOrderSequenceNumber {
                expected: 0,
                actual: -2
            })
        ));
        let r0 = results[1].as_ref().unwrap();
        assert_eq!((r0.base_offset, r0.duplicate), (0, false));
        assert_eq!(log.log_end_offset(), 1);

        // Case 2: pipelined [seq=1, base_sequence=-2, seq=2] flushes pending seq=1, rejects -2,
        // and accepts seq=2.
        let mut seq1 =
            make_idempotent_batch(88, 0, 1, false, &[(b"k1", Some(b"v1"))], 1002).to_vec();
        let mut neg_mid =
            make_idempotent_batch(88, 0, -2, false, &[(b"kn1", Some(b"vn1"))], 1003).to_vec();
        let mut seq2 =
            make_idempotent_batch(88, 0, 2, false, &[(b"k2", Some(b"v2"))], 1004).to_vec();
        let mut items2: Vec<&mut [u8]> = vec![&mut seq1, &mut neg_mid, &mut seq2];
        let mut results2 = Vec::new();
        log.append_client_batches_group_mut(&mut items2, 1, true, &mut results2);
        assert_eq!(results2.len(), 3);
        assert_eq!(results2[0].as_ref().unwrap().base_offset, 1);
        assert!(matches!(
            results2[1],
            Err(StorageError::OutOfOrderSequenceNumber {
                expected: 2,
                actual: -2
            })
        ));
        assert_eq!(results2[2].as_ref().unwrap().base_offset, 2);
        assert_eq!(log.log_end_offset(), 3);

        // Case 3: pipelined [NO_SEQUENCE, base_sequence=-2, seq=3] on an existing idempotent
        // producer rejects -2 via committed state and accepts seq=3.
        let mut no_seq =
            make_idempotent_batch(88, 0, NO_SEQUENCE, false, &[(b"kns", Some(b"vns"))], 1005)
                .to_vec();
        let mut neg_after_noseq =
            make_idempotent_batch(88, 0, -2, false, &[(b"kn2", Some(b"vn2"))], 1006).to_vec();
        let mut seq3 =
            make_idempotent_batch(88, 0, 3, false, &[(b"k3", Some(b"v3"))], 1007).to_vec();
        let mut items3: Vec<&mut [u8]> = vec![&mut no_seq, &mut neg_after_noseq, &mut seq3];
        let mut results3 = Vec::new();
        log.append_client_batches_group_mut(&mut items3, 1, true, &mut results3);
        assert_eq!(results3.len(), 3);
        assert_eq!(results3[0].as_ref().unwrap().base_offset, 3);
        assert!(matches!(
            results3[1],
            Err(StorageError::OutOfOrderSequenceNumber {
                expected: 3,
                actual: -2
            })
        ));
        assert_eq!(results3[2].as_ref().unwrap().base_offset, 4);
        assert_eq!(log.log_end_offset(), 5);
    }

    #[test]
    fn force_roll_segment_flushes_closing_indexes() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log, 4, 1000);
        log.force_roll_segment().unwrap();

        // Closing segment's buffered .index and .timeindex must be flushed before drop/flush().
        let idx_len = std::fs::metadata(segment_index_path(tmp.path(), 0))
            .unwrap()
            .len();
        let tidx_len = std::fs::metadata(tmp.path().join("00000000000000000000.timeindex"))
            .unwrap()
            .len();
        assert_eq!(idx_len, 4 * index::OFFSET_INDEX_ENTRY_SIZE as u64);
        assert_eq!(tidx_len, 4 * index::TIME_INDEX_ENTRY_SIZE as u64);
    }

    fn write_bytes_at(path: &std::path::Path, offset: u64, bytes: &[u8]) {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .unwrap();
        f.seek(SeekFrom::Start(offset)).unwrap();
        f.write_all(bytes).unwrap();
    }

    #[test]
    fn full_scan_truncates_non_monotonic_and_below_base_offsets() {
        // Case 1: Batch 0 base_offset (outside CRC32C) corrupted below segment base_offset.
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log, 1, 1000);
        drop(log);

        let log_path = segment_log_path(tmp.path(), 0);
        write_bytes_at(&log_path, 0, &(-10i64).to_be_bytes());

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        assert_eq!(reopened.log_start_offset(), 0);
        assert_eq!(reopened.log_end_offset(), 0);
        assert_eq!(std::fs::metadata(&log_path).unwrap().len(), 0);
        reopened.set_high_watermark(0);

        // Case 2: Batch 1 base_offset regressed below previous batch's next_offset.
        let tmp2 = TempDir::new().unwrap();
        let log2 = PartitionLog::open(tmp2.path(), dense_index_config()).unwrap();
        let frame_len = append_indexed_batches(&log2, 3, 1000) as u64;
        drop(log2);

        let log_path2 = segment_log_path(tmp2.path(), 0);
        write_bytes_at(&log_path2, frame_len, &0i64.to_be_bytes());

        let reopened2 = PartitionLog::open(tmp2.path(), dense_index_config()).unwrap();
        assert_eq!(reopened2.log_end_offset(), 1);
        assert_eq!(std::fs::metadata(&log_path2).unwrap().len(), frame_len);
    }

    #[test]
    fn closed_segment_truncates_batch_overlapping_successor_base_offset() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        let frame_len = append_indexed_batches(&log, 3, 1000) as u64;
        log.force_roll_segment().unwrap();
        append_indexed_batches(&log, 3, 2000);
        drop(log);

        let _ = std::fs::remove_file(segment_recovery_path(tmp.path(), 0));
        // Corrupt batch 1's base_offset in closed segment 0 to 100 (> successor base_offset 3).
        let seg0_path = segment_log_path(tmp.path(), 0);
        write_bytes_at(&seg0_path, frame_len, &100i64.to_be_bytes());

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        assert_eq!(reopened.log_end_offset(), 6);
        assert_eq!(std::fs::metadata(&seg0_path).unwrap().len(), frame_len);

        // Reads across both segments must remain strictly monotonic and readable.
        for off in [0, 3, 4, 5] {
            let res = reopened
                .read(
                    off,
                    1024 * 1024,
                    IsolationLevel::ReadUncommitted,
                    false,
                    true,
                )
                .unwrap();
            assert!(!res.records.is_empty(), "offset {off} must be readable");
        }
    }

    #[test]
    fn corrupt_offset_index_triggers_rebuild_on_checkpointed_and_closed_segments() {
        // Case 1: Checkpointed active segment with corrupted middle index position (mid-batch and past EOF).
        for bad_pos in [205u32, 999_999u32] {
            let tmp = TempDir::new().unwrap();
            let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
            append_indexed_batches(&log, 6, 1000);
            log.flush().unwrap();
            drop(log);

            write_bytes_at(
                &segment_index_path(tmp.path(), 0),
                20,
                &bad_pos.to_be_bytes(),
            );

            let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
            for off in 0..6 {
                let r = reopened
                    .read(
                        off,
                        1024 * 1024,
                        IsolationLevel::ReadUncommitted,
                        false,
                        true,
                    )
                    .unwrap();
                let mut cur = r.records;
                let sets = RecordBatchDecoder::decode_all(&mut cur).unwrap();
                assert_eq!(sets[0].records[0].offset, off);
            }
        }

        // Case 2: Closed segment without `.recovery` and corrupted middle `.index` entry.
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log, 6, 1000);
        log.force_roll_segment().unwrap();
        append_indexed_batches(&log, 2, 2000);
        drop(log);

        std::fs::remove_file(segment_recovery_path(tmp.path(), 0)).unwrap();
        write_bytes_at(
            &segment_index_path(tmp.path(), 0),
            20,
            &205u32.to_be_bytes(),
        );

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        for off in 0..8 {
            let r = reopened
                .read(
                    off,
                    1024 * 1024,
                    IsolationLevel::ReadUncommitted,
                    false,
                    true,
                )
                .unwrap();
            let mut cur = r.records;
            let sets = RecordBatchDecoder::decode_all(&mut cur).unwrap();
            assert_eq!(sets[0].records[0].offset, off);
        }
    }

    #[test]
    fn corrupt_or_torn_timeindex_triggers_rebuild_on_checkpointed_and_closed_segments() {
        // Case 1: Corrupted `.timeindex` on checkpointed segment.
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log, 5, 1000);
        log.flush().unwrap();
        drop(log);

        let tidx_path = tmp.path().join("00000000000000000000.timeindex");
        write_bytes_at(&tidx_path, 8, &4u32.to_be_bytes());

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        assert_eq!(
            reopened
                .list_offsets(1000, IsolationLevel::ReadUncommitted)
                .unwrap()
                .0,
            0
        );

        // Case 2: Torn `.index` and `.timeindex` on closed segment without `.recovery`.
        let tmp2 = TempDir::new().unwrap();
        let log2 = PartitionLog::open(tmp2.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log2, 5, 1000);
        log2.force_roll_segment().unwrap();
        append_indexed_batches(&log2, 2, 2000);
        drop(log2);

        let idx2 = segment_index_path(tmp2.path(), 0);
        let tidx2 = tmp2.path().join("00000000000000000000.timeindex");
        let _ = std::fs::remove_file(segment_recovery_path(tmp2.path(), 0));
        std::fs::OpenOptions::new()
            .write(true)
            .open(&idx2)
            .unwrap()
            .set_len(13)
            .unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&tidx2)
            .unwrap()
            .set_len(7)
            .unwrap();

        let reopened2 = PartitionLog::open(tmp2.path(), dense_index_config()).unwrap();
        assert_eq!(
            std::fs::metadata(&idx2).unwrap().len(),
            5 * index::OFFSET_INDEX_ENTRY_SIZE as u64
        );
        assert_eq!(
            std::fs::metadata(&tidx2).unwrap().len(),
            5 * index::TIME_INDEX_ENTRY_SIZE as u64
        );
        assert_eq!(
            reopened2
                .list_offsets(1002, IsolationLevel::ReadUncommitted)
                .unwrap()
                .0,
            2
        );
    }

    #[test]
    fn zero_byte_log_clears_stale_indexes_on_open() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        append_indexed_batches(&log, 5, 1000);
        log.flush().unwrap();
        drop(log);

        // Simulate crash leaving 0-byte `.log` alongside stale non-empty `.index`/`.timeindex`.
        std::fs::OpenOptions::new()
            .write(true)
            .open(segment_log_path(tmp.path(), 0))
            .unwrap()
            .set_len(0)
            .unwrap();

        let reopened = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        for (i, pad) in [90usize, 110, 100, 100, 100].into_iter().enumerate() {
            let val = vec![b'y'; pad];
            let batch = encode_simple_batch(
                &[(Some(b"k"), Some(val.as_slice()))],
                2000 + i as i64 * 10,
                Compression::None,
            )
            .unwrap();
            reopened.append_client_batches(&batch, 1, true).unwrap();
        }
        reopened.flush().unwrap();
        drop(reopened);

        let verified = PartitionLog::open(tmp.path(), dense_index_config()).unwrap();
        for off in 0..5 {
            let r = verified
                .read(
                    off,
                    1024 * 1024,
                    IsolationLevel::ReadUncommitted,
                    false,
                    true,
                )
                .unwrap();
            let mut cur = r.records;
            let sets = RecordBatchDecoder::decode_all(&mut cur).unwrap();
            assert_eq!(sets[0].records[0].offset, off);
        }
    }

    #[test]
    fn delete_records_persists_log_start_offset_and_read_committed_isolation_across_restart() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        // Aborted txn at offsets 0..=1, followed by live records at 2..=4.
        let txn_b = make_idempotent_batch(7, 0, 0, true, &[(b"kt", Some(b"aborted"))], 1000);
        log.append_client_batches(&txn_b, 1, true).unwrap();
        log.append_control_batch(1, 7, 0, false, 1, true).unwrap();
        for i in 0..3i64 {
            let b = encode_simple_batch(
                &[(Some(b"k"), Some(format!("live-{i}").as_bytes()))],
                2000 + i * 10,
                Compression::None,
            )
            .unwrap();
            log.append_client_batches(&b, 1, true).unwrap();
        }
        assert_eq!(log.delete_records_before(2).unwrap(), 2);
        drop(log);

        let reopened = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();
        assert_eq!(reopened.log_start_offset(), 2);
        assert_eq!(
            reopened
                .list_offsets(EARLIEST_TIMESTAMP, IsolationLevel::ReadCommitted)
                .unwrap()
                .0,
            2
        );
        assert!(matches!(
            reopened.read(0, 1024 * 1024, IsolationLevel::ReadCommitted, false, true),
            Err(StorageError::OffsetOutOfRange { earliest: 2, .. })
        ));
        // Timestamp lookup for an earlier timestamp must not return deleted offsets below log_start_offset.
        assert_eq!(
            reopened
                .list_offsets(1000, IsolationLevel::ReadCommitted)
                .unwrap()
                .0,
            2
        );
    }

    #[test]
    fn truncate_below_log_start_offset_clamps_start_without_panicking() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();
        append_indexed_batches(&log, 6, 1000);
        assert_eq!(log.delete_records_before(4).unwrap(), 4);

        log.truncate_to(2).unwrap();
        assert_eq!(log.log_end_offset(), 2);
        assert_eq!(log.log_start_offset(), 2);
        log.set_high_watermark(2);
        assert_eq!(log.high_watermark(), 2);
    }

    #[test]
    fn truncate_mid_batch_preserves_surviving_batch_producer_state() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        let multi = make_idempotent_batch(
            42,
            0,
            0,
            false,
            &[
                (b"k0", Some(b"v0")),
                (b"k1", Some(b"v1")),
                (b"k2", Some(b"v2")),
            ],
            1000,
        );
        let r0 = log.append_client_batches(&multi, 1, true).unwrap();
        assert_eq!((r0.base_offset, r0.last_offset), (0, 2));

        // Truncating at offset 1 keeps the straddling batch [0..=2], so producer state must retain it too.
        log.truncate_to(1).unwrap();
        assert_eq!(log.log_end_offset(), 3);

        let dup = log.append_client_batches(&multi, 1, true).unwrap();
        assert!(dup.duplicate);
        assert_eq!((dup.base_offset, dup.last_offset), (0, 2));
        assert_eq!(log.log_end_offset(), 3);

        drop(log);
        let reopened = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();
        let dup_after = reopened.append_client_batches(&multi, 1, true).unwrap();
        assert!(dup_after.duplicate);
        assert_eq!(reopened.log_end_offset(), 3);
    }

    #[test]
    fn multi_batch_produce_validates_consecutive_and_rejects_intra_request_duplicates() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        // Seed existing producer 42 at seq=0.
        let b0 = make_idempotent_batch(42, 0, 0, false, &[(b"k0", Some(b"v0"))], 1000);
        log.append_client_batches(&b0, 1, true).unwrap();

        // Valid consecutive multi-batch payload [seq=1, seq=2] must succeed.
        let b1 = make_idempotent_batch(42, 0, 1, false, &[(b"k1", Some(b"v1"))], 1001);
        let b2 = make_idempotent_batch(42, 0, 2, false, &[(b"k2", Some(b"v2"))], 1002);
        let mut combined = [b1.as_ref(), b2.as_ref()].concat();
        let res = log
            .append_client_batches_mut(&mut combined, 1, true)
            .unwrap();
        assert!(!res.duplicate);
        assert_eq!(
            (res.base_offset, res.last_offset, res.record_count),
            (1, 2, 2)
        );
        assert_eq!(log.log_end_offset(), 3);

        // Retrying the exact multi-batch payload [seq=1, seq=2] returns duplicate without growing log.
        let mut combined_dup = [b1.as_ref(), b2.as_ref()].concat();
        let dup = log
            .append_client_batches_mut(&mut combined_dup, 1, true)
            .unwrap();
        assert!(dup.duplicate);
        assert_eq!((dup.base_offset, dup.last_offset), (1, 2));
        assert_eq!(log.log_end_offset(), 3);

        // Fresh producer sending intra-request duplicate [seq=0, seq=0] must be rejected atomically.
        let f0 = make_idempotent_batch(99, 0, 0, false, &[(b"f0", Some(b"v0"))], 1003);
        let mut fresh_dup = [f0.as_ref(), f0.as_ref()].concat();
        let err = log
            .append_client_batches_mut(&mut fresh_dup, 1, true)
            .unwrap_err();
        assert!(matches!(
            err,
            StorageError::OutOfOrderSequenceNumber {
                expected: 1,
                actual: 0
            }
        ));
        assert_eq!(log.log_end_offset(), 3);

        // Mixed committed-duplicate + fresh [seq=2, seq=3] must not silently drop seq=3.
        let b3 = make_idempotent_batch(42, 0, 3, false, &[(b"k3", Some(b"v3"))], 1004);
        let mut mixed = [b2.as_ref(), b3.as_ref()].concat();
        assert!(matches!(
            log.append_client_batches_mut(&mut mixed, 1, true),
            Err(StorageError::OutOfOrderSequenceNumber { .. })
        ));
        assert_eq!(log.log_end_offset(), 3);

        // Group-commit vectored path applies the same multi-batch validation rules.
        let b4 = make_idempotent_batch(42, 0, 4, false, &[(b"k4", Some(b"v4"))], 1005);
        let mut gc_ok_buf = [b3.as_ref(), b4.as_ref()].concat();
        let mut gc_ok_items: Vec<&mut [u8]> = vec![&mut gc_ok_buf];
        let mut gc_res = Vec::new();
        log.append_client_batches_group_mut(&mut gc_ok_items, 1, true, &mut gc_res);
        assert_eq!(gc_res.len(), 1);
        let ok = gc_res[0].as_ref().unwrap();
        assert!(!ok.duplicate);
        assert_eq!((ok.base_offset, ok.last_offset, ok.record_count), (3, 4, 2));
        assert_eq!(log.log_end_offset(), 5);

        let f1 = make_idempotent_batch(100, 0, 0, false, &[(b"g0", Some(b"v0"))], 1006);
        let mut gc_dup_buf = [f1.as_ref(), f1.as_ref()].concat();
        let mut gc_dup_items: Vec<&mut [u8]> = vec![&mut gc_dup_buf];
        let mut gc_dup_res = Vec::new();
        log.append_client_batches_group_mut(&mut gc_dup_items, 1, true, &mut gc_dup_res);
        assert!(matches!(
            gc_dup_res[0],
            Err(StorageError::OutOfOrderSequenceNumber {
                expected: 1,
                actual: 0
            })
        ));
        assert_eq!(log.log_end_offset(), 5);
    }

    #[test]
    fn compaction_mid_swap_stale_checkpoint_or_index_recovers() {
        let tmp = TempDir::new().unwrap();
        let cfg = LogConfig {
            cleanup_policy: CleanupPolicy::Compact,
            delete_retention_ms: 0,
            index_interval_bytes: 1,
            ..LogConfig::default()
        };
        let log = PartitionLog::open(tmp.path(), cfg.clone()).unwrap();
        for i in 0..6i64 {
            let val = format!("val-{i}-{}", "x".repeat(64));
            let b = encode_simple_batch(
                &[(Some(b"same-key"), Some(val.as_bytes()))],
                1000 + i * 10,
                Compression::None,
            )
            .unwrap();
            log.append_client_batches(&b, 1, true).unwrap();
        }
        log.force_roll_segment().unwrap();
        let tail =
            encode_simple_batch(&[(Some(b"tail"), Some(b"v"))], 2000, Compression::None).unwrap();
        log.append_client_batches(&tail, 1, true).unwrap();
        log.flush().unwrap();

        // Snapshot the pre-compaction `.index` and `.recovery` so we can simulate a crash
        // right after swapping `.log` during compaction.
        let idx_path = segment_index_path(tmp.path(), 0);
        let rcp_path = segment_recovery_path(tmp.path(), 0);
        let pre_compact_idx = std::fs::read(&idx_path).unwrap();
        let pre_compact_rcp = std::fs::read(&rcp_path).unwrap();

        let stats = log.run_maintenance().unwrap();
        assert_eq!(stats.segments_compacted, 1);
        drop(log);

        // Simulate crash mid-swap: compacted `.log` is on disk, paired with stale pre-compaction `.index`
        // (and no `.recovery`, because cleaner removes `.recovery` before swapping `.log`).
        let _ = std::fs::remove_file(&rcp_path);
        std::fs::write(&idx_path, &pre_compact_idx).unwrap();
        let reopened = PartitionLog::open(tmp.path(), cfg.clone()).unwrap();
        let r = reopened
            .read(5, 1024 * 1024, IsolationLevel::ReadUncommitted, false, true)
            .unwrap();
        let mut cur = r.records;
        let sets = RecordBatchDecoder::decode_all(&mut cur).unwrap();
        assert_eq!(sets[0].records[0].offset, 5);
        drop(reopened);

        // Even if an old `.recovery` survived alongside the compacted `.log`, its length/CRC mismatch
        // must invalidate fast checkpoint recovery and rebuild consistent indexes.
        std::fs::write(&rcp_path, &pre_compact_rcp).unwrap();
        std::fs::write(&idx_path, &pre_compact_idx).unwrap();
        let reopened2 = PartitionLog::open(tmp.path(), cfg).unwrap();
        let r2 = reopened2
            .read(5, 1024 * 1024, IsolationLevel::ReadUncommitted, false, true)
            .unwrap();
        let mut cur2 = r2.records;
        let sets2 = RecordBatchDecoder::decode_all(&mut cur2).unwrap();
        assert_eq!(sets2[0].records[0].offset, 5);
    }

    #[test]
    fn legacy_producer_state_without_snapshot_offset_replays_unsnapshotted_tail() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        let b0 = make_idempotent_batch(77, 0, 0, false, &[(b"k0", Some(b"v0"))], 1000);
        log.append_client_batches(&b0, 1, true).unwrap();
        log.flush().unwrap();
        drop(log);

        // Strip `snapshot_offset` to simulate a legacy snapshot file.
        let ps_path = tmp.path().join("producer-state.json");
        let mut obj: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&ps_path).unwrap()).unwrap();
        obj.as_object_mut().unwrap().remove("snapshot_offset");
        std::fs::write(&ps_path, serde_json::to_vec(&obj).unwrap()).unwrap();

        // Append seq=1 without flushing (simulating crash before next snapshot).
        let log2 = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();
        let b1 = make_idempotent_batch(77, 0, 1, false, &[(b"k1", Some(b"v1"))], 1001);
        assert_eq!(
            log2.append_client_batches(&b1, 1, true)
                .unwrap()
                .base_offset,
            1
        );
        drop(log2);

        // Reopen must replay seq=1 from the tail and deduplicate a retry.
        let log3 = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();
        let retry = log3.append_client_batches(&b1, 1, true).unwrap();
        assert!(retry.duplicate);
        assert_eq!(retry.base_offset, 1);
        assert_eq!(log3.log_end_offset(), 2);
    }

    #[test]
    fn multi_batch_mixed_non_idempotent_and_malformed_duplicate_sequences_rejected() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        // Commit pid=42 seq=0 (offset 0), interleave pid=99 seq=0 (offset 1), then pid=42 seq=1..=2 (offsets 2..=3).
        let p42_s0 = make_idempotent_batch(42, 0, 0, false, &[(b"a0", Some(b"v0"))], 1000);
        let p99_s0 = make_idempotent_batch(99, 0, 0, false, &[(b"b0", Some(b"v0"))], 1001);
        let p42_s1 = make_idempotent_batch(42, 0, 1, false, &[(b"a1", Some(b"v1"))], 1002);
        let p42_s2 = make_idempotent_batch(42, 0, 2, false, &[(b"a2", Some(b"v2"))], 1003);
        let non_idem =
            encode_simple_batch(&[(Some(b"ni"), Some(b"v"))], 1004, Compression::None).unwrap();

        assert_eq!(
            log.append_client_batches(&p42_s0, 1, true)
                .unwrap()
                .base_offset,
            0
        );
        assert_eq!(
            log.append_client_batches(&p99_s0, 1, true)
                .unwrap()
                .base_offset,
            1
        );
        assert_eq!(
            log.append_client_batches(&p42_s1, 1, true)
                .unwrap()
                .base_offset,
            2
        );
        assert_eq!(
            log.append_client_batches(&p42_s2, 1, true)
                .unwrap()
                .base_offset,
            3
        );
        assert_eq!(log.log_end_offset(), 4);

        // 1. Mixed [non_idempotent, committed-dup] and [committed-dup, non_idempotent] must be rejected
        //    atomically without silently appending the duplicate batch to the WAL.
        let mut ni_then_dup = [non_idem.as_ref(), p42_s0.as_ref()].concat();
        assert!(matches!(
            log.append_client_batches_mut(&mut ni_then_dup, 1, true),
            Err(StorageError::OutOfOrderSequenceNumber {
                expected: 3,
                actual: 0
            })
        ));
        assert!(matches!(
            log.append_client_batches(&[non_idem.as_ref(), p42_s0.as_ref()].concat(), 1, true),
            Err(StorageError::OutOfOrderSequenceNumber {
                expected: 3,
                actual: 0
            })
        ));
        assert_eq!(log.log_end_offset(), 4);

        let mut dup_then_ni = [p42_s0.as_ref(), non_idem.as_ref()].concat();
        assert!(matches!(
            log.append_client_batches_mut(&mut dup_then_ni, 1, true),
            Err(StorageError::OutOfOrderSequenceNumber { .. })
        ));
        assert!(matches!(
            log.append_client_batches(&[p42_s0.as_ref(), non_idem.as_ref()].concat(), 1, true),
            Err(StorageError::OutOfOrderSequenceNumber { .. })
        ));
        assert_eq!(log.log_end_offset(), 4);

        // 2. Malformed committed-duplicate payloads ([seq=0, seq=0], [seq=1, seq=0], [seq=0, seq=2])
        //    must be rejected instead of returning duplicate=true.
        for (mut payload, expected, actual) in [
            ([p42_s0.as_ref(), p42_s0.as_ref()].concat(), 1, 0),
            ([p42_s1.as_ref(), p42_s0.as_ref()].concat(), 2, 0),
            ([p42_s0.as_ref(), p42_s2.as_ref()].concat(), 1, 2),
        ] {
            let err = log
                .append_client_batches_mut(&mut payload, 1, true)
                .unwrap_err();
            assert!(
                matches!(
                    err,
                    StorageError::OutOfOrderSequenceNumber {
                        expected: e,
                        actual: a
                    } if e == expected && a == actual
                ),
                "unexpected error {err:?} for expected={expected}, actual={actual}"
            );
        }
        assert_eq!(log.log_end_offset(), 4);

        // 3. Valid consecutive duplicate retry across interleaved offsets returns exact accumulated record_count.
        let mut valid_interleaved_dup = [p42_s0.as_ref(), p42_s1.as_ref()].concat();
        let dup = log
            .append_client_batches_mut(&mut valid_interleaved_dup, 1, true)
            .unwrap();
        assert!(dup.duplicate);
        assert_eq!(
            (dup.base_offset, dup.last_offset, dup.record_count),
            (0, 2, 2)
        );
        assert_eq!(log.log_end_offset(), 4);
    }

    #[test]
    fn list_offsets_respects_log_start_and_visible_end_bounds() {
        let tmp = TempDir::new().unwrap();
        let log = PartitionLog::open(tmp.path(), LogConfig::default()).unwrap();

        // Append a 3-record batch [0..=2] with timestamp 1000, advance HW only to 1 (mid-batch).
        let multi = encode_simple_batch(
            &[
                (Some(b"k0"), Some(b"v0")),
                (Some(b"k1"), Some(b"v1")),
                (Some(b"k2"), Some(b"v2")),
            ],
            1000,
            Compression::None,
        )
        .unwrap();
        log.append_client_batches(&multi, 1, false).unwrap();
        log.set_high_watermark(1);
        assert_eq!(log.delete_records_before(1).unwrap(), 1);

        // Now log_start_offset == visible_end == 1; timestamp lookup must not return offset >= visible_end.
        assert_eq!(
            log.list_offsets(1000, IsolationLevel::ReadUncommitted)
                .unwrap(),
            (-1, -1, -1)
        );
        // MAX_TIMESTAMP must not return an offset below log_start_offset (max_timestamp_offset == 0 < 1).
        assert_eq!(
            log.list_offsets(MAX_TIMESTAMP, IsolationLevel::ReadUncommitted)
                .unwrap()
                .0,
            -1
        );
    }
}
