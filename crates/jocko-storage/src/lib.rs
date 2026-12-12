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
    MAX_TIMESTAMP, PartitionLog, ReadResult, now_epoch_ms, partition_dir,
};
pub use config::{CleanupPolicy, CompressionConfig, LogConfig, TimestampTypeConfig};
pub use error::{Result, StorageError};
pub use producer_state::{AbortedTransaction, ActiveProducerInfo, EpochEntry};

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
}
