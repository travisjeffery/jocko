use crate::batch::parse_batch_v2_header;
use crate::config::LogConfig;
use crate::error::{Result, StorageError};
use crate::segment::{
    INDEX_SUFFIX, LOG_SUFFIX, RECOVERY_SUFFIX, Segment, TIMEINDEX_SUFFIX, segment_stem, sync_dir,
};
use bytes::{Bytes, BytesMut};
use kafka_protocol::records::{
    Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions,
};
use std::collections::HashMap;
#[cfg(unix)]
use std::ffi::CString;
use std::fs;
#[cfg(unix)]
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

/// Result of a retention / compaction pass over a partition's segments.
#[derive(Debug, Default, Clone, Copy)]
pub struct CleanupStats {
    pub segments_deleted: usize,
    pub bytes_freed: u64,
    pub segments_compacted: usize,
    pub records_removed_by_compaction: usize,
}

/// Query filesystem disk usage percentage `(used / total) * 100.0` for Jocko's smart
/// disk-percentage retention policy (`retention.disk.percent`).
///
/// Returns `None` when the usage cannot be determined, so disk-percentage
/// retention is skipped on such a filesystem or platform.
#[cfg(unix)]
pub fn disk_usage_percent(path: &Path) -> Option<f64> {
    let c_path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) };
    if rc != 0 || stat.f_blocks == 0 {
        return None;
    }
    let total = stat.f_blocks as f64;
    let avail = stat.f_bavail as f64;
    let used = (total - avail).max(0.0);
    Some((used / total) * 100.0)
}

/// Query filesystem disk usage percentage `(used / total) * 100.0` for Jocko's smart
/// disk-percentage retention policy (`retention.disk.percent`).
///
/// Returns `None` when the usage cannot be determined, so disk-percentage
/// retention is skipped on such a filesystem or platform.
#[cfg(windows)]
pub fn disk_usage_percent(path: &Path) -> Option<f64> {
    use std::os::windows::ffi::OsStrExt;

    // `GetDiskFreeSpaceExW` from kernel32 reports the bytes available to the
    // caller and the total bytes for the volume holding `path`, which mirrors
    // the `f_bavail` and `f_blocks` figures used on Unix.
    unsafe extern "system" {
        fn GetDiskFreeSpaceExW(
            lp_directory_name: *const u16,
            lp_free_bytes_available_to_caller: *mut u64,
            lp_total_number_of_bytes: *mut u64,
            lp_total_number_of_free_bytes: *mut u64,
        ) -> i32;
    }

    let wide: Vec<u16> = path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let mut free_bytes_available: u64 = 0;
    let mut total_bytes: u64 = 0;
    let mut total_free_bytes: u64 = 0;
    let ok = unsafe {
        GetDiskFreeSpaceExW(
            wide.as_ptr(),
            &mut free_bytes_available,
            &mut total_bytes,
            &mut total_free_bytes,
        )
    };
    if ok == 0 || total_bytes == 0 {
        return None;
    }
    let total = total_bytes as f64;
    let avail = free_bytes_available as f64;
    let used = (total - avail).max(0.0);
    Some((used / total) * 100.0)
}

/// Query filesystem disk usage percentage `(used / total) * 100.0` for Jocko's smart
/// disk-percentage retention policy (`retention.disk.percent`).
///
/// Returns `None` when the usage cannot be determined, so disk-percentage
/// retention is skipped on such a filesystem or platform.
#[cfg(not(any(unix, windows)))]
pub fn disk_usage_percent(_path: &Path) -> Option<f64> {
    None
}

/// Delete closed (non-active) segments violating `retention.ms`, `retention.bytes`,
/// or `retention.disk.percent`.
///
/// The active (last) segment is always preserved, matching Apache Kafka semantics.
pub fn run_delete_retention(
    dir: &Path,
    segments: &mut Vec<Segment>,
    config: &LogConfig,
    now_ms: i64,
) -> Result<CleanupStats> {
    let mut stats = CleanupStats::default();
    if !config.cleanup_policy.deletes() || segments.len() <= 1 {
        return Ok(stats);
    }

    // 1. Time-based retention (`retention.ms >= 0`)
    if config.retention_ms >= 0 {
        let cutoff_ms = now_ms.saturating_sub(config.retention_ms);
        while segments.len() > 1 {
            let seg = &segments[0];
            let seg_ts = if seg.max_timestamp >= 0 {
                seg.max_timestamp
            } else {
                seg.created_ms
            };
            if seg_ts < cutoff_ms {
                let removed = segments.remove(0);
                stats.segments_deleted += 1;
                stats.bytes_freed += removed.size_bytes;
                removed.delete_files()?;
            } else {
                break;
            }
        }
    }

    // 2. Size-based retention (`retention.bytes >= 0`)
    if config.retention_bytes >= 0 {
        let max_bytes = config.retention_bytes as u64;
        let mut total_bytes: u64 = segments.iter().map(|s| s.size_bytes).sum();
        while segments.len() > 1 && total_bytes > max_bytes {
            let removed = segments.remove(0);
            total_bytes = total_bytes.saturating_sub(removed.size_bytes);
            stats.segments_deleted += 1;
            stats.bytes_freed += removed.size_bytes;
            removed.delete_files()?;
        }
    }

    // 3. Smart disk-percentage retention (`retention.disk.percent`)
    if let Some(max_pct) = config.retention_disk_percent {
        while segments.len() > 1 {
            match disk_usage_percent(dir) {
                Some(pct) if pct > max_pct => {
                    let removed = segments.remove(0);
                    stats.segments_deleted += 1;
                    stats.bytes_freed += removed.size_bytes;
                    removed.delete_files()?;
                }
                _ => break,
            }
        }
    }

    Ok(stats)
}

/// Compact closed (non-active) segments by retaining only the latest offset for each key,
/// removing superseded records and expired tombstones (past `delete.retention.ms`),
/// and respecting `min.compaction.lag.ms`.
///
/// Control batches (transaction COMMIT/ABORT markers) and keyless records are preserved.
pub fn run_log_compaction(
    dir: &Path,
    segments: &mut [Segment],
    config: &LogConfig,
    now_ms: i64,
) -> Result<CleanupStats> {
    let mut stats = CleanupStats::default();
    if !config.cleanup_policy.compacts() || segments.len() <= 1 {
        return Ok(stats);
    }

    // Closed segments are everything except the active (last) segment.
    let closed_count = segments.len() - 1;
    let compaction_cutoff_ts = now_ms.saturating_sub(config.min_compaction_lag_ms);
    let tombstone_cutoff_ts = now_ms.saturating_sub(config.delete_retention_ms);

    // Phase 1: Scan ALL segments (including active) to build key -> latest_offset map.
    let mut latest_by_key: HashMap<Bytes, i64> = HashMap::new();
    for seg in segments.iter() {
        for raw_batch in seg.scan_all_batches()? {
            if raw_batch.meta.is_control_batch() {
                continue;
            }
            let mut cursor = Bytes::from(raw_batch.bytes);
            let decoded = RecordBatchDecoder::decode(&mut cursor)
                .map_err(|e| StorageError::CorruptMessage(format!("compaction decode: {e}")))?;
            for rec in decoded.records {
                if let Some(key) = rec.key {
                    latest_by_key
                        .entry(key)
                        .and_modify(|off| {
                            if rec.offset > *off {
                                *off = rec.offset;
                            }
                        })
                        .or_insert(rec.offset);
                }
            }
        }
    }

    // Phase 2: Rewrite each closed segment atomically into a `.cleaned` temp dir/prefix, then swap.
    for seg in segments.iter_mut().take(closed_count) {
        let batches = seg.scan_all_batches()?;
        if batches.is_empty() {
            continue;
        }

        let mut removed_in_seg = 0usize;
        let mut rewritten_frames: Vec<(Vec<u8>, crate::batch::BatchMeta)> = Vec::new();
        let mut modified = false;

        for raw_batch in batches {
            if raw_batch.meta.is_control_batch()
                || (raw_batch.meta.max_timestamp >= 0
                    && raw_batch.meta.max_timestamp > compaction_cutoff_ts)
            {
                rewritten_frames.push((raw_batch.bytes, raw_batch.meta));
                continue;
            }

            let compression = raw_batch.meta.compression()?;
            let mut cursor = Bytes::from(raw_batch.bytes.clone());
            let decoded = RecordBatchDecoder::decode(&mut cursor)
                .map_err(|e| StorageError::CorruptMessage(format!("compaction decode: {e}")))?;
            let orig_count = decoded.records.len();

            let kept: Vec<Record> = decoded
                .records
                .into_iter()
                .filter(|rec| match &rec.key {
                    None => true, // Keyless records are preserved
                    Some(k) => {
                        let is_latest = latest_by_key
                            .get(k)
                            .map(|&latest| rec.offset >= latest)
                            .unwrap_or(true);
                        if !is_latest {
                            return false;
                        }
                        // Drop expired tombstones (`value == None`) past delete.retention.ms.
                        if rec.value.is_none()
                            && rec.timestamp >= 0
                            && rec.timestamp < tombstone_cutoff_ts
                        {
                            return false;
                        }
                        true
                    }
                })
                .collect();

            if kept.len() == orig_count {
                rewritten_frames.push((raw_batch.bytes, raw_batch.meta));
                continue;
            }

            modified = true;
            removed_in_seg += orig_count - kept.len();
            if kept.is_empty() {
                continue;
            }

            let mut out_buf = BytesMut::new();
            RecordBatchEncoder::encode(
                &mut out_buf,
                kept.iter(),
                &RecordEncodeOptions {
                    version: 2,
                    compression,
                },
            )
            .map_err(|e| StorageError::InvalidRecord(format!("compaction encode: {e}")))?;
            let frame = out_buf.to_vec();
            let meta = parse_batch_v2_header(&frame, false)?;
            rewritten_frames.push((frame, meta));
        }

        if !modified {
            continue;
        }

        // Atomically write cleaned segment files into a temporary subdir, then swap in place.
        let clean_dir = dir.join(".clean-tmp");
        if clean_dir.exists() {
            let _ = fs::remove_dir_all(&clean_dir);
        }
        fs::create_dir_all(&clean_dir)?;

        let old_size = seg.size_bytes;
        let base_offset = seg.base_offset;
        let created_ms = seg.created_ms;
        let mut cleaned = Segment::open(
            &clean_dir,
            base_offset,
            config.index_interval_bytes,
            created_ms,
        )?;
        for (frame, meta) in rewritten_frames {
            cleaned.append(&frame, &meta)?;
        }
        cleaned.flush()?;
        drop(cleaned);

        let stem = segment_stem(base_offset);
        // Drop the old checkpoint first so a crash mid-swap can never leave a stale `.recovery`
        // vouching for a mismatched `.log`/`.index`/`.timeindex` set.
        let dst_recovery = dir.join(format!("{stem}{RECOVERY_SUFFIX}"));
        match fs::remove_file(&dst_recovery) {
            Ok(()) => sync_dir(dir)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e.into()),
        }
        for suffix in [LOG_SUFFIX, INDEX_SUFFIX, TIMEINDEX_SUFFIX] {
            let src = clean_dir.join(format!("{stem}{suffix}"));
            let dst = dir.join(format!("{stem}{suffix}"));
            if src.exists() {
                fs::rename(&src, &dst)?;
            }
        }
        sync_dir(dir)?;
        let src_recovery = clean_dir.join(format!("{stem}{RECOVERY_SUFFIX}"));
        if src_recovery.exists() {
            fs::rename(&src_recovery, &dst_recovery)?;
            sync_dir(dir)?;
        }
        let _ = fs::remove_dir_all(&clean_dir);

        let reopened = Segment::open(dir, base_offset, config.index_interval_bytes, created_ms)?;
        let new_size = reopened.size_bytes;
        *seg = reopened;

        stats.segments_compacted += 1;
        stats.records_removed_by_compaction += removed_in_seg;
        stats.bytes_freed += old_size.saturating_sub(new_size);
    }

    Ok(stats)
}

#[cfg(test)]
mod tests {
    use super::disk_usage_percent;
    use tempfile::TempDir;

    #[cfg(any(unix, windows))]
    #[test]
    fn disk_usage_percent_for_existing_dir_is_in_range() {
        let tmp = TempDir::new().unwrap();
        let pct = disk_usage_percent(tmp.path()).expect("usage for an existing directory");
        assert!((0.0..=100.0).contains(&pct), "usage out of range: {pct}");
    }

    #[cfg(any(unix, windows))]
    #[test]
    fn disk_usage_percent_for_missing_path_is_none() {
        let tmp = TempDir::new().unwrap();
        let missing = tmp.path().join("no-such-directory");
        assert_eq!(disk_usage_percent(&missing), None);
    }

    #[cfg(not(any(unix, windows)))]
    #[test]
    fn disk_usage_percent_is_none_on_unsupported_platforms() {
        let tmp = TempDir::new().unwrap();
        assert_eq!(disk_usage_percent(tmp.path()), None);
    }
}
