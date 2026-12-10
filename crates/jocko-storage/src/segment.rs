use crate::batch::{BATCH_PREFIX_SIZE, BatchMeta, parse_batch_v2_header};
use crate::error::{Result, StorageError};
use crate::index::{OffsetIndex, TimeIndex};
use bytes::{Bytes, BytesMut};
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const LOG_SUFFIX: &str = ".log";
pub const INDEX_SUFFIX: &str = ".index";
pub const TIMEINDEX_SUFFIX: &str = ".timeindex";

pub fn segment_stem(base_offset: i64) -> String {
    format!("{base_offset:020}")
}

/// A single Kafka-compatible log segment backed by `.log`, `.index`, and `.timeindex`.
#[derive(Debug)]
pub struct Segment {
    pub base_offset: i64,
    pub next_offset: i64,
    pub size_bytes: u64,
    pub created_ms: i64,
    pub max_timestamp: i64,
    pub max_timestamp_offset: i64,
    pub bytes_since_last_index: u64,
    index_interval_bytes: u64,
    log_path: PathBuf,
    file: File,
    offset_index: OffsetIndex,
    time_index: TimeIndex,
}

/// A scanned batch entry returned by segment iteration (used by compaction and recovery).
#[derive(Debug, Clone)]
pub struct RawBatchEntry {
    pub meta: BatchMeta,
    pub position: u64,
    pub bytes: Vec<u8>,
}

impl Segment {
    /// Open or create a segment at `dir/<base_offset:020>.{log,index,timeindex}` with crash recovery.
    pub fn open(
        dir: &Path,
        base_offset: i64,
        index_interval_bytes: u64,
        now_ms: i64,
    ) -> Result<Self> {
        let stem = segment_stem(base_offset);
        let log_path = dir.join(format!("{stem}{LOG_SUFFIX}"));
        let index_path = dir.join(format!("{stem}{INDEX_SUFFIX}"));
        let timeindex_path = dir.join(format!("{stem}{TIMEINDEX_SUFFIX}"));

        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&log_path)?;
        let mut offset_index = OffsetIndex::open(index_path, base_offset)?;
        let mut time_index = TimeIndex::open(timeindex_path, base_offset)?;

        let file_len = file.metadata()?.len();
        let mut next_offset = base_offset;
        let mut max_timestamp = -1i64;
        let mut max_timestamp_offset = base_offset;
        let mut valid_pos = 0u64;
        let mut bytes_since_last_index = 0u64;

        if file_len > 0 {
            // Validate frames on open and rebuild indexes cleanly if empty/stale or after crash.
            let mut raw = Vec::with_capacity(file_len as usize);
            file.seek(SeekFrom::Start(0))?;
            file.read_to_end(&mut raw)?;

            let rebuild_indexes = offset_index.is_empty();
            if rebuild_indexes {
                offset_index.clear()?;
                time_index.clear()?;
            }

            let mut pos = 0usize;
            while pos + BATCH_PREFIX_SIZE <= raw.len() {
                let slice = &raw[pos..];
                let batch_len = i32::from_be_bytes([slice[8], slice[9], slice[10], slice[11]]);
                if batch_len < 0 {
                    break;
                }
                let total_len = BATCH_PREFIX_SIZE + batch_len as usize;
                if pos + total_len > raw.len() {
                    // Truncated trailing frame from a crash — truncate log cleanly.
                    break;
                }
                match parse_batch_v2_header(&slice[..total_len], true) {
                    Ok(meta) => {
                        if rebuild_indexes
                            && (pos == 0 || bytes_since_last_index >= index_interval_bytes)
                        {
                            offset_index.append(meta.base_offset, pos as u64)?;
                            time_index.maybe_append(meta.max_timestamp, meta.last_offset())?;
                            bytes_since_last_index = 0;
                        }
                        if meta.max_timestamp > max_timestamp {
                            max_timestamp = meta.max_timestamp;
                            max_timestamp_offset = meta.last_offset();
                        }
                        next_offset = meta.next_offset();
                        pos += total_len;
                        bytes_since_last_index += total_len as u64;
                        valid_pos = pos as u64;
                    }
                    Err(e) => {
                        tracing::warn!(
                            "corrupt trailing batch in {:?} at byte {}: {e}; truncating",
                            log_path,
                            pos
                        );
                        break;
                    }
                }
            }

            if valid_pos < file_len {
                file.set_len(valid_pos)?;
                offset_index.truncate_after_offset(next_offset)?;
                time_index.truncate_after_offset(next_offset)?;
            }
            file.seek(SeekFrom::End(0))?;
        }

        Ok(Self {
            base_offset,
            next_offset,
            size_bytes: valid_pos,
            created_ms: now_ms,
            max_timestamp,
            max_timestamp_offset,
            bytes_since_last_index,
            index_interval_bytes: index_interval_bytes.max(1),
            log_path,
            file,
            offset_index,
            time_index,
        })
    }

    /// Append a validated, offset-patched RecordBatch v2 frame to this segment.
    pub fn append(&mut self, frame: &[u8], meta: &BatchMeta) -> Result<u64> {
        let position = self.size_bytes;
        self.file.seek(SeekFrom::End(0))?;
        self.file.write_all(frame)?;

        if position == 0 || self.bytes_since_last_index >= self.index_interval_bytes {
            self.offset_index.append(meta.base_offset, position)?;
            self.time_index
                .maybe_append(meta.max_timestamp, meta.last_offset())?;
            self.bytes_since_last_index = 0;
        }

        self.size_bytes += frame.len() as u64;
        self.bytes_since_last_index += frame.len() as u64;
        self.next_offset = meta.next_offset();
        if meta.max_timestamp > self.max_timestamp {
            self.max_timestamp = meta.max_timestamp;
            self.max_timestamp_offset = meta.last_offset();
        }
        Ok(position)
    }

    /// Read complete RecordBatch v2 frames starting at the first batch whose `last_offset >= fetch_offset`,
    /// stopping before any batch starting at or above `max_offset`, and respecting `max_bytes`.
    ///
    /// If `allow_single_oversize` is true (Kafka KIP-74 first non-empty partition rule),
    /// at least one complete batch is returned even if it exceeds `max_bytes`.
    pub fn read_batches(
        &self,
        fetch_offset: i64,
        max_offset: i64,
        max_bytes: usize,
        allow_single_oversize: bool,
    ) -> Result<Bytes> {
        if self.size_bytes == 0 || fetch_offset >= self.next_offset || fetch_offset >= max_offset {
            return Ok(Bytes::new());
        }

        let start_pos = self.offset_index.lookup(fetch_offset);
        let mut reader = File::open(&self.log_path)?;
        reader.seek(SeekFrom::Start(start_pos))?;

        let mut out = BytesMut::new();
        let mut pos = start_pos;
        let mut header_prefix = [0u8; BATCH_PREFIX_SIZE];

        while pos + BATCH_PREFIX_SIZE as u64 <= self.size_bytes {
            reader.read_exact(&mut header_prefix)?;
            let batch_base_offset =
                i64::from_be_bytes(header_prefix[0..8].try_into().unwrap_or([0; 8]));
            let batch_length =
                i32::from_be_bytes(header_prefix[8..12].try_into().unwrap_or([0; 4]));
            if batch_length < 0 {
                return Err(StorageError::CorruptMessage(format!(
                    "negative batch length {batch_length} at pos {pos}"
                )));
            }
            let total_len = BATCH_PREFIX_SIZE + batch_length as usize;

            // Stop if this batch begins at or past the visibility ceiling (HW or LSO).
            if batch_base_offset >= max_offset {
                break;
            }

            let mut frame = vec![0u8; total_len];
            frame[..BATCH_PREFIX_SIZE].copy_from_slice(&header_prefix);
            reader.read_exact(&mut frame[BATCH_PREFIX_SIZE..])?;
            pos += total_len as u64;

            let meta = parse_batch_v2_header(&frame, false)?;

            // Skip batches completely preceding fetch_offset.
            if meta.last_offset() < fetch_offset {
                continue;
            }

            // Do not expose a batch that straddles above max_offset.
            if meta.last_offset() >= max_offset {
                break;
            }

            if !out.is_empty() && out.len() + total_len > max_bytes {
                break;
            }
            if out.is_empty() && total_len > max_bytes && !allow_single_oversize {
                break;
            }

            out.extend_from_slice(&frame);
            if out.len() >= max_bytes {
                break;
            }
        }

        Ok(out.freeze())
    }

    /// Scan all batches in this segment (used by compaction and full inspection).
    pub fn scan_all_batches(&self) -> Result<Vec<RawBatchEntry>> {
        if self.size_bytes == 0 {
            return Ok(Vec::new());
        }
        let mut reader = File::open(&self.log_path)?;
        let mut raw = Vec::with_capacity(self.size_bytes as usize);
        reader.read_to_end(&mut raw)?;

        let mut entries = Vec::new();
        let mut pos = 0usize;
        while pos + BATCH_PREFIX_SIZE <= raw.len() {
            let slice = &raw[pos..];
            let batch_len = i32::from_be_bytes([slice[8], slice[9], slice[10], slice[11]]);
            if batch_len < 0 {
                break;
            }
            let total_len = BATCH_PREFIX_SIZE + batch_len as usize;
            if pos + total_len > raw.len() {
                break;
            }
            let meta = parse_batch_v2_header(&slice[..total_len], false)?;
            entries.push(RawBatchEntry {
                meta,
                position: pos as u64,
                bytes: slice[..total_len].to_vec(),
            });
            pos += total_len;
        }
        Ok(entries)
    }

    /// Find the first offset in this segment whose batch `max_timestamp >= target_ts`.
    /// Returns `Some((offset, timestamp, leader_epoch))`.
    pub fn find_offset_by_timestamp(
        &self,
        target_ts: i64,
        max_offset: i64,
    ) -> Result<Option<(i64, i64, i32)>> {
        if self.size_bytes == 0 || (self.max_timestamp >= 0 && self.max_timestamp < target_ts) {
            return Ok(None);
        }
        let floor_offset = self.time_index.lookup_floor_offset(target_ts);
        let start_pos = self.offset_index.lookup(floor_offset);
        let mut reader = File::open(&self.log_path)?;
        reader.seek(SeekFrom::Start(start_pos))?;

        let mut pos = start_pos;
        let mut prefix = [0u8; BATCH_PREFIX_SIZE];
        while pos + BATCH_PREFIX_SIZE as u64 <= self.size_bytes {
            reader.read_exact(&mut prefix)?;
            let batch_len = i32::from_be_bytes([prefix[8], prefix[9], prefix[10], prefix[11]]);
            if batch_len < 0 {
                break;
            }
            let total_len = BATCH_PREFIX_SIZE + batch_len as usize;
            let mut frame = vec![0u8; total_len];
            frame[..BATCH_PREFIX_SIZE].copy_from_slice(&prefix);
            reader.read_exact(&mut frame[BATCH_PREFIX_SIZE..])?;
            pos += total_len as u64;

            let meta = parse_batch_v2_header(&frame, false)?;
            if meta.base_offset >= max_offset {
                break;
            }
            if meta.max_timestamp >= target_ts {
                return Ok(Some((
                    meta.base_offset,
                    meta.base_timestamp.max(meta.max_timestamp),
                    meta.partition_leader_epoch,
                )));
            }
        }
        Ok(None)
    }

    /// Truncate all records at or above `target_offset` inside this segment.
    pub fn truncate_to(&mut self, target_offset: i64) -> Result<()> {
        if target_offset >= self.next_offset {
            return Ok(());
        }
        if target_offset <= self.base_offset {
            self.file.set_len(0)?;
            self.file.seek(SeekFrom::Start(0))?;
            self.offset_index.clear()?;
            self.time_index.clear()?;
            self.size_bytes = 0;
            self.next_offset = self.base_offset;
            self.max_timestamp = -1;
            self.max_timestamp_offset = self.base_offset;
            self.bytes_since_last_index = 0;
            return Ok(());
        }

        let entries = self.scan_all_batches()?;
        let mut keep_bytes = 0u64;
        let mut new_next = self.base_offset;
        let mut new_max_ts = -1i64;
        let mut new_max_ts_off = self.base_offset;
        for entry in entries {
            if entry.meta.base_offset >= target_offset {
                break;
            }
            keep_bytes = entry.position + entry.bytes.len() as u64;
            new_next = entry.meta.next_offset();
            if entry.meta.max_timestamp > new_max_ts {
                new_max_ts = entry.meta.max_timestamp;
                new_max_ts_off = entry.meta.last_offset();
            }
        }

        self.file.set_len(keep_bytes)?;
        self.file.seek(SeekFrom::End(0))?;
        self.offset_index.truncate_after_offset(new_next)?;
        self.time_index.truncate_after_offset(new_next)?;
        self.size_bytes = keep_bytes;
        self.next_offset = new_next;
        self.max_timestamp = new_max_ts;
        self.max_timestamp_offset = new_max_ts_off;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.file.sync_data()?;
        self.offset_index.flush()?;
        self.time_index.flush()?;
        Ok(())
    }

    pub fn delete_files(&self) -> Result<()> {
        let _ = fs::remove_file(&self.log_path);
        let _ = fs::remove_file(self.offset_index.path());
        let _ = fs::remove_file(self.time_index.path());
        Ok(())
    }

    pub fn log_path(&self) -> &Path {
        &self.log_path
    }
}
