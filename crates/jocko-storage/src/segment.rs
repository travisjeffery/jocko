use crate::batch::{BATCH_PREFIX_SIZE, BatchMeta, RECORD_BATCH_HEADER_SIZE, parse_batch_v2_header};
use crate::error::{Result, StorageError};
use crate::index::{OffsetIndex, TimeIndex};
use bytes::{Bytes, BytesMut};
use crc32c::crc32c;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

pub const LOG_SUFFIX: &str = ".log";
pub const INDEX_SUFFIX: &str = ".index";
pub const TIMEINDEX_SUFFIX: &str = ".timeindex";
pub const RECOVERY_SUFFIX: &str = ".recovery";

/// Magic header of a `.recovery` checkpoint sidecar (version 1).
const RECOVERY_MAGIC: &[u8; 8] = b"JSGRCP01";
/// Fixed checkpoint size: magic, seven 8-byte fields, then a CRC32C of all preceding bytes.
const RECOVERY_LEN: usize = 8 + 7 * 8 + 4;

/// Segment state captured at the last successful [`Segment::flush`].
///
/// The checkpoint is written only after the log and both indexes are synced, so a
/// checkpoint whose recorded sizes still match the files on disk proves the segment
/// reached that state cleanly and its body does not need a full CRC rescan on reopen.
#[derive(Debug, Clone, Copy)]
struct RecoveryCheckpoint {
    size_bytes: u64,
    next_offset: i64,
    max_timestamp: i64,
    max_timestamp_offset: i64,
    bytes_since_last_index: u64,
    index_bytes: u64,
    timeindex_bytes: u64,
}

/// Segment state recovered without scanning batch bodies.
#[derive(Debug, Clone, Copy)]
struct FastRecovery {
    next_offset: i64,
    max_timestamp: i64,
    max_timestamp_offset: i64,
    bytes_since_last_index: u64,
    from_checkpoint: bool,
}

fn read_checkpoint(path: &Path) -> Option<RecoveryCheckpoint> {
    let raw = fs::read(path).ok()?;
    if raw.len() != RECOVERY_LEN || &raw[..8] != RECOVERY_MAGIC {
        return None;
    }
    let stored_crc = u32::from_be_bytes(raw[RECOVERY_LEN - 4..].try_into().ok()?);
    if crc32c(&raw[..RECOVERY_LEN - 4]) != stored_crc {
        return None;
    }
    let field = |idx: usize| -> Option<[u8; 8]> { raw[8 + idx * 8..16 + idx * 8].try_into().ok() };
    Some(RecoveryCheckpoint {
        size_bytes: u64::from_be_bytes(field(0)?),
        next_offset: i64::from_be_bytes(field(1)?),
        max_timestamp: i64::from_be_bytes(field(2)?),
        max_timestamp_offset: i64::from_be_bytes(field(3)?),
        bytes_since_last_index: u64::from_be_bytes(field(4)?),
        index_bytes: u64::from_be_bytes(field(5)?),
        timeindex_bytes: u64::from_be_bytes(field(6)?),
    })
}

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
    recovery_path: PathBuf,
    has_checkpoint: bool,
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
        let recovery_path = dir.join(format!("{stem}{RECOVERY_SUFFIX}"));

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
        let mut has_checkpoint = false;

        if file_len == 0 {
            let _ = fs::remove_file(&recovery_path);
        } else if let Some(fast) = Self::try_fast_recovery(
            dir,
            base_offset,
            &mut file,
            file_len,
            &offset_index,
            &time_index,
            &recovery_path,
        )? {
            // Clean checkpoint or closed segment: batch bodies before the last
            // indexed position were not read. The tail was still CRC-validated.
            next_offset = fast.next_offset;
            max_timestamp = fast.max_timestamp;
            max_timestamp_offset = fast.max_timestamp_offset;
            bytes_since_last_index = fast.bytes_since_last_index;
            valid_pos = file_len;
            has_checkpoint = fast.from_checkpoint;
            if !has_checkpoint {
                // Drop any stale checkpoint so later appends can never
                // coincidentally match the state it vouches for.
                let _ = fs::remove_file(&recovery_path);
            }
            file.seek(SeekFrom::End(0))?;
        } else {
            // Full scan: validate every frame and rebuild indexes if empty/stale or after crash.
            let _ = fs::remove_file(&recovery_path);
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
            recovery_path,
            has_checkpoint,
            file,
            offset_index,
            time_index,
        })
    }

    /// Whether a segment with a higher base offset exists in `dir`, which makes
    /// this segment closed (no longer appended to except after truncation).
    fn has_successor(dir: &Path, base_offset: i64) -> bool {
        let Ok(entries) = fs::read_dir(dir) else {
            return false;
        };
        entries.flatten().any(|entry| {
            let name = entry.file_name();
            let Some(name) = name.to_str() else {
                return false;
            };
            name.strip_suffix(LOG_SUFFIX)
                .and_then(|stem| stem.parse::<i64>().ok())
                .is_some_and(|other| other > base_offset)
        })
    }

    /// CRC-validate the batches in `file[tail_pos..file_len]` and confirm they form
    /// a contiguous chain ending exactly at `expected_next_offset`.
    fn validate_tail(
        file: &mut File,
        tail_pos: u64,
        file_len: u64,
        expected_next_offset: i64,
    ) -> Result<bool> {
        if tail_pos >= file_len {
            return Ok(false);
        }
        let mut raw = Vec::with_capacity((file_len - tail_pos) as usize);
        file.seek(SeekFrom::Start(tail_pos))?;
        file.read_to_end(&mut raw)?;
        let mut pos = 0usize;
        let mut expected_base: Option<i64> = None;
        while pos + BATCH_PREFIX_SIZE <= raw.len() {
            let slice = &raw[pos..];
            let batch_len = i32::from_be_bytes([slice[8], slice[9], slice[10], slice[11]]);
            if batch_len < 0 {
                return Ok(false);
            }
            let total_len = BATCH_PREFIX_SIZE + batch_len as usize;
            if pos + total_len > raw.len() {
                return Ok(false);
            }
            match parse_batch_v2_header(&slice[..total_len], true) {
                Ok(meta) => {
                    if expected_base.is_some_and(|base| meta.base_offset != base) {
                        return Ok(false);
                    }
                    expected_base = Some(meta.next_offset());
                    pos += total_len;
                }
                Err(_) => return Ok(false),
            }
        }
        Ok(pos == raw.len() && expected_base == Some(expected_next_offset))
    }

    /// Recover segment state without reading batch bodies, or return `None` to
    /// fall back to a full scan. Fast recovery needs a populated offset index and
    /// either a checkpoint matching the files exactly (clean shutdown or flush),
    /// or a successor segment (this segment is closed). The region from the last
    /// indexed position to EOF is always CRC-validated, so a torn or corrupt
    /// tail still falls back to the full scan, which truncates it.
    #[allow(clippy::too_many_arguments)]
    fn try_fast_recovery(
        dir: &Path,
        base_offset: i64,
        file: &mut File,
        file_len: u64,
        offset_index: &OffsetIndex,
        time_index: &TimeIndex,
        recovery_path: &Path,
    ) -> Result<Option<FastRecovery>> {
        if offset_index.is_empty() {
            return Ok(None);
        }

        if let Some(cp) = read_checkpoint(recovery_path) {
            let index_bytes = fs::metadata(offset_index.path())
                .map(|m| m.len())
                .unwrap_or(0);
            let timeindex_bytes = fs::metadata(time_index.path())
                .map(|m| m.len())
                .unwrap_or(0);
            if cp.size_bytes == file_len
                && cp.next_offset > base_offset
                && cp.index_bytes == index_bytes
                && cp.timeindex_bytes == timeindex_bytes
            {
                let tail_pos = offset_index.lookup(cp.next_offset - 1);
                if Self::validate_tail(file, tail_pos, file_len, cp.next_offset)? {
                    return Ok(Some(FastRecovery {
                        next_offset: cp.next_offset,
                        max_timestamp: cp.max_timestamp,
                        max_timestamp_offset: cp.max_timestamp_offset,
                        bytes_since_last_index: cp.bytes_since_last_index,
                        from_checkpoint: true,
                    }));
                }
            }
            // A checkpoint that does not match means the segment changed after
            // the last flush, so an active segment must be fully scanned. A
            // closed segment may still use the header walk below.
            if !Self::has_successor(dir, base_offset) {
                return Ok(None);
            }
        } else if !Self::has_successor(dir, base_offset) {
            return Ok(None);
        }

        // Closed segment without a usable checkpoint: walk only the fixed-size
        // batch headers, seeking over bodies, then CRC-validate the tail.
        let mut header = [0u8; RECORD_BATCH_HEADER_SIZE];
        let mut pos = 0u64;
        let mut next_offset = base_offset;
        let mut max_timestamp = -1i64;
        let mut max_timestamp_offset = base_offset;
        let tail_pos = loop {
            if pos + RECORD_BATCH_HEADER_SIZE as u64 > file_len {
                return Ok(None);
            }
            file.seek(SeekFrom::Start(pos))?;
            file.read_exact(&mut header)?;
            let batch_base = i64::from_be_bytes(header[0..8].try_into().unwrap());
            let batch_len = i32::from_be_bytes(header[8..12].try_into().unwrap());
            let magic = header[16] as i8;
            let last_offset_delta = i32::from_be_bytes(header[23..27].try_into().unwrap());
            let batch_max_ts = i64::from_be_bytes(header[35..43].try_into().unwrap());
            if batch_base != next_offset
                || magic != 2
                || batch_len < (RECORD_BATCH_HEADER_SIZE - BATCH_PREFIX_SIZE) as i32
                || last_offset_delta < 0
            {
                return Ok(None);
            }
            let total_len = BATCH_PREFIX_SIZE as u64 + batch_len as u64;
            if pos + total_len > file_len {
                return Ok(None);
            }
            if batch_max_ts > max_timestamp {
                max_timestamp = batch_max_ts;
                max_timestamp_offset = batch_base + last_offset_delta as i64;
            }
            next_offset = batch_base + last_offset_delta as i64 + 1;
            pos += total_len;
            if pos == file_len {
                break offset_index.lookup(next_offset - 1);
            }
        };
        // The last indexed position must land on a batch boundary the header
        // walk actually visited, which `validate_tail` confirms by parsing the
        // chain from there to the expected next offset.
        if !Self::validate_tail(file, tail_pos, file_len, next_offset)? {
            return Ok(None);
        }
        Ok(Some(FastRecovery {
            next_offset,
            max_timestamp,
            max_timestamp_offset,
            bytes_since_last_index: file_len - tail_pos,
            from_checkpoint: false,
        }))
    }

    /// Remove the on-disk checkpoint once, when the segment first changes after
    /// it was written, so later data can never coincidentally match it.
    fn invalidate_checkpoint(&mut self) {
        if self.has_checkpoint {
            let _ = fs::remove_file(&self.recovery_path);
            self.has_checkpoint = false;
        }
    }

    fn write_checkpoint(&mut self) -> Result<()> {
        let cp = RecoveryCheckpoint {
            size_bytes: self.size_bytes,
            next_offset: self.next_offset,
            max_timestamp: self.max_timestamp,
            max_timestamp_offset: self.max_timestamp_offset,
            bytes_since_last_index: self.bytes_since_last_index,
            index_bytes: fs::metadata(self.offset_index.path())?.len(),
            timeindex_bytes: fs::metadata(self.time_index.path())?.len(),
        };
        let mut raw = Vec::with_capacity(RECOVERY_LEN);
        raw.extend_from_slice(RECOVERY_MAGIC);
        for value in [
            cp.size_bytes.to_be_bytes(),
            cp.next_offset.to_be_bytes(),
            cp.max_timestamp.to_be_bytes(),
            cp.max_timestamp_offset.to_be_bytes(),
            cp.bytes_since_last_index.to_be_bytes(),
            cp.index_bytes.to_be_bytes(),
            cp.timeindex_bytes.to_be_bytes(),
        ] {
            raw.extend_from_slice(&value);
        }
        let crc = crc32c(&raw);
        raw.extend_from_slice(&crc.to_be_bytes());

        let mut tmp_os = self.recovery_path.clone().into_os_string();
        tmp_os.push(".tmp");
        let tmp_path = PathBuf::from(tmp_os);
        {
            let mut tmp = File::create(&tmp_path)?;
            tmp.write_all(&raw)?;
            tmp.sync_data()?;
        }
        fs::rename(&tmp_path, &self.recovery_path)?;
        self.has_checkpoint = true;
        Ok(())
    }

    /// Append a validated, offset-patched RecordBatch v2 frame to this segment.
    pub fn append(&mut self, frame: &[u8], meta: &BatchMeta) -> Result<u64> {
        self.invalidate_checkpoint();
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
        self.invalidate_checkpoint();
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
        // Only after the log and indexes are durable may the checkpoint vouch
        // for this exact state on the next open.
        self.write_checkpoint()?;
        Ok(())
    }

    pub fn delete_files(&self) -> Result<()> {
        let _ = fs::remove_file(&self.log_path);
        let _ = fs::remove_file(self.offset_index.path());
        let _ = fs::remove_file(self.time_index.path());
        let _ = fs::remove_file(&self.recovery_path);
        Ok(())
    }

    pub fn log_path(&self) -> &Path {
        &self.log_path
    }
}
