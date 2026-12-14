use crate::batch::{
    BATCH_PREFIX_SIZE, BatchMeta, RECORD_BATCH_HEADER_SIZE, decode_control_marker_details,
    parse_batch_v2_header, parse_batch_v2_header_only,
};
use crate::error::{Result, StorageError};
use crate::index::{OffsetIndex, TimeIndex};
use bytes::Bytes;
use crc32c::crc32c;
use std::fs::{self, File, OpenOptions};
use std::io::{IoSlice, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const LOG_SUFFIX: &str = ".log";
pub const INDEX_SUFFIX: &str = ".index";
pub const TIMEINDEX_SUFFIX: &str = ".timeindex";
pub const RECOVERY_SUFFIX: &str = ".recovery";

/// Magic header of a `.recovery` checkpoint sidecar (version 2, includes index checksums).
const RECOVERY_MAGIC: &[u8; 8] = b"JSGRCP02";
/// Fixed checkpoint size: magic, seven 8-byte fields, two 4-byte index CRCs, then a CRC32C of all preceding bytes.
const RECOVERY_LEN: usize = 8 + 7 * 8 + 2 * 4 + 4;

/// Durably fsync a directory so newly created or renamed file entries survive power loss.
#[cfg(unix)]
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    match File::open(dir) {
        Ok(d) => match d.sync_all() {
            Ok(()) => Ok(()),
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::InvalidInput
                        | std::io::ErrorKind::PermissionDenied
                        | std::io::ErrorKind::Unsupported
                ) || e.raw_os_error() == Some(libc::EINVAL)
                    || e.raw_os_error() == Some(libc::EBADF)
                    || e.raw_os_error() == Some(libc::EROFS) =>
            {
                Ok(())
            }
            Err(e) => Err(e),
        },
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

#[cfg(not(unix))]
pub(crate) fn sync_dir(_dir: &Path) -> std::io::Result<()> {
    Ok(())
}

/// Segment state captured at the last successful [`Segment::flush`].
///
/// The checkpoint is written only after the log and both indexes are synced, so a
/// checkpoint whose recorded sizes and index checksums still match the files on disk proves
/// the segment reached that state cleanly and its body does not need a full CRC rescan on reopen.
#[derive(Debug, Clone, Copy)]
struct RecoveryCheckpoint {
    size_bytes: u64,
    next_offset: i64,
    max_timestamp: i64,
    max_timestamp_offset: i64,
    bytes_since_last_index: u64,
    index_bytes: u64,
    timeindex_bytes: u64,
    index_crc: u32,
    timeindex_crc: u32,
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
    let index_crc = u32::from_be_bytes(raw[64..68].try_into().ok()?);
    let timeindex_crc = u32::from_be_bytes(raw[68..72].try_into().ok()?);
    Some(RecoveryCheckpoint {
        size_bytes: u64::from_be_bytes(field(0)?),
        next_offset: i64::from_be_bytes(field(1)?),
        max_timestamp: i64::from_be_bytes(field(2)?),
        max_timestamp_offset: i64::from_be_bytes(field(3)?),
        bytes_since_last_index: u64::from_be_bytes(field(4)?),
        index_bytes: u64::from_be_bytes(field(5)?),
        timeindex_bytes: u64::from_be_bytes(field(6)?),
        index_crc,
        timeindex_crc,
    })
}

#[cfg(unix)]
fn read_exact_at(file: &File, buf: &mut [u8], pos: u64) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, pos)
}

#[cfg(not(unix))]
fn read_exact_at(mut file: &File, buf: &mut [u8], pos: u64) -> std::io::Result<()> {
    file.seek(SeekFrom::Start(pos))?;
    file.read_exact(buf)
}

#[cfg(unix)]
fn read_exact_at_shared(
    file: &File,
    _log_path: &Path,
    buf: &mut [u8],
    pos: u64,
) -> std::io::Result<()> {
    std::os::unix::fs::FileExt::read_exact_at(file, buf, pos)
}

#[cfg(not(unix))]
fn read_exact_at_shared(
    _file: &File,
    log_path: &Path,
    buf: &mut [u8],
    pos: u64,
) -> std::io::Result<()> {
    let mut reader = File::open(log_path)?;
    reader.seek(SeekFrom::Start(pos))?;
    reader.read_exact(buf)
}

/// Compact in-memory batch boundary metadata tracked while appending/scanning a segment.
#[derive(Debug, Clone, Copy)]
struct BatchSpan {
    base_offset: i64,
    last_offset: i64,
    position: u64,
    len: u32,
}

/// Contiguous range of complete RecordBatch v2 frames inside a single segment file.
#[derive(Debug, Clone)]
pub struct SegmentSlice {
    pub file: Arc<File>,
    #[cfg(not(unix))]
    pub log_path: PathBuf,
    pub position: u64,
    pub len: usize,
    pub next_offset: i64,
}

impl SegmentSlice {
    /// Construct a `SegmentSlice` (portable across Unix and Windows).
    pub fn new(
        file: Arc<File>,
        log_path: PathBuf,
        position: u64,
        len: usize,
        next_offset: i64,
    ) -> Self {
        #[cfg(unix)]
        let _ = log_path;
        Self {
            file,
            #[cfg(not(unix))]
            log_path,
            position,
            len,
            next_offset,
        }
    }

    /// Read the exact byte slice into `dst` (which must have length `self.len`).
    pub fn read_into(&self, dst: &mut [u8]) -> Result<()> {
        debug_assert_eq!(dst.len(), self.len);
        #[cfg(unix)]
        read_exact_at_shared(&self.file, Path::new(""), dst, self.position)?;
        #[cfg(not(unix))]
        read_exact_at_shared(&self.file, &self.log_path, dst, self.position)?;
        Ok(())
    }

    /// Read the exact byte slice into a freshly allocated `Bytes` buffer in a single read.
    pub fn read_bytes(&self) -> Result<Bytes> {
        if self.len == 0 {
            return Ok(Bytes::new());
        }
        let mut buf = vec![0u8; self.len];
        self.read_into(&mut buf)?;
        Ok(Bytes::from(buf))
    }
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
    cursor_at_end: bool,
    file: Arc<File>,
    batch_spans: Option<Vec<BatchSpan>>,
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
        let mut batch_spans: Option<Vec<BatchSpan>> = None;

        let successor_base = Self::find_successor_base_offset(dir, base_offset);

        if file_len == 0 {
            let _ = fs::remove_file(&recovery_path);
            // Clear any stale or torn index sidecars left behind if a crash happened between
            // truncating/removing `.log` and clearing/removing `.index`/`.timeindex`.
            if !offset_index.is_empty() || offset_index.had_torn_tail() {
                offset_index.clear()?;
                offset_index.flush()?;
            }
            if !time_index.is_empty() || time_index.had_torn_tail() {
                time_index.clear()?;
                time_index.flush()?;
            }
            batch_spans = Some(Vec::new());
        } else if let Some(fast) = Self::try_fast_recovery(
            successor_base,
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
            // Full scan: validate every frame and rebuild indexes cleanly after an unclean shutdown
            // (ensuring any buffered index entries not yet flushed before a crash are restored).
            let _ = fs::remove_file(&recovery_path);
            let mut raw = Vec::with_capacity(file_len as usize);
            file.seek(SeekFrom::Start(0))?;
            file.read_to_end(&mut raw)?;

            offset_index.clear()?;
            time_index.clear()?;

            let mut spans = Vec::new();
            let mut spans_valid = true;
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
                        if meta.base_offset < next_offset {
                            tracing::warn!(
                                "corrupt non-monotonic batch in {:?} at byte {}: base_offset={} < expected>={}; truncating",
                                log_path,
                                pos,
                                meta.base_offset,
                                next_offset
                            );
                            break;
                        }
                        let Some(batch_last) =
                            meta.base_offset.checked_add(meta.last_offset_delta as i64)
                        else {
                            tracing::warn!(
                                "corrupt trailing batch in {:?} at byte {}: offset overflow; truncating",
                                log_path,
                                pos
                            );
                            break;
                        };
                        let Some(batch_next) = batch_last.checked_add(1) else {
                            tracing::warn!(
                                "corrupt trailing batch in {:?} at byte {}: offset overflow; truncating",
                                log_path,
                                pos
                            );
                            break;
                        };
                        if let Some(sb) = successor_base
                            && batch_next > sb
                        {
                            tracing::warn!(
                                "corrupt batch in {:?} at byte {}: next_offset={} exceeds successor base_offset={}; truncating",
                                log_path,
                                pos,
                                batch_next,
                                sb
                            );
                            break;
                        }
                        if pos == 0 || bytes_since_last_index >= index_interval_bytes {
                            offset_index.append(meta.base_offset, pos as u64)?;
                            time_index.maybe_append(meta.max_timestamp, batch_last)?;
                            bytes_since_last_index = 0;
                        }
                        if spans_valid {
                            if let Ok(len_u32) = u32::try_from(total_len) {
                                spans.push(BatchSpan {
                                    base_offset: meta.base_offset,
                                    last_offset: batch_last,
                                    position: pos as u64,
                                    len: len_u32,
                                });
                            } else {
                                spans_valid = false;
                            }
                        }
                        if meta.max_timestamp > max_timestamp {
                            max_timestamp = meta.max_timestamp;
                            max_timestamp_offset = batch_last;
                        }
                        next_offset = batch_next;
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
                file.sync_data()?;
            }
            offset_index.flush()?;
            time_index.flush()?;
            file.seek(SeekFrom::End(0))?;
            if spans_valid {
                batch_spans = Some(spans);
            }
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
            cursor_at_end: true,
            file: Arc::new(file),
            batch_spans,
            offset_index,
            time_index,
        })
    }

    /// Return the smallest successor segment base offset in `dir`, if any, which makes
    /// this segment closed (no longer appended to except after truncation) and upper-bounds
    /// its valid `next_offset`.
    fn find_successor_base_offset(dir: &Path, base_offset: i64) -> Option<i64> {
        let Ok(entries) = fs::read_dir(dir) else {
            return None;
        };
        entries
            .flatten()
            .filter_map(|entry| {
                let name = entry.file_name();
                let name = name.to_str()?;
                name.strip_suffix(LOG_SUFFIX)?
                    .parse::<i64>()
                    .ok()
                    .filter(|&other| other > base_offset)
            })
            .min()
    }

    /// CRC-validate the batches in `file[tail_pos..file_len]` and confirm they form
    /// a monotonic, non-overlapping chain starting at or above `base_offset` and
    /// ending exactly at `expected_next_offset`.
    fn validate_tail(
        file: &mut File,
        tail_pos: u64,
        file_len: u64,
        base_offset: i64,
        expected_next_offset: i64,
    ) -> Result<bool> {
        if tail_pos >= file_len {
            return Ok(false);
        }
        let Ok(tail_len) = usize::try_from(file_len - tail_pos) else {
            return Ok(false);
        };
        let mut raw = Vec::with_capacity(tail_len);
        file.seek(SeekFrom::Start(tail_pos))?;
        file.read_to_end(&mut raw)?;
        if raw.len() != tail_len {
            return Ok(false);
        }
        let mut pos = 0usize;
        let mut min_base = base_offset;
        let mut last_next: Option<i64> = None;
        while pos + BATCH_PREFIX_SIZE <= raw.len() {
            let slice = &raw[pos..];
            let batch_len = i32::from_be_bytes([slice[8], slice[9], slice[10], slice[11]]);
            if batch_len < 0 {
                return Ok(false);
            }
            let total_len = BATCH_PREFIX_SIZE + batch_len as usize;
            if total_len > raw.len() - pos {
                return Ok(false);
            }
            match parse_batch_v2_header(&slice[..total_len], true) {
                Ok(meta) => {
                    if meta.base_offset < min_base {
                        return Ok(false);
                    }
                    let Some(next) = meta
                        .base_offset
                        .checked_add(meta.last_offset_delta as i64)
                        .and_then(|last| last.checked_add(1))
                    else {
                        return Ok(false);
                    };
                    min_base = next;
                    last_next = Some(next);
                    pos += total_len;
                }
                Err(_) => return Ok(false),
            }
        }
        Ok(pos == raw.len() && last_next == Some(expected_next_offset))
    }

    /// Validate a persisted `.recovery` checkpoint against the segment files on disk.
    fn try_checkpoint_recovery(
        successor_base: Option<i64>,
        base_offset: i64,
        file: &mut File,
        file_len: u64,
        offset_index: &OffsetIndex,
        time_index: &TimeIndex,
        recovery_path: &Path,
    ) -> Result<Option<FastRecovery>> {
        let Some(cp) = read_checkpoint(recovery_path) else {
            return Ok(None);
        };
        if successor_base.is_some_and(|sb| cp.next_offset > sb) {
            return Ok(None);
        }
        let index_bytes = fs::metadata(offset_index.path())
            .map(|m| m.len())
            .unwrap_or(0);
        let timeindex_bytes = fs::metadata(time_index.path())
            .map(|m| m.len())
            .unwrap_or(0);
        if cp.size_bytes != file_len
            || cp.next_offset <= base_offset
            || cp.index_bytes != index_bytes
            || cp.timeindex_bytes != timeindex_bytes
        {
            return Ok(None);
        }
        let max_rel = u32::try_from((cp.next_offset - 1) - base_offset).unwrap_or(u32::MAX);
        if !offset_index.is_structurally_valid(max_rel, file_len)
            || !time_index.is_structurally_valid(max_rel)
            || offset_index.checksum() != cp.index_crc
            || time_index.checksum() != cp.timeindex_crc
        {
            return Ok(None);
        }
        let tail_pos = offset_index.lookup(cp.next_offset - 1);
        if !Self::validate_tail(file, tail_pos, file_len, base_offset, cp.next_offset)? {
            return Ok(None);
        }
        Ok(Some(FastRecovery {
            next_offset: cp.next_offset,
            max_timestamp: cp.max_timestamp,
            max_timestamp_offset: cp.max_timestamp_offset,
            bytes_since_last_index: cp.bytes_since_last_index,
            from_checkpoint: true,
        }))
    }

    /// Recover a closed segment without a usable checkpoint by walking only the
    /// fixed-size batch headers, verifying every loaded `.index` and `.timeindex`
    /// entry against the visited headers, then CRC-validating the tail from the
    /// last indexed position to EOF.
    fn recover_closed_headers(
        successor_base: i64,
        base_offset: i64,
        file: &mut File,
        file_len: u64,
        offset_index: &OffsetIndex,
        time_index: &TimeIndex,
    ) -> Result<Option<FastRecovery>> {
        if offset_index.had_torn_tail() || time_index.had_torn_tail() {
            return Ok(None);
        }
        let idx_entries = offset_index.entries();
        let tidx_entries = time_index.entries();
        let mut idx_cursor = 0usize;
        let mut tidx_cursor = 0usize;
        let mut saw_nonneg_ts_at_indexed_pos = false;

        let mut header = [0u8; RECORD_BATCH_HEADER_SIZE];
        let mut pos = 0u64;
        let mut next_offset = base_offset;
        let mut max_timestamp = -1i64;
        let mut max_timestamp_offset = base_offset;
        let tail_pos = loop {
            if RECORD_BATCH_HEADER_SIZE as u64 > file_len - pos {
                return Ok(None);
            }
            read_exact_at(file, &mut header, pos)?;
            let batch_base = i64::from_be_bytes([
                header[0], header[1], header[2], header[3], header[4], header[5], header[6],
                header[7],
            ]);
            let batch_len = i32::from_be_bytes([header[8], header[9], header[10], header[11]]);
            let magic = header[16] as i8;
            let last_offset_delta =
                i32::from_be_bytes([header[23], header[24], header[25], header[26]]);
            let batch_max_ts = i64::from_be_bytes([
                header[35], header[36], header[37], header[38], header[39], header[40], header[41],
                header[42],
            ]);
            let records_count =
                i32::from_be_bytes([header[57], header[58], header[59], header[60]]);
            if batch_base < next_offset
                || magic != 2
                || batch_len < (RECORD_BATCH_HEADER_SIZE - BATCH_PREFIX_SIZE) as i32
                || last_offset_delta < 0
                || records_count < 0
            {
                return Ok(None);
            }
            let Some(batch_last) = batch_base.checked_add(last_offset_delta as i64) else {
                return Ok(None);
            };
            let Some(batch_next) = batch_last.checked_add(1) else {
                return Ok(None);
            };
            if batch_next > successor_base {
                return Ok(None);
            }
            let total_len = BATCH_PREFIX_SIZE as u64 + batch_len as u64;
            if total_len > file_len - pos {
                return Ok(None);
            }

            // Verify every offset-index and time-index entry matches an exact visited batch.
            if !Self::advance_offset_index_cursor(
                idx_entries,
                &mut idx_cursor,
                pos,
                base_offset,
                batch_base,
                batch_max_ts,
                &mut saw_nonneg_ts_at_indexed_pos,
            ) || !Self::advance_time_index_cursor(
                tidx_entries,
                &mut tidx_cursor,
                base_offset,
                batch_last,
                batch_max_ts,
            ) {
                return Ok(None);
            }

            if batch_max_ts > max_timestamp {
                max_timestamp = batch_max_ts;
                max_timestamp_offset = batch_last;
            }
            next_offset = batch_next;
            pos += total_len;
            if pos == file_len {
                break offset_index.lookup(batch_last);
            }
        };

        if idx_cursor != idx_entries.len() || tidx_cursor != tidx_entries.len() {
            return Ok(None);
        }
        let max_rel = u32::try_from((next_offset - 1) - base_offset).unwrap_or(u32::MAX);
        if !offset_index.is_structurally_valid(max_rel, file_len)
            || !time_index.is_structurally_valid(max_rel)
        {
            return Ok(None);
        }
        if saw_nonneg_ts_at_indexed_pos && time_index.is_empty() {
            return Ok(None);
        }

        // The last indexed position must land on a batch boundary the header
        // walk actually visited, which `validate_tail` confirms by parsing the
        // chain from there to the expected next offset.
        if !Self::validate_tail(file, tail_pos, file_len, base_offset, next_offset)? {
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

    fn advance_offset_index_cursor(
        entries: &[crate::index::OffsetIndexEntry],
        cursor: &mut usize,
        pos: u64,
        base_offset: i64,
        batch_base: i64,
        batch_max_ts: i64,
        saw_nonneg_ts: &mut bool,
    ) -> bool {
        let Some(&entry) = entries.get(*cursor) else {
            return true;
        };
        let entry_pos = entry.position as u64;
        if entry_pos < pos {
            return false;
        }
        if entry_pos == pos {
            let expected_rel = u32::try_from(batch_base - base_offset).unwrap_or(u32::MAX);
            if entry.relative_offset != expected_rel {
                return false;
            }
            if batch_max_ts >= 0 {
                *saw_nonneg_ts = true;
            }
            *cursor += 1;
        }
        true
    }

    fn advance_time_index_cursor(
        entries: &[crate::index::TimeIndexEntry],
        cursor: &mut usize,
        base_offset: i64,
        batch_last: i64,
        batch_max_ts: i64,
    ) -> bool {
        let Some(&entry) = entries.get(*cursor) else {
            return true;
        };
        let batch_last_rel = u32::try_from(batch_last - base_offset).unwrap_or(u32::MAX);
        if batch_last_rel > entry.relative_offset {
            return false;
        }
        if batch_last_rel == entry.relative_offset {
            if entry.timestamp != batch_max_ts {
                return false;
            }
            *cursor += 1;
        }
        true
    }

    /// Recover segment state without reading batch bodies, or return `None` to
    /// fall back to a full scan. Fast recovery needs a populated offset index and
    /// either a checkpoint matching the files exactly (clean shutdown or flush),
    /// or a successor segment (this segment is closed). The region from the last
    /// indexed position to EOF is always CRC-validated, so a torn or corrupt
    /// tail still falls back to the full scan, which truncates it.
    #[allow(clippy::too_many_arguments)]
    fn try_fast_recovery(
        successor_base: Option<i64>,
        base_offset: i64,
        file: &mut File,
        file_len: u64,
        offset_index: &OffsetIndex,
        time_index: &TimeIndex,
        recovery_path: &Path,
    ) -> Result<Option<FastRecovery>> {
        if offset_index.is_empty() || offset_index.had_torn_tail() || time_index.had_torn_tail() {
            return Ok(None);
        }
        if let Some(fast) = Self::try_checkpoint_recovery(
            successor_base,
            base_offset,
            file,
            file_len,
            offset_index,
            time_index,
            recovery_path,
        )? {
            return Ok(Some(fast));
        }
        // Without a matching checkpoint, an active segment must be fully
        // scanned. A closed segment may still use the header walk.
        let Some(sb) = successor_base else {
            return Ok(None);
        };
        Self::recover_closed_headers(sb, base_offset, file, file_len, offset_index, time_index)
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
            index_crc: self.offset_index.checksum(),
            timeindex_crc: self.time_index.checksum(),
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
        raw.extend_from_slice(&cp.index_crc.to_be_bytes());
        raw.extend_from_slice(&cp.timeindex_crc.to_be_bytes());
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
        if let Some(dir) = self.recovery_path.parent() {
            sync_dir(dir)?;
        }
        self.has_checkpoint = true;
        Ok(())
    }

    /// Append a validated, offset-patched RecordBatch v2 frame to this segment.
    pub fn append(&mut self, frame: &[u8], meta: &BatchMeta) -> Result<u64> {
        self.invalidate_checkpoint();
        let position = self.size_bytes;
        let prev_next_offset = self.next_offset;
        let prev_bytes_since_index = self.bytes_since_last_index;
        if !self.cursor_at_end {
            (&*self.file).seek(SeekFrom::Start(position))?;
        }
        self.cursor_at_end = false;
        if let Err(e) = (&*self.file).write_all(frame) {
            let _ = self.file.set_len(position);
            return Err(e.into());
        }
        self.cursor_at_end = true;

        if position == 0 || self.bytes_since_last_index >= self.index_interval_bytes {
            let idx_res = self
                .offset_index
                .append(meta.base_offset, position)
                .and_then(|()| {
                    self.time_index
                        .maybe_append(meta.max_timestamp, meta.last_offset())
                });
            if let Err(e) = idx_res {
                let _ = self.file.set_len(position);
                self.cursor_at_end = false;
                let _ = self.offset_index.truncate_after_offset(prev_next_offset);
                let _ = self.time_index.truncate_after_offset(prev_next_offset);
                self.bytes_since_last_index = prev_bytes_since_index;
                return Err(e);
            }
            self.bytes_since_last_index = 0;
        }

        if let Some(spans) = &mut self.batch_spans {
            if let Ok(len_u32) = u32::try_from(frame.len()) {
                spans.push(BatchSpan {
                    base_offset: meta.base_offset,
                    last_offset: meta.last_offset(),
                    position,
                    len: len_u32,
                });
            } else {
                self.batch_spans = None;
            }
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

    /// Append multiple validated, offset-patched RecordBatch v2 frames to this segment in a single
    /// vectored `writev` syscall, updating indexes and spans only after the write completes.
    pub fn append_vectored(&mut self, frames: &[(&[u8], &BatchMeta)]) -> Result<()> {
        if frames.is_empty() {
            return Ok(());
        }
        if frames.len() == 1 {
            self.append(frames[0].0, frames[0].1)?;
            return Ok(());
        }
        self.invalidate_checkpoint();
        let start_pos = self.size_bytes;
        let prev_next_offset = self.next_offset;
        let prev_max_ts = self.max_timestamp;
        let prev_max_ts_off = self.max_timestamp_offset;
        let prev_bytes_since_index = self.bytes_since_last_index;
        let prev_spans_len = self.batch_spans.as_ref().map(Vec::len);

        if !self.cursor_at_end {
            (&*self.file).seek(SeekFrom::Start(start_pos))?;
        }
        self.cursor_at_end = false;
        let mut slices = [IoSlice::new(&[]); 16];
        let mut idx = 0usize;
        while idx < frames.len() {
            let chunk = (frames.len() - idx).min(slices.len());
            for i in 0..chunk {
                slices[i] = IoSlice::new(frames[idx + i].0);
            }
            if let Err(e) = write_all_vectored(&self.file, &mut slices[..chunk]) {
                let _ = self.file.set_len(start_pos);
                return Err(e.into());
            }
            idx += chunk;
        }
        self.cursor_at_end = true;

        if let Some(spans) = &mut self.batch_spans {
            spans.reserve(frames.len());
        }
        for &(frame, meta) in frames {
            let position = self.size_bytes;
            if position == 0 || self.bytes_since_last_index >= self.index_interval_bytes {
                let idx_res = self
                    .offset_index
                    .append(meta.base_offset, position)
                    .and_then(|()| {
                        self.time_index
                            .maybe_append(meta.max_timestamp, meta.last_offset())
                    });
                if let Err(e) = idx_res {
                    let _ = self.file.set_len(start_pos);
                    self.cursor_at_end = false;
                    self.size_bytes = start_pos;
                    self.next_offset = prev_next_offset;
                    self.max_timestamp = prev_max_ts;
                    self.max_timestamp_offset = prev_max_ts_off;
                    self.bytes_since_last_index = prev_bytes_since_index;
                    if let (Some(spans), Some(old_len)) = (&mut self.batch_spans, prev_spans_len) {
                        spans.truncate(old_len);
                    }
                    let _ = self.offset_index.truncate_after_offset(prev_next_offset);
                    let _ = self.time_index.truncate_after_offset(prev_next_offset);
                    return Err(e);
                }
                self.bytes_since_last_index = 0;
            }
            if let Some(spans) = &mut self.batch_spans {
                if let Ok(len_u32) = u32::try_from(frame.len()) {
                    spans.push(BatchSpan {
                        base_offset: meta.base_offset,
                        last_offset: meta.last_offset(),
                        position,
                        len: len_u32,
                    });
                } else {
                    self.batch_spans = None;
                }
            }
            self.size_bytes += frame.len() as u64;
            self.bytes_since_last_index += frame.len() as u64;
            self.next_offset = meta.next_offset();
            if meta.max_timestamp > self.max_timestamp {
                self.max_timestamp = meta.max_timestamp;
                self.max_timestamp_offset = meta.last_offset();
            }
        }
        Ok(())
    }

    /// Locate a contiguous file range of complete RecordBatch v2 frames starting at the first batch
    /// whose `last_offset >= fetch_offset`, stopping before any batch reaching `max_offset`, and
    /// respecting `max_bytes` (with KIP-74 `allow_single_oversize` semantics).
    pub fn locate_read_slice(
        &self,
        fetch_offset: i64,
        max_offset: i64,
        max_bytes: usize,
        allow_single_oversize: bool,
    ) -> Result<Option<SegmentSlice>> {
        if self.size_bytes == 0 || fetch_offset >= self.next_offset || fetch_offset >= max_offset {
            return Ok(None);
        }

        if let Some(spans) = &self.batch_spans {
            let start_idx = spans.partition_point(|s| s.last_offset < fetch_offset);
            if start_idx >= spans.len() {
                return Ok(None);
            }
            let first = spans[start_idx];
            if first.base_offset >= max_offset || first.last_offset >= max_offset {
                return Ok(None);
            }
            let first_len = first.len as usize;
            if first_len > max_bytes && !allow_single_oversize {
                return Ok(None);
            }

            let slice_start = first.position;
            let vis_end = if spans.last().is_some_and(|s| s.last_offset < max_offset) {
                spans.len()
            } else {
                start_idx + spans[start_idx..].partition_point(|s| s.last_offset < max_offset)
            };
            let end_idx = if first_len >= max_bytes {
                start_idx + 1
            } else {
                let max_bytes_u64 = max_bytes as u64;
                let fit = spans[start_idx..vis_end].partition_point(|s| {
                    (s.position - slice_start).saturating_add(s.len as u64) <= max_bytes_u64
                });
                (start_idx + fit).max(start_idx + 1)
            };
            let last = spans[end_idx - 1];
            let slice_len = ((last.position - slice_start) + last.len as u64) as usize;
            return Ok(Some(SegmentSlice {
                file: Arc::clone(&self.file),
                #[cfg(not(unix))]
                log_path: self.log_path.clone(),
                position: slice_start,
                len: slice_len,
                next_offset: last.last_offset + 1,
            }));
        }

        // Fallback when `batch_spans` was skipped by fast recovery: scan only 61-byte headers via
        // `pread` starting from the sparse offset index, avoiding opening a new FD or reading bodies.
        let mut pos = self.offset_index.lookup(fetch_offset);
        let mut slice_start: Option<u64> = None;
        let mut slice_len = 0usize;
        let mut next_offset = fetch_offset;
        let mut header = [0u8; RECORD_BATCH_HEADER_SIZE];

        while pos + BATCH_PREFIX_SIZE as u64 <= self.size_bytes {
            if pos + RECORD_BATCH_HEADER_SIZE as u64 > self.size_bytes {
                return Err(StorageError::CorruptMessage(format!(
                    "record batch truncated at pos {pos}"
                )));
            }
            read_exact_at_shared(&self.file, &self.log_path, &mut header, pos)?;
            let batch_base_offset = i64::from_be_bytes(header[0..8].try_into().unwrap());
            let batch_length = i32::from_be_bytes(header[8..12].try_into().unwrap());
            if batch_length < (RECORD_BATCH_HEADER_SIZE - BATCH_PREFIX_SIZE) as i32 {
                return Err(StorageError::CorruptMessage(format!(
                    "invalid batch length {batch_length} at pos {pos}"
                )));
            }
            let total_len = BATCH_PREFIX_SIZE + batch_length as usize;
            if pos + total_len as u64 > self.size_bytes {
                return Err(StorageError::CorruptMessage(format!(
                    "record batch frame incomplete at pos {pos}"
                )));
            }

            // Stop if this batch begins at or past the visibility ceiling (HW or LSO).
            if batch_base_offset >= max_offset {
                break;
            }

            let magic = header[16] as i8;
            if magic != 2 {
                return Err(StorageError::InvalidRecord(format!(
                    "expected RecordBatch magic 2, got {magic}"
                )));
            }
            let last_offset_delta = i32::from_be_bytes(header[23..27].try_into().unwrap());
            if last_offset_delta < 0 {
                return Err(StorageError::CorruptMessage(format!(
                    "negative last_offset_delta {last_offset_delta}"
                )));
            }
            let batch_last = batch_base_offset
                .checked_add(last_offset_delta as i64)
                .ok_or_else(|| {
                    StorageError::CorruptMessage(format!("offset overflow at pos {pos}"))
                })?;
            let batch_next = batch_last.checked_add(1).ok_or_else(|| {
                StorageError::CorruptMessage(format!("offset overflow at pos {pos}"))
            })?;
            let batch_pos = pos;
            pos += total_len as u64;

            // Skip batches completely preceding fetch_offset.
            if batch_last < fetch_offset {
                continue;
            }

            // Do not expose a batch that straddles above max_offset.
            if batch_last >= max_offset {
                break;
            }

            if slice_len > 0 && slice_len + total_len > max_bytes {
                break;
            }
            if slice_len == 0 && total_len > max_bytes && !allow_single_oversize {
                break;
            }

            if slice_start.is_none() {
                slice_start = Some(batch_pos);
            }
            slice_len += total_len;
            next_offset = batch_next;
            if slice_len >= max_bytes {
                break;
            }
        }

        Ok(slice_start.map(|position| SegmentSlice {
            file: Arc::clone(&self.file),
            #[cfg(not(unix))]
            log_path: self.log_path.clone(),
            position,
            len: slice_len,
            next_offset,
        }))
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
        let Some(slice) =
            self.locate_read_slice(fetch_offset, max_offset, max_bytes, allow_single_oversize)?
        else {
            return Ok(Bytes::new());
        };
        slice.read_bytes()
    }

    /// Replay batch headers (and control marker payloads) starting at `from_offset` to rebuild
    /// in-memory producer/transaction/epoch state after an un-snapshotted restart, without
    /// reading data batch bodies.
    pub fn replay_headers_from(
        &self,
        from_offset: i64,
        f: &mut impl FnMut(&BatchMeta, Option<(bool, i32)>),
    ) -> Result<()> {
        if self.size_bytes == 0 || self.next_offset <= from_offset {
            return Ok(());
        }
        let mut pos = self.offset_index.lookup(from_offset);
        let mut header = [0u8; RECORD_BATCH_HEADER_SIZE];
        while pos + RECORD_BATCH_HEADER_SIZE as u64 <= self.size_bytes {
            read_exact_at_shared(&self.file, &self.log_path, &mut header, pos)?;
            let meta = parse_batch_v2_header_only(&header)?;
            let total_len = meta.total_len();
            if pos + total_len as u64 > self.size_bytes {
                break;
            }
            if meta.base_offset >= from_offset {
                let control = if meta.is_control_batch() {
                    let mut frame = vec![0u8; total_len];
                    read_exact_at_shared(&self.file, &self.log_path, &mut frame, pos)?;
                    decode_control_marker_details(&frame)
                } else {
                    None
                };
                f(&meta, control);
            }
            pos += total_len as u64;
        }
        Ok(())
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
        self.find_offset_by_timestamp_in_range(self.base_offset, target_ts, max_offset)
    }

    pub(crate) fn find_offset_by_timestamp_in_range(
        &self,
        min_offset: i64,
        target_ts: i64,
        max_offset: i64,
    ) -> Result<Option<(i64, i64, i32)>> {
        if self.size_bytes == 0
            || min_offset >= max_offset
            || self.next_offset <= min_offset
            || self.base_offset >= max_offset
            || (self.max_timestamp >= 0 && self.max_timestamp < target_ts)
        {
            return Ok(None);
        }
        let floor_offset = self
            .time_index
            .lookup_floor_offset(target_ts)
            .max(min_offset);
        let start_pos = self.offset_index.lookup(floor_offset);
        let mut reader = File::open(&self.log_path)?;
        reader.seek(SeekFrom::Start(start_pos))?;

        let mut pos = start_pos;
        let mut prefix = [0u8; BATCH_PREFIX_SIZE];
        while pos + BATCH_PREFIX_SIZE as u64 <= self.size_bytes {
            reader.read_exact(&mut prefix)?;
            let batch_len = i32::from_be_bytes([prefix[8], prefix[9], prefix[10], prefix[11]]);
            if batch_len < (RECORD_BATCH_HEADER_SIZE - BATCH_PREFIX_SIZE) as i32 {
                break;
            }
            let total_len = BATCH_PREFIX_SIZE + batch_len as usize;
            if pos + total_len as u64 > self.size_bytes {
                break;
            }
            let mut frame = vec![0u8; total_len];
            frame[..BATCH_PREFIX_SIZE].copy_from_slice(&prefix);
            reader.read_exact(&mut frame[BATCH_PREFIX_SIZE..])?;
            pos += total_len as u64;

            let meta = parse_batch_v2_header(&frame, false)?;
            if meta.base_offset >= max_offset {
                break;
            }
            if meta.last_offset() < min_offset {
                continue;
            }
            if meta.max_timestamp >= target_ts {
                let offset = meta.base_offset.max(min_offset);
                if offset < max_offset {
                    return Ok(Some((
                        offset,
                        meta.base_timestamp.max(meta.max_timestamp),
                        meta.partition_leader_epoch,
                    )));
                }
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
            self.file.sync_data()?;
            (&*self.file).seek(SeekFrom::Start(0))?;
            self.offset_index.clear()?;
            self.offset_index.flush()?;
            self.time_index.clear()?;
            self.time_index.flush()?;
            self.size_bytes = 0;
            self.next_offset = self.base_offset;
            self.max_timestamp = -1;
            self.max_timestamp_offset = self.base_offset;
            self.bytes_since_last_index = 0;
            self.cursor_at_end = true;
            self.batch_spans = Some(Vec::new());
            return Ok(());
        }

        let entries = self.scan_all_batches()?;
        let mut keep_bytes = 0u64;
        let mut new_next = self.base_offset;
        let mut new_max_ts = -1i64;
        let mut new_max_ts_off = self.base_offset;
        let mut spans = Vec::with_capacity(entries.len());
        let mut spans_valid = true;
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
            if spans_valid {
                if let Ok(len_u32) = u32::try_from(entry.bytes.len()) {
                    spans.push(BatchSpan {
                        base_offset: entry.meta.base_offset,
                        last_offset: entry.meta.last_offset(),
                        position: entry.position,
                        len: len_u32,
                    });
                } else {
                    spans_valid = false;
                }
            }
        }

        self.file.set_len(keep_bytes)?;
        self.file.sync_data()?;
        (&*self.file).seek(SeekFrom::End(0))?;
        self.offset_index.truncate_after_offset(new_next)?;
        self.offset_index.flush()?;
        self.time_index.truncate_after_offset(new_next)?;
        self.time_index.flush()?;
        self.size_bytes = keep_bytes;
        self.next_offset = new_next;
        self.max_timestamp = new_max_ts;
        self.max_timestamp_offset = new_max_ts_off;
        self.cursor_at_end = true;
        self.batch_spans = if spans_valid { Some(spans) } else { None };
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.file.sync_data()?;
        self.offset_index.flush()?;
        self.time_index.flush()?;
        if self.size_bytes == 0 {
            self.invalidate_checkpoint();
        } else {
            // Only after the log and indexes are durable may the checkpoint vouch
            // for this exact state on the next open.
            self.write_checkpoint()?;
        }
        Ok(())
    }

    pub fn delete_files(&self) -> Result<()> {
        // Remove sidecars before `.log` so a crash mid-deletion never leaves orphaned
        // `.index`/`.timeindex`/`.recovery` files behind for a deleted segment stem.
        let _ = fs::remove_file(&self.recovery_path);
        let _ = fs::remove_file(self.time_index.path());
        let _ = fs::remove_file(self.offset_index.path());
        let _ = fs::remove_file(&self.log_path);
        Ok(())
    }

    pub fn log_path(&self) -> &Path {
        &self.log_path
    }
}

fn write_all_vectored(mut file: &File, mut bufs: &mut [IoSlice<'_>]) -> std::io::Result<()> {
    while !bufs.is_empty() {
        match file.write_vectored(bufs) {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole vectored buffer",
                ));
            }
            Ok(mut written) => {
                let mut idx = 0;
                while idx < bufs.len() && written >= bufs[idx].len() {
                    written -= bufs[idx].len();
                    idx += 1;
                }
                bufs = &mut bufs[idx..];
                if !bufs.is_empty() && written > 0 {
                    let rest = &bufs[0][written..];
                    file.write_all(rest)?;
                    bufs = &mut bufs[1..];
                }
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::batch::{encode_simple_batch, patch_batch_v2};
    use crate::config::TimestampTypeConfig;
    use kafka_protocol::records::Compression;
    use tempfile::TempDir;

    fn make_patched_batch(base_offset: i64, ts: i64) -> (Vec<u8>, BatchMeta) {
        let payload = vec![b'x'; 100];
        let mut frame = encode_simple_batch(
            &[(Some(b"k"), Some(payload.as_slice()))],
            ts,
            Compression::None,
        )
        .unwrap()
        .to_vec();
        let (meta, _) = patch_batch_v2(
            &mut frame,
            base_offset,
            1,
            TimestampTypeConfig::CreateTime,
            ts,
        )
        .unwrap();
        (frame, meta)
    }

    #[test]
    fn validate_tail_rejects_below_base_overlapping_and_overflowing_offsets() {
        let tmp = TempDir::new().unwrap();
        let path = tmp.path().join("tail.log");
        let (b5, _) = make_patched_batch(5, 1000);
        let (b4, _) = make_patched_batch(4, 1001);
        let (b_max, _) = make_patched_batch(i64::MAX, 1002);

        // First batch below segment base_offset (10) is rejected.
        fs::write(&path, &b5).unwrap();
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        assert!(!Segment::validate_tail(&mut f, 0, b5.len() as u64, 10, 6).unwrap());
        drop(f);

        // Overlapping / out-of-order second batch (5 followed by 4) is rejected.
        let mut two = b5.clone();
        two.extend_from_slice(&b4);
        fs::write(&path, &two).unwrap();
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        assert!(!Segment::validate_tail(&mut f, 0, two.len() as u64, 0, 5).unwrap());
        drop(f);

        // Overflowing base_offset (i64::MAX) is rejected without panicking.
        fs::write(&path, &b_max).unwrap();
        let mut f = OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        assert!(!Segment::validate_tail(&mut f, 0, b_max.len() as u64, 0, 0).unwrap());
        drop(f);
    }

    #[test]
    fn closed_header_walk_handles_compacted_metadata_and_rejects_overflow() {
        let tmp = TempDir::new().unwrap();
        // Segment 0 with dense index (index_interval_bytes = 1), dropped offset 0,
        // non-contiguous surviving offsets 2, 5, 9, and max timestamp on offset 5.
        let mut seg = Segment::open(tmp.path(), 0, 1, 1000).unwrap();
        for (off, ts) in [(2, 1000), (5, 5000), (9, 3000)] {
            let (frame, meta) = make_patched_batch(off, ts);
            seg.append(&frame, &meta).unwrap();
        }
        let expected_len = seg.size_bytes;
        let expected_bytes_since_index = seg.bytes_since_last_index;
        drop(seg);

        // Create successor segment 10 so segment 0 is closed, with no `.recovery`.
        let _succ = Segment::open(tmp.path(), 10, 1, 2000).unwrap();

        // Corrupt the first batch's body (past 61-byte header); header walk must
        // skip it and recover exact metadata.
        let log_path = tmp.path().join(format!("{}{LOG_SUFFIX}", segment_stem(0)));
        let mut bytes = fs::read(&log_path).unwrap();
        bytes[100] ^= 0xFF;
        fs::write(&log_path, &bytes).unwrap();

        let reopened = Segment::open(tmp.path(), 0, 1, 3000).unwrap();
        assert_eq!(reopened.size_bytes, expected_len);
        assert_eq!(reopened.next_offset, 10);
        assert_eq!(reopened.max_timestamp, 5000);
        assert_eq!(reopened.max_timestamp_offset, 5);
        assert_eq!(reopened.bytes_since_last_index, expected_bytes_since_index);

        // Overflowing batch_base in header walk falls back cleanly and truncates
        // without panicking.
        let tmp2 = TempDir::new().unwrap();
        let mut seg2 = Segment::open(tmp2.path(), 0, 1, 1000).unwrap();
        let (b0, m0) = make_patched_batch(0, 1000);
        seg2.append(&b0, &m0).unwrap();
        let valid_len = seg2.size_bytes;
        let (b_max, _) = make_patched_batch(i64::MAX, 2000);
        (&*seg2.file).seek(SeekFrom::End(0)).unwrap();
        (&*seg2.file).write_all(&b_max).unwrap();
        drop(seg2);
        let _succ2 = Segment::open(tmp2.path(), 1, 1, 2000).unwrap();

        let reopened2 = Segment::open(tmp2.path(), 0, 1, 3000).unwrap();
        assert_eq!(reopened2.size_bytes, valid_len);
        assert_eq!(reopened2.next_offset, 1);
    }

    #[test]
    fn locate_read_slice_matches_fast_and_recovered_paths() {
        let tmp = TempDir::new().unwrap();
        let mut seg = Segment::open(tmp.path(), 0, 64, 1000).unwrap();
        let mut expected = Vec::new();
        for i in 0..8 {
            let (frame, meta) = make_patched_batch(i, 1000 + i);
            expected.push(frame.clone());
            seg.append(&frame, &meta).unwrap();
        }
        assert!(seg.batch_spans.is_some());
        seg.flush().unwrap();

        let single_len = expected[0].len();
        // Fast path with batch_spans: partial window, oversize, and max_offset ceiling.
        let s1 = seg
            .locate_read_slice(2, 6, single_len * 2 + 10, false)
            .unwrap()
            .unwrap();
        assert_eq!(s1.len, single_len * 2);
        assert_eq!(s1.next_offset, 4);
        assert_eq!(
            s1.read_bytes().unwrap().as_ref(),
            [expected[2].as_slice(), expected[3].as_slice()]
                .concat()
                .as_slice()
        );

        assert!(
            seg.locate_read_slice(0, 8, single_len - 1, false)
                .unwrap()
                .is_none()
        );
        let oversize = seg
            .locate_read_slice(0, 8, single_len - 1, true)
            .unwrap()
            .unwrap();
        assert_eq!(oversize.len, single_len);
        assert_eq!(oversize.next_offset, 1);

        // Reopen via fast recovery checkpoint -> batch_spans is None; must return identical slices.
        drop(seg);
        let reopened = Segment::open(tmp.path(), 0, 64, 2000).unwrap();
        assert!(reopened.batch_spans.is_none());
        let s2 = reopened
            .locate_read_slice(2, 6, single_len * 2 + 10, false)
            .unwrap()
            .unwrap();
        assert_eq!(s2.position, s1.position);
        assert_eq!(s2.len, s1.len);
        assert_eq!(s2.next_offset, s1.next_offset);
        assert_eq!(s2.read_bytes().unwrap(), s1.read_bytes().unwrap());
    }
}
