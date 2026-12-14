use crate::batch::RECORD_BATCH_HEADER_SIZE;
use crate::error::Result;
use crc32c::crc32c_append;
use std::fs::{File, OpenOptions};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Buffer capacity for sparse index appends (reduces per-batch 8B/12B write syscalls;
/// flushed explicitly on `flush()`, `rewrite()`, and automatically on `Drop`).
const INDEX_WRITE_BUF_BYTES: usize = 8 * 1024;

/// Kafka-compatible sparse offset index (`.index`).
///
/// Each entry is 8 bytes: `[relative_offset: u32 (BE)][file_position: u32 (BE)]`.
pub const OFFSET_INDEX_ENTRY_SIZE: usize = 8;

/// Kafka-compatible timestamp index (`.timeindex`).
///
/// Each entry is 12 bytes: `[timestamp: i64 (BE)][relative_offset: u32 (BE)]`.
pub const TIME_INDEX_ENTRY_SIZE: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OffsetIndexEntry {
    pub relative_offset: u32,
    pub position: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeIndexEntry {
    pub timestamp: i64,
    pub relative_offset: u32,
}

#[derive(Debug)]
pub struct OffsetIndex {
    path: PathBuf,
    base_offset: i64,
    entries: Vec<OffsetIndexEntry>,
    had_torn_tail: bool,
    file: BufWriter<File>,
}

impl OffsetIndex {
    pub fn open(path: PathBuf, base_offset: i64) -> Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;

        let mut raw = Vec::new();
        file.read_to_end(&mut raw)?;
        let valid_len = (raw.len() / OFFSET_INDEX_ENTRY_SIZE) * OFFSET_INDEX_ENTRY_SIZE;
        let had_torn_tail = valid_len != raw.len();
        if had_torn_tail {
            file.set_len(valid_len as u64)?;
            file.sync_data()?;
            file.seek(SeekFrom::End(0))?;
        }

        let mut entries = Vec::with_capacity(valid_len / OFFSET_INDEX_ENTRY_SIZE);
        for chunk in raw[..valid_len].as_chunks::<OFFSET_INDEX_ENTRY_SIZE>().0 {
            let relative_offset = u32::from_be_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]);
            let position = u32::from_be_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
            entries.push(OffsetIndexEntry {
                relative_offset,
                position,
            });
        }
        file.seek(SeekFrom::End(0))?;

        Ok(Self {
            path,
            base_offset,
            entries,
            had_torn_tail,
            file: BufWriter::with_capacity(INDEX_WRITE_BUF_BYTES, file),
        })
    }

    pub fn append(&mut self, offset: i64, position: u64) -> Result<()> {
        let rel = u32::try_from(offset - self.base_offset).unwrap_or(u32::MAX);
        let pos = u32::try_from(position).unwrap_or(u32::MAX);
        if let Some(last) = self.entries.last()
            && rel <= last.relative_offset
        {
            return Ok(());
        }
        let mut buf = [0u8; OFFSET_INDEX_ENTRY_SIZE];
        buf[0..4].copy_from_slice(&rel.to_be_bytes());
        buf[4..8].copy_from_slice(&pos.to_be_bytes());
        self.file.write_all(&buf)?;
        self.entries.push(OffsetIndexEntry {
            relative_offset: rel,
            position: pos,
        });
        Ok(())
    }

    /// Binary-search for the largest indexed position with offset <= `target_offset`.
    pub fn lookup(&self, target_offset: i64) -> u64 {
        if self.entries.is_empty() || target_offset <= self.base_offset {
            return 0;
        }
        let target_rel = u32::try_from(target_offset - self.base_offset).unwrap_or(u32::MAX);
        match self
            .entries
            .binary_search_by_key(&target_rel, |e| e.relative_offset)
        {
            Ok(idx) => self.entries[idx].position as u64,
            Err(0) => 0,
            Err(idx) => self.entries[idx - 1].position as u64,
        }
    }

    pub fn truncate_after_offset(&mut self, keep_below_offset: i64) -> Result<()> {
        let keep_rel = keep_below_offset.saturating_sub(self.base_offset);
        self.entries
            .retain(|e| (e.relative_offset as i64) < keep_rel);
        self.rewrite()
    }

    pub fn clear(&mut self) -> Result<()> {
        self.entries.clear();
        self.had_torn_tail = false;
        self.rewrite()
    }

    pub(crate) fn had_torn_tail(&self) -> bool {
        self.had_torn_tail
    }

    pub(crate) fn entries(&self) -> &[OffsetIndexEntry] {
        &self.entries
    }

    pub(crate) fn checksum(&self) -> u32 {
        let mut crc = 0u32;
        let mut buf = [0u8; OFFSET_INDEX_ENTRY_SIZE];
        for e in &self.entries {
            buf[0..4].copy_from_slice(&e.relative_offset.to_be_bytes());
            buf[4..8].copy_from_slice(&e.position.to_be_bytes());
            crc = crc32c_append(crc, &buf);
        }
        crc
    }

    /// Verify monotonicity and bounds of all loaded entries against a segment log of length
    /// `max_log_pos` whose highest relative offset is `max_rel_offset`.
    pub(crate) fn is_structurally_valid(&self, max_rel_offset: u32, max_log_pos: u64) -> bool {
        if self.had_torn_tail {
            return false;
        }
        let mut prev: Option<OffsetIndexEntry> = None;
        for &e in &self.entries {
            if e.relative_offset > max_rel_offset {
                return false;
            }
            if (e.position as u64)
                .checked_add(RECORD_BATCH_HEADER_SIZE as u64)
                .is_none_or(|end| end > max_log_pos)
            {
                return false;
            }
            if let Some(p) = prev
                && (e.relative_offset <= p.relative_offset || e.position <= p.position)
            {
                return false;
            }
            prev = Some(e);
        }
        true
    }

    fn rewrite(&mut self) -> Result<()> {
        self.file.flush()?;
        let inner = self.file.get_mut();
        inner.set_len(0)?;
        inner.seek(SeekFrom::Start(0))?;
        let mut buf = Vec::with_capacity(self.entries.len() * OFFSET_INDEX_ENTRY_SIZE);
        for e in &self.entries {
            buf.extend_from_slice(&e.relative_offset.to_be_bytes());
            buf.extend_from_slice(&e.position.to_be_bytes());
        }
        inner.write_all(&buf)?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.file.flush()?;
        self.file.get_ref().sync_data()?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[derive(Debug)]
pub struct TimeIndex {
    path: PathBuf,
    base_offset: i64,
    entries: Vec<TimeIndexEntry>,
    had_torn_tail: bool,
    file: BufWriter<File>,
}

impl TimeIndex {
    pub fn open(path: PathBuf, base_offset: i64) -> Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(&path)?;

        let mut raw = Vec::new();
        file.read_to_end(&mut raw)?;
        let valid_len = (raw.len() / TIME_INDEX_ENTRY_SIZE) * TIME_INDEX_ENTRY_SIZE;
        let had_torn_tail = valid_len != raw.len();
        if had_torn_tail {
            file.set_len(valid_len as u64)?;
            file.sync_data()?;
            file.seek(SeekFrom::End(0))?;
        }

        let mut entries = Vec::with_capacity(valid_len / TIME_INDEX_ENTRY_SIZE);
        for chunk in raw[..valid_len].as_chunks::<TIME_INDEX_ENTRY_SIZE>().0 {
            let timestamp = i64::from_be_bytes([
                chunk[0], chunk[1], chunk[2], chunk[3], chunk[4], chunk[5], chunk[6], chunk[7],
            ]);
            let relative_offset = u32::from_be_bytes([chunk[8], chunk[9], chunk[10], chunk[11]]);
            entries.push(TimeIndexEntry {
                timestamp,
                relative_offset,
            });
        }
        file.seek(SeekFrom::End(0))?;

        Ok(Self {
            path,
            base_offset,
            entries,
            had_torn_tail,
            file: BufWriter::with_capacity(INDEX_WRITE_BUF_BYTES, file),
        })
    }

    /// Append a monotonically increasing timestamp entry.
    pub fn maybe_append(&mut self, timestamp: i64, offset: i64) -> Result<()> {
        if timestamp < 0 {
            return Ok(());
        }
        let rel = u32::try_from(offset - self.base_offset).unwrap_or(u32::MAX);
        if let Some(last) = self.entries.last()
            && (timestamp <= last.timestamp || rel <= last.relative_offset)
        {
            return Ok(());
        }
        let mut buf = [0u8; TIME_INDEX_ENTRY_SIZE];
        buf[0..8].copy_from_slice(&timestamp.to_be_bytes());
        buf[8..12].copy_from_slice(&rel.to_be_bytes());
        self.file.write_all(&buf)?;
        self.entries.push(TimeIndexEntry {
            timestamp,
            relative_offset: rel,
        });
        Ok(())
    }

    /// Find the largest indexed offset whose timestamp <= `target_timestamp`.
    pub fn lookup_floor_offset(&self, target_timestamp: i64) -> i64 {
        if self.entries.is_empty() {
            return self.base_offset;
        }
        match self
            .entries
            .binary_search_by_key(&target_timestamp, |e| e.timestamp)
        {
            Ok(idx) => self.base_offset + self.entries[idx].relative_offset as i64,
            Err(0) => self.base_offset,
            Err(idx) => self.base_offset + self.entries[idx - 1].relative_offset as i64,
        }
    }

    pub fn last_entry(&self) -> Option<TimeIndexEntry> {
        self.entries.last().copied()
    }

    pub fn truncate_after_offset(&mut self, keep_below_offset: i64) -> Result<()> {
        let keep_rel = keep_below_offset.saturating_sub(self.base_offset);
        self.entries
            .retain(|e| (e.relative_offset as i64) < keep_rel);
        self.rewrite()
    }

    pub fn clear(&mut self) -> Result<()> {
        self.entries.clear();
        self.had_torn_tail = false;
        self.rewrite()
    }

    pub(crate) fn had_torn_tail(&self) -> bool {
        self.had_torn_tail
    }

    pub(crate) fn entries(&self) -> &[TimeIndexEntry] {
        &self.entries
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn checksum(&self) -> u32 {
        let mut crc = 0u32;
        let mut buf = [0u8; TIME_INDEX_ENTRY_SIZE];
        for e in &self.entries {
            buf[0..8].copy_from_slice(&e.timestamp.to_be_bytes());
            buf[8..12].copy_from_slice(&e.relative_offset.to_be_bytes());
            crc = crc32c_append(crc, &buf);
        }
        crc
    }

    /// Verify monotonicity and bounds of all loaded timestamp index entries.
    pub(crate) fn is_structurally_valid(&self, max_rel_offset: u32) -> bool {
        if self.had_torn_tail {
            return false;
        }
        let mut prev: Option<TimeIndexEntry> = None;
        for &e in &self.entries {
            if e.timestamp < 0 || e.relative_offset > max_rel_offset {
                return false;
            }
            if let Some(p) = prev
                && (e.timestamp <= p.timestamp || e.relative_offset <= p.relative_offset)
            {
                return false;
            }
            prev = Some(e);
        }
        true
    }

    fn rewrite(&mut self) -> Result<()> {
        self.file.flush()?;
        let inner = self.file.get_mut();
        inner.set_len(0)?;
        inner.seek(SeekFrom::Start(0))?;
        let mut buf = Vec::with_capacity(self.entries.len() * TIME_INDEX_ENTRY_SIZE);
        for e in &self.entries {
            buf.extend_from_slice(&e.timestamp.to_be_bytes());
            buf.extend_from_slice(&e.relative_offset.to_be_bytes());
        }
        inner.write_all(&buf)?;
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.file.flush()?;
        self.file.get_ref().sync_data()?;
        Ok(())
    }

    pub fn path(&self) -> &Path {
        &self.path
    }
}
