use crate::config::{CompressionConfig, TimestampTypeConfig};
use crate::error::{Result, StorageError};
use bytes::{BufMut, Bytes, BytesMut};
use crc32c::crc32c;
use indexmap::IndexMap;
use kafka_protocol::records::{
    Compression, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE, Record, RecordBatchDecoder,
    RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};

/// Fixed header size of a Kafka RecordBatch v2 frame (bytes 0..61).
pub const RECORD_BATCH_HEADER_SIZE: usize = 61;
/// Framing prefix size (`baseOffset: i64` + `batchLength: i32`).
pub const BATCH_PREFIX_SIZE: usize = 12;
/// Magic byte offset within a RecordBatch v2 frame.
pub const MAGIC_OFFSET: usize = 16;
/// CRC32C offset within a RecordBatch v2 frame.
pub const CRC_OFFSET: usize = 17;
/// Start of CRC-covered region (`attributes` onwards).
pub const ATTRIBUTES_OFFSET: usize = 21;

/// Parsed metadata of a single RecordBatch v2 frame.
#[derive(Debug, Clone)]
pub struct BatchMeta {
    pub base_offset: i64,
    pub batch_length: i32,
    pub partition_leader_epoch: i32,
    pub magic: i8,
    pub crc: u32,
    pub attributes: i16,
    pub last_offset_delta: i32,
    pub base_timestamp: i64,
    pub max_timestamp: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub records_count: i32,
}

impl BatchMeta {
    pub fn total_len(&self) -> usize {
        BATCH_PREFIX_SIZE + self.batch_length as usize
    }

    pub fn last_offset(&self) -> i64 {
        self.base_offset + self.last_offset_delta as i64
    }

    pub fn next_offset(&self) -> i64 {
        self.last_offset() + 1
    }

    pub fn compression(&self) -> Result<Compression> {
        match self.attributes & 0x07 {
            0 => Ok(Compression::None),
            1 => Ok(Compression::Gzip),
            2 => Ok(Compression::Snappy),
            3 => Ok(Compression::Lz4),
            4 => Ok(Compression::Zstd),
            other => Err(StorageError::CorruptMessage(format!(
                "unknown compression codec {other}"
            ))),
        }
    }

    pub fn is_transactional(&self) -> bool {
        (self.attributes & 0x10) != 0
    }

    pub fn is_control_batch(&self) -> bool {
        (self.attributes & 0x20) != 0
    }

    pub fn is_log_append_time(&self) -> bool {
        (self.attributes & 0x08) != 0
    }

    /// Last sequence number covered by this batch (with i32 wraparound).
    pub fn last_sequence(&self) -> i32 {
        if self.base_sequence < 0 {
            return NO_SEQUENCE;
        }
        // Kafka wraps sequence numbers from i32::MAX back to 0.
        let count_delta = (self.records_count.max(1) - 1) as i64;
        let seq = (self.base_sequence as i64 + count_delta) % (i32::MAX as i64 + 1);
        seq as i32
    }
}

/// Parse only the fixed 61-byte header of a RecordBatch v2 frame (without requiring the body).
pub fn parse_batch_v2_header_only(buf: &[u8]) -> Result<BatchMeta> {
    if buf.len() < RECORD_BATCH_HEADER_SIZE {
        return Err(StorageError::CorruptMessage(format!(
            "record batch truncated: {} < {RECORD_BATCH_HEADER_SIZE}",
            buf.len()
        )));
    }
    let base_offset = i64::from_be_bytes(buf[0..8].try_into().unwrap());
    let batch_length = i32::from_be_bytes(buf[8..12].try_into().unwrap());
    if batch_length < (RECORD_BATCH_HEADER_SIZE - BATCH_PREFIX_SIZE) as i32 {
        return Err(StorageError::CorruptMessage(format!(
            "invalid batch_length {batch_length}"
        )));
    }
    let partition_leader_epoch = i32::from_be_bytes(buf[12..16].try_into().unwrap());
    let magic = buf[MAGIC_OFFSET] as i8;
    if magic != 2 {
        return Err(StorageError::InvalidRecord(format!(
            "expected RecordBatch magic 2, got {magic}"
        )));
    }
    let crc = u32::from_be_bytes(buf[17..21].try_into().unwrap());
    let attributes = i16::from_be_bytes(buf[21..23].try_into().unwrap());
    let last_offset_delta = i32::from_be_bytes(buf[23..27].try_into().unwrap());
    let base_timestamp = i64::from_be_bytes(buf[27..35].try_into().unwrap());
    let max_timestamp = i64::from_be_bytes(buf[35..43].try_into().unwrap());
    let producer_id = i64::from_be_bytes(buf[43..51].try_into().unwrap());
    let producer_epoch = i16::from_be_bytes(buf[51..53].try_into().unwrap());
    let base_sequence = i32::from_be_bytes(buf[53..57].try_into().unwrap());
    let records_count = i32::from_be_bytes(buf[57..61].try_into().unwrap());

    if last_offset_delta < 0 {
        return Err(StorageError::CorruptMessage(format!(
            "negative last_offset_delta {last_offset_delta}"
        )));
    }
    if records_count < 0 {
        return Err(StorageError::CorruptMessage(format!(
            "negative records_count {records_count}"
        )));
    }

    Ok(BatchMeta {
        base_offset,
        batch_length,
        partition_leader_epoch,
        magic,
        crc,
        attributes,
        last_offset_delta,
        base_timestamp,
        max_timestamp,
        producer_id,
        producer_epoch,
        base_sequence,
        records_count,
    })
}

/// Inspect a RecordBatch v2 header from raw bytes and verify its CRC32C checksum.
pub fn parse_batch_v2_header(buf: &[u8], verify_crc: bool) -> Result<BatchMeta> {
    let meta = parse_batch_v2_header_only(buf)?;
    let total_len = meta.total_len();
    if buf.len() < total_len {
        return Err(StorageError::CorruptMessage(format!(
            "record batch frame incomplete: {} < {total_len}",
            buf.len()
        )));
    }
    if verify_crc {
        let computed = crc32c(&buf[ATTRIBUTES_OFFSET..total_len]);
        if computed != meta.crc {
            return Err(StorageError::CorruptMessage(format!(
                "CRC32C mismatch: header={:#x}, computed={computed:#x}",
                meta.crc
            )));
        }
    }
    Ok(meta)
}

/// Validated RecordBatch v2 byte range inside a caller-owned mutable buffer.
#[derive(Debug, Clone)]
pub struct ValidatedBatchSpan {
    pub start: usize,
    pub end: usize,
    pub meta: BatchMeta,
}

/// Collection of validated in-place batch spans avoiding heap allocation for the single-batch case.
pub enum ValidatedBatchSpans {
    Empty,
    Single(ValidatedBatchSpan),
    Many(Vec<ValidatedBatchSpan>),
}

impl ValidatedBatchSpans {
    #[inline]
    pub fn is_empty(&self) -> bool {
        matches!(self, Self::Empty)
    }

    #[inline]
    pub fn as_slice(&self) -> &[ValidatedBatchSpan] {
        match self {
            Self::Empty => &[],
            Self::Single(s) => std::slice::from_ref(s),
            Self::Many(v) => v.as_slice(),
        }
    }

    #[inline]
    pub fn as_mut_slice(&mut self) -> &mut [ValidatedBatchSpan] {
        match self {
            Self::Empty => &mut [],
            Self::Single(s) => std::slice::from_mut(s),
            Self::Many(v) => v.as_mut_slice(),
        }
    }
}

/// Validate CRC32C and parse all RecordBatch v2 headers in `raw` without allocating or copying.
///
/// Returns `Ok(None)` only when legacy MessageSet v0/v1 upconversion or broker-side recompression
/// is required (caller should fall back to `split_and_normalize_batches`).
pub fn validate_batches_v2_in_place(
    raw: &[u8],
    compression_cfg: CompressionConfig,
) -> Result<Option<ValidatedBatchSpans>> {
    if raw.is_empty() {
        return Ok(Some(ValidatedBatchSpans::Empty));
    }

    // Legacy MessageSet v0/v1 needs decode + upconvert.
    if raw.len() > MAGIC_OFFSET && (raw[MAGIC_OFFSET] as i8) < 2 {
        return Ok(None);
    }

    let override_codec = compression_cfg.to_override_codec();
    let mut pos = 0usize;
    let mut first: Option<ValidatedBatchSpan> = None;
    let mut many: Option<Vec<ValidatedBatchSpan>> = None;

    while pos < raw.len() {
        let slice = &raw[pos..];
        let meta = parse_batch_v2_header(slice, true)?;
        let frame_len = meta.total_len();
        if let Some(target_codec) = override_codec
            && meta.compression()? != target_codec
        {
            return Ok(None);
        }

        let span = ValidatedBatchSpan {
            start: pos,
            end: pos + frame_len,
            meta,
        };
        if let Some(ref mut vec) = many {
            vec.push(span);
        } else if let Some(prev) = first.take() {
            let mut vec = Vec::with_capacity(4);
            vec.push(prev);
            vec.push(span);
            many = Some(vec);
        } else {
            first = Some(span);
        }

        pos += frame_len;
    }

    if let Some(vec) = many {
        Ok(Some(ValidatedBatchSpans::Many(vec)))
    } else if let Some(single) = first {
        Ok(Some(ValidatedBatchSpans::Single(single)))
    } else {
        Ok(Some(ValidatedBatchSpans::Empty))
    }
}

/// Patch a validated RecordBatch v2 frame in place and update its already-parsed `BatchMeta`
/// without re-parsing the 61-byte header.
#[inline]
pub fn patch_batch_v2_in_place(
    frame: &mut [u8],
    meta: &mut BatchMeta,
    base_offset: i64,
    leader_epoch: i32,
    ts_type: TimestampTypeConfig,
    now_ms: i64,
) -> i64 {
    frame[0..8].copy_from_slice(&base_offset.to_be_bytes());
    frame[12..16].copy_from_slice(&leader_epoch.to_be_bytes());
    meta.base_offset = base_offset;
    meta.partition_leader_epoch = leader_epoch;

    match ts_type {
        TimestampTypeConfig::CreateTime => -1,
        TimestampTypeConfig::LogAppendTime => {
            meta.attributes |= 0x08;
            meta.base_timestamp = now_ms;
            meta.max_timestamp = now_ms;
            frame[21..23].copy_from_slice(&meta.attributes.to_be_bytes());
            frame[27..35].copy_from_slice(&now_ms.to_be_bytes());
            frame[35..43].copy_from_slice(&now_ms.to_be_bytes());
            let new_crc = crc32c(&frame[ATTRIBUTES_OFFSET..]);
            meta.crc = new_crc;
            frame[CRC_OFFSET..ATTRIBUTES_OFFSET].copy_from_slice(&new_crc.to_be_bytes());
            now_ms
        }
    }
}

/// Split an incoming Produce payload into individual validated RecordBatch v2 byte buffers.
///
/// Legacy MessageSet v0/v1 payloads are transparently decoded and upconverted to RecordBatch v2.
pub fn split_and_normalize_batches(
    raw: &[u8],
    compression_cfg: CompressionConfig,
) -> Result<Vec<Vec<u8>>> {
    if raw.is_empty() {
        return Ok(Vec::new());
    }

    // Peek magic byte of the first frame to detect legacy MessageSet v0/v1.
    if raw.len() > MAGIC_OFFSET && (raw[MAGIC_OFFSET] as i8) < 2 {
        let mut cursor = Bytes::copy_from_slice(raw);
        let sets = RecordBatchDecoder::decode_all(&mut cursor)
            .map_err(|e| StorageError::CorruptMessage(format!("legacy decode failed: {e}")))?;
        let mut out = Vec::with_capacity(sets.len());
        for set in sets {
            if set.records.is_empty() {
                continue;
            }
            let target_compression = compression_cfg
                .to_override_codec()
                .unwrap_or(set.compression);
            let mut buf = BytesMut::new();
            RecordBatchEncoder::encode(
                &mut buf,
                set.records.iter(),
                &RecordEncodeOptions {
                    version: 2,
                    compression: target_compression,
                },
            )
            .map_err(|e| StorageError::InvalidRecord(format!("upconvert encode failed: {e}")))?;
            out.push(buf.to_vec());
        }
        return Ok(out);
    }

    let mut pos = 0usize;
    let mut batches = Vec::new();
    while pos < raw.len() {
        let slice = &raw[pos..];
        let meta = parse_batch_v2_header(slice, true)?;
        let frame_len = meta.total_len();
        let frame = &slice[..frame_len];

        if let Some(override_codec) = compression_cfg.to_override_codec() {
            let current_codec = meta.compression()?;
            if current_codec != override_codec {
                let mut cursor = Bytes::copy_from_slice(frame);
                let decoded = RecordBatchDecoder::decode(&mut cursor).map_err(|e| {
                    StorageError::CorruptMessage(format!("recompress decode failed: {e}"))
                })?;
                let mut reencoded = BytesMut::new();
                RecordBatchEncoder::encode(
                    &mut reencoded,
                    decoded.records.iter(),
                    &RecordEncodeOptions {
                        version: 2,
                        compression: override_codec,
                    },
                )
                .map_err(|e| {
                    StorageError::InvalidRecord(format!("recompress encode failed: {e}"))
                })?;
                batches.push(reencoded.to_vec());
            } else {
                batches.push(frame.to_vec());
            }
        } else {
            batches.push(frame.to_vec());
        }

        pos += frame_len;
    }

    Ok(batches)
}

/// Patch a validated RecordBatch v2 frame with its assigned `base_offset`,
/// `partition_leader_epoch`, and optional `LogAppendTime` timestamp.
///
/// Returns `(patched_meta, log_append_time_ms)` where `log_append_time_ms` is `-1` for `CreateTime`.
pub fn patch_batch_v2(
    frame: &mut [u8],
    base_offset: i64,
    leader_epoch: i32,
    ts_type: TimestampTypeConfig,
    now_ms: i64,
) -> Result<(BatchMeta, i64)> {
    // Patch baseOffset and partitionLeaderEpoch (outside CRC region).
    frame[0..8].copy_from_slice(&base_offset.to_be_bytes());
    frame[12..16].copy_from_slice(&leader_epoch.to_be_bytes());

    let log_append_time = match ts_type {
        TimestampTypeConfig::CreateTime => -1,
        TimestampTypeConfig::LogAppendTime => {
            let mut attrs = i16::from_be_bytes(frame[21..23].try_into().unwrap());
            attrs |= 0x08; // bit 3 = LogAppendTime
            frame[21..23].copy_from_slice(&attrs.to_be_bytes());
            frame[27..35].copy_from_slice(&now_ms.to_be_bytes());
            frame[35..43].copy_from_slice(&now_ms.to_be_bytes());
            let new_crc = crc32c(&frame[ATTRIBUTES_OFFSET..]);
            frame[CRC_OFFSET..ATTRIBUTES_OFFSET].copy_from_slice(&new_crc.to_be_bytes());
            now_ms
        }
    };

    let meta = parse_batch_v2_header(frame, false)?;
    Ok((meta, log_append_time))
}

/// Build an Apache Kafka Transaction Control RecordBatch v2 (COMMIT or ABORT marker).
///
/// Key format (KIP-98): `[version: i16 = 0][type: i16 = 0 (ABORT) | 1 (COMMIT)]` (4 bytes).
/// Value format: `[version: i16 = 0][coordinator_epoch: i32]` (6 bytes).
pub fn build_control_batch(
    base_offset: i64,
    leader_epoch: i32,
    producer_id: i64,
    producer_epoch: i16,
    is_commit: bool,
    coordinator_epoch: i32,
    timestamp_ms: i64,
) -> Result<Vec<u8>> {
    let mut key = BytesMut::with_capacity(4);
    key.put_i16(0); // version = 0
    key.put_i16(if is_commit { 1 } else { 0 });

    let mut value = BytesMut::with_capacity(6);
    value.put_i16(0); // version = 0
    value.put_i32(coordinator_epoch);

    let record = Record {
        transactional: true,
        control: true,
        delete_horizon: false,
        partition_leader_epoch: leader_epoch,
        producer_id,
        producer_epoch,
        timestamp_type: TimestampType::Creation,
        offset: base_offset,
        sequence: NO_SEQUENCE,
        timestamp: timestamp_ms,
        key: Some(key.freeze()),
        value: Some(value.freeze()),
        headers: IndexMap::new(),
    };

    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        std::iter::once(&record),
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        },
    )
    .map_err(|e| StorageError::InvalidRecord(format!("control batch encode failed: {e}")))?;

    // Ensure transactional + control bits are set and recompute CRC cleanly.
    let mut frame = buf.to_vec();
    frame[0..8].copy_from_slice(&base_offset.to_be_bytes());
    frame[12..16].copy_from_slice(&leader_epoch.to_be_bytes());
    let mut attrs = i16::from_be_bytes(frame[21..23].try_into().unwrap());
    attrs |= 0x10 | 0x20; // transactional + control
    frame[21..23].copy_from_slice(&attrs.to_be_bytes());
    let new_crc = crc32c(&frame[ATTRIBUTES_OFFSET..]);
    frame[CRC_OFFSET..ATTRIBUTES_OFFSET].copy_from_slice(&new_crc.to_be_bytes());

    Ok(frame)
}

/// Inspect a control batch frame and return `Some((is_commit, coordinator_epoch))`.
pub fn decode_control_marker_details(frame: &[u8]) -> Option<(bool, i32)> {
    let meta = parse_batch_v2_header(frame, false).ok()?;
    if !meta.is_control_batch() {
        return None;
    }
    let mut cursor = Bytes::copy_from_slice(frame);
    let set = RecordBatchDecoder::decode(&mut cursor).ok()?;
    let rec = set.records.first()?;
    let key = rec.key.as_ref()?;
    if key.len() < 4 {
        return None;
    }
    let is_commit = match i16::from_be_bytes([key[2], key[3]]) {
        1 => true,  // COMMIT
        0 => false, // ABORT
        _ => return None,
    };
    let coordinator_epoch = rec
        .value
        .as_ref()
        .filter(|v| v.len() >= 6)
        .map(|v| i32::from_be_bytes([v[2], v[3], v[4], v[5]]))
        .unwrap_or(0);
    Some((is_commit, coordinator_epoch))
}

/// Inspect a control batch frame and return `Some(true)` for COMMIT, `Some(false)` for ABORT.
pub fn decode_control_marker_type(frame: &[u8]) -> Option<bool> {
    decode_control_marker_details(frame).map(|(is_commit, _)| is_commit)
}

/// Helper to build a simple RecordBatch v2 from `(key, value)` pairs (useful for internal topics and tests).
#[allow(clippy::type_complexity)]
pub fn encode_simple_batch(
    records: &[(Option<&[u8]>, Option<&[u8]>)],
    timestamp_ms: i64,
    compression: Compression,
) -> Result<Bytes> {
    let recs: Vec<Record> = records
        .iter()
        .enumerate()
        .map(|(idx, (k, v))| Record {
            transactional: false,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: NO_PRODUCER_ID,
            producer_epoch: NO_PRODUCER_EPOCH,
            timestamp_type: TimestampType::Creation,
            offset: idx as i64,
            sequence: NO_SEQUENCE,
            timestamp: timestamp_ms,
            key: k.map(Bytes::copy_from_slice),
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
            compression,
        },
    )
    .map_err(|e| StorageError::InvalidRecord(e.to_string()))?;
    Ok(buf.freeze())
}
