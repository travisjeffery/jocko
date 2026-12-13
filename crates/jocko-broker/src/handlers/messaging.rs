use crate::broker::BrokerState;
use crate::fetch_session::{CachedFetchPartition, FetchPartitionKey};
use crate::handlers::{ConnectionLogCache, ConnectionState, RequestContext};
use crate::protocol_versions::advertised_api_versions;
use bytes::{BufMut, Bytes, BytesMut};
use jocko_security::{AclOperation, ResourceType};
use jocko_storage::{IsolationLevel, SegmentSlice, SingleSliceRead};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::fetch_response::AbortedTransaction as WireAbortedTxn;
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::offset_for_leader_epoch_response::{
    EpochEndOffset, OffsetForLeaderTopicResult,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{
    ApiVersionsRequest, ApiVersionsResponse, FetchRequest, FetchResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, OffsetForLeaderEpochRequest,
    OffsetForLeaderEpochResponse, ProduceRequest, ProduceResponse, ResponseHeader, TopicName,
};
use kafka_protocol::protocol::{Encodable, HeaderVersion, StrBytes};
use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;
use tokio::time::{Duration, Instant};
use uuid::Uuid;

/// A piece of a framed `FetchResponse` wire payload: either small in-memory header/trailer bytes
/// or a contiguous log segment file range eligible for zero-copy `sendfile`.
#[derive(Debug, Clone)]
pub enum FetchWireSegment {
    Bytes(Bytes),
    File(SegmentSlice),
}

/// Compact metadata for a zero-allocation single-partition `FetchResponse` whose wire header has
/// already been encoded into the connection's reusable stack `[u8; 256]` buffer.
#[derive(Debug, Clone)]
pub struct SingleFetchWirePlan {
    pub header_len: usize,
    pub file_slice: SegmentSlice,
    pub trailer_len: usize,
}

impl SingleFetchWirePlan {
    /// Materialize into a single framed buffer (used for TLS, non-Linux targets, small fetches,
    /// and wire-parity tests).
    pub fn to_framed_bytes(&self, header_buf: &[u8; 256]) -> anyhow::Result<Bytes> {
        let total = self.header_len + self.file_slice.len + self.trailer_len;
        let mut buf = vec![0u8; total];
        buf[..self.header_len].copy_from_slice(&header_buf[..self.header_len]);
        self.file_slice
            .read_into(&mut buf[self.header_len..self.header_len + self.file_slice.len])?;
        if self.trailer_len > 0 {
            let t_start = self.header_len + self.file_slice.len;
            buf[t_start..t_start + self.trailer_len].fill(0);
        }
        Ok(Bytes::from(buf))
    }
}

struct StackBuf<'a> {
    data: &'a mut [u8; 256],
    len: usize,
}

impl<'a> StackBuf<'a> {
    #[inline]
    fn new(data: &'a mut [u8; 256]) -> Self {
        Self { data, len: 0 }
    }

    #[inline]
    fn put_u8(&mut self, v: u8) {
        self.data[self.len] = v;
        self.len += 1;
    }

    #[inline]
    fn put_i16(&mut self, v: i16) {
        self.put_slice(&v.to_be_bytes());
    }

    #[inline]
    fn put_i32(&mut self, v: i32) {
        self.put_slice(&v.to_be_bytes());
    }

    #[inline]
    fn put_i64(&mut self, v: i64) {
        self.put_slice(&v.to_be_bytes());
    }

    #[inline]
    fn put_uvarint(&mut self, mut v: u32) {
        while v >= 0x80 {
            self.put_u8(((v as u8) & 0x7F) | 0x80);
            v >>= 7;
        }
        self.put_u8(v as u8);
    }

    #[inline]
    fn put_slice(&mut self, s: &[u8]) {
        self.data[self.len..self.len + s.len()].copy_from_slice(s);
        self.len += s.len();
    }
}

#[allow(clippy::too_many_arguments)]
fn encode_single_fetch_fast(
    header_buf: &mut [u8; 256],
    api_version: i16,
    correlation_id: i32,
    throttle_time_ms: i32,
    session_id: i32,
    topic_name: &str,
    topic_id: Uuid,
    partition_index: i32,
    high_watermark: i64,
    last_stable_offset: i64,
    log_start_offset: i64,
    file_slice: SegmentSlice,
) -> anyhow::Result<SingleFetchWirePlan> {
    if !(4..=18).contains(&api_version) {
        anyhow::bail!("unsupported FetchResponse version {api_version}");
    }
    let flexible = api_version >= 12;
    let mut hdr = StackBuf::new(header_buf);
    // Placeholder for 4-byte Kafka frame length.
    hdr.put_i32(0);

    // ResponseHeader (v1 for flexible versions >= 12, v0 otherwise).
    hdr.put_i32(correlation_id);
    if flexible {
        hdr.put_u8(0);
    }

    hdr.put_i32(throttle_time_ms);
    if api_version >= 7 {
        hdr.put_i16(0); // top-level error_code
        hdr.put_i32(session_id);
    }

    // responses array length = 1
    if flexible {
        hdr.put_u8(2);
    } else {
        hdr.put_i32(1);
    }

    // FetchableTopicResponse
    if api_version <= 12 {
        let name_bytes = topic_name.as_bytes();
        if flexible {
            hdr.put_uvarint((name_bytes.len() + 1) as u32);
        } else {
            hdr.put_i16(name_bytes.len() as i16);
        }
        hdr.put_slice(name_bytes);
    } else {
        hdr.put_slice(topic_id.as_bytes());
    }

    // partitions array length = 1
    if flexible {
        hdr.put_u8(2);
    } else {
        hdr.put_i32(1);
    }

    // PartitionData
    hdr.put_i32(partition_index);
    hdr.put_i16(0); // error_code
    hdr.put_i64(high_watermark);
    hdr.put_i64(last_stable_offset);
    if api_version >= 5 {
        hdr.put_i64(log_start_offset);
    }

    // aborted_transactions = None (ReadUncommitted client fetch)
    if flexible {
        hdr.put_u8(0);
    } else {
        hdr.put_i32(-1);
    }

    if api_version >= 11 {
        // preferred_read_replica = -1
        hdr.put_i32(-1);
    }

    // records compact/regular length prefix
    if flexible {
        hdr.put_uvarint(u32::try_from(file_slice.len + 1)?);
    } else {
        hdr.put_i32(i32::try_from(file_slice.len)?);
    }

    let header_len = hdr.len;
    let trailer_len = if flexible { 3 } else { 0 };
    let payload_len = (header_len - 4) + file_slice.len + trailer_len;
    let frame_len = i32::try_from(payload_len)
        .map_err(|_| anyhow::anyhow!("FetchResponse exceeds i32::MAX"))?;
    hdr.data[0..4].copy_from_slice(&frame_len.to_be_bytes());

    Ok(SingleFetchWirePlan {
        header_len,
        file_slice,
        trailer_len,
    })
}

/// Complete framed Kafka `FetchResponse` wire plan, including the leading 4-byte frame length
/// prefix inside the first `Bytes` segment.
#[derive(Debug, Clone)]
pub struct FetchWirePlan {
    pub framed_len: usize,
    pub file_bytes: usize,
    pub segments: Vec<FetchWireSegment>,
}

impl FetchWirePlan {
    /// Materialize the wire plan into a single framed buffer (used for TLS, non-Linux targets,
    /// small fetches, and wire-parity tests).
    pub fn to_framed_bytes(&self) -> anyhow::Result<Bytes> {
        if self.file_bytes == 0
            && self.segments.len() == 1
            && let FetchWireSegment::Bytes(b) = &self.segments[0]
        {
            return Ok(b.clone());
        }
        let mut buf = vec![0u8; self.framed_len];
        let mut offset = 0usize;
        for seg in &self.segments {
            match seg {
                FetchWireSegment::Bytes(b) => {
                    buf[offset..offset + b.len()].copy_from_slice(b);
                    offset += b.len();
                }
                FetchWireSegment::File(slice) => {
                    slice.read_into(&mut buf[offset..offset + slice.len])?;
                    offset += slice.len;
                }
            }
        }
        debug_assert_eq!(offset, self.framed_len);
        Ok(Bytes::from(buf))
    }
}

enum PartitionRecordsPlan {
    Empty,
    Slices {
        slices: Vec<SegmentSlice>,
        total_bytes: usize,
    },
}

struct FetchPartitionPlan {
    partition_index: i32,
    error_code: i16,
    high_watermark: i64,
    last_stable_offset: i64,
    log_start_offset: i64,
    aborted_transactions: Option<Vec<WireAbortedTxn>>,
    records: PartitionRecordsPlan,
}

impl FetchPartitionPlan {
    fn has_records(&self) -> bool {
        matches!(
            self.records,
            PartitionRecordsPlan::Slices { total_bytes, .. } if total_bytes > 0
        )
    }
}

struct FetchTopicPlan {
    topic: StrBytes,
    topic_id: Uuid,
    partitions: Vec<FetchPartitionPlan>,
}

#[inline]
fn put_uvarint(buf: &mut BytesMut, mut v: u32) {
    while v >= 0x80 {
        buf.put_u8(((v as u8) & 0x7F) | 0x80);
        v >>= 7;
    }
    buf.put_u8(v as u8);
}

fn encode_fetch_wire_plan(
    api_version: i16,
    correlation_id: i32,
    throttle_time_ms: i32,
    error_code: i16,
    session_id: i32,
    topics: Vec<FetchTopicPlan>,
) -> anyhow::Result<FetchWirePlan> {
    if !(4..=18).contains(&api_version) {
        anyhow::bail!("unsupported FetchResponse version {api_version}");
    }
    let flexible = api_version >= 12;
    let mut buf = BytesMut::with_capacity(256);
    // Reserve leading 4-byte Kafka frame length (patched once payload_len is known).
    buf.put_i32(0);

    let hdr = ResponseHeader::default().with_correlation_id(correlation_id);
    hdr.encode(&mut buf, FetchResponse::header_version(api_version))?;

    buf.put_i32(throttle_time_ms);
    if api_version >= 7 {
        buf.put_i16(error_code);
        buf.put_i32(session_id);
    }

    if flexible {
        put_uvarint(&mut buf, u32::try_from(topics.len() + 1)?);
    } else {
        buf.put_i32(i32::try_from(topics.len())?);
    }

    let mut first_buf: Option<BytesMut> = None;
    let mut segments: Vec<FetchWireSegment> = Vec::with_capacity(3);
    let mut payload_len = 0usize;
    let mut file_bytes = 0usize;

    let flush_buf = |buf: &mut BytesMut,
                     first_buf: &mut Option<BytesMut>,
                     segments: &mut Vec<FetchWireSegment>,
                     payload_len: &mut usize| {
        if first_buf.is_none() && segments.is_empty() {
            let taken = buf.split();
            *payload_len += taken.len() - 4;
            *first_buf = Some(taken);
            segments.push(FetchWireSegment::Bytes(Bytes::new()));
        } else if !buf.is_empty() {
            let taken = buf.split().freeze();
            *payload_len += taken.len();
            segments.push(FetchWireSegment::Bytes(taken));
        }
    };

    for topic in topics {
        if api_version <= 12 {
            let name_bytes = topic.topic.as_bytes();
            if flexible {
                put_uvarint(&mut buf, u32::try_from(name_bytes.len() + 1)?);
            } else {
                buf.put_i16(i16::try_from(name_bytes.len())?);
            }
            buf.put_slice(name_bytes);
        }
        if api_version >= 13 {
            buf.put_slice(topic.topic_id.as_bytes());
        }

        if flexible {
            put_uvarint(&mut buf, u32::try_from(topic.partitions.len() + 1)?);
        } else {
            buf.put_i32(i32::try_from(topic.partitions.len())?);
        }

        for part in topic.partitions {
            buf.put_i32(part.partition_index);
            buf.put_i16(part.error_code);
            buf.put_i64(part.high_watermark);
            buf.put_i64(part.last_stable_offset);
            if api_version >= 5 {
                buf.put_i64(part.log_start_offset);
            }

            match &part.aborted_transactions {
                None => {
                    if flexible {
                        put_uvarint(&mut buf, 0);
                    } else {
                        buf.put_i32(-1);
                    }
                }
                Some(list) => {
                    if flexible {
                        put_uvarint(&mut buf, u32::try_from(list.len() + 1)?);
                    } else {
                        buf.put_i32(i32::try_from(list.len())?);
                    }
                    for ab in list {
                        buf.put_i64(ab.producer_id.0);
                        buf.put_i64(ab.first_offset);
                        if flexible {
                            put_uvarint(&mut buf, 0);
                        }
                    }
                }
            }

            if api_version >= 11 {
                // preferred_read_replica = -1
                buf.put_i32(-1);
            }

            match part.records {
                PartitionRecordsPlan::Empty => {
                    if flexible {
                        put_uvarint(&mut buf, 1);
                    } else {
                        buf.put_i32(0);
                    }
                }
                PartitionRecordsPlan::Slices {
                    slices,
                    total_bytes,
                } => {
                    if flexible {
                        put_uvarint(&mut buf, u32::try_from(total_bytes + 1)?);
                    } else {
                        buf.put_i32(i32::try_from(total_bytes)?);
                    }
                    flush_buf(&mut buf, &mut first_buf, &mut segments, &mut payload_len);
                    for slice in slices {
                        payload_len += slice.len;
                        file_bytes += slice.len;
                        segments.push(FetchWireSegment::File(slice));
                    }
                }
            }

            if flexible {
                put_uvarint(&mut buf, 0);
            }
        }

        if flexible {
            put_uvarint(&mut buf, 0);
        }
    }

    if flexible {
        put_uvarint(&mut buf, 0);
    }

    if let Some(mut first) = first_buf {
        if !buf.is_empty() {
            let tail = buf.freeze();
            payload_len += tail.len();
            segments.push(FetchWireSegment::Bytes(tail));
        }
        let frame_len = i32::try_from(payload_len)
            .map_err(|_| anyhow::anyhow!("FetchResponse exceeds i32::MAX"))?;
        first[0..4].copy_from_slice(&frame_len.to_be_bytes());
        segments[0] = FetchWireSegment::Bytes(first.freeze());
    } else {
        payload_len = buf.len() - 4;
        let frame_len = i32::try_from(payload_len)
            .map_err(|_| anyhow::anyhow!("FetchResponse exceeds i32::MAX"))?;
        buf[0..4].copy_from_slice(&frame_len.to_be_bytes());
        segments.push(FetchWireSegment::Bytes(buf.freeze()));
    }

    Ok(FetchWirePlan {
        framed_len: payload_len + 4,
        file_bytes,
        segments,
    })
}

pub fn handle_api_versions(_ctx: &RequestContext, _req: ApiVersionsRequest) -> ApiVersionsResponse {
    ApiVersionsResponse::default()
        .with_error_code(0)
        .with_api_keys(advertised_api_versions())
        .with_throttle_time_ms(0)
        .with_finalized_features_epoch(0)
}

pub async fn handle_metadata(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: MetadataRequest,
) -> MetadataResponse {
    let mut meta = broker.metadata_snapshot();

    // Auto-create requested missing topics when enabled by both request and broker config.
    let allow_auto = req.allow_auto_topic_creation && broker.config.auto_create_topics_enable;
    if allow_auto && let Some(ref req_topics) = req.topics {
        for rt in req_topics {
            if let Some(ref name) = rt.name {
                let name_str = name.as_str();
                if !name_str.is_empty()
                    && !meta.topics.contains_key(name_str)
                    && broker.authorize(
                        &ctx.principal,
                        &ctx.client_host,
                        ResourceType::Topic,
                        name_str,
                        AclOperation::Create,
                    )
                {
                    let _ = broker
                        .create_topic(
                            name_str,
                            broker.config.default_num_partitions,
                            broker.config.default_replication_factor,
                            BTreeMap::new(),
                            BTreeMap::new(),
                            name_str.starts_with("__"),
                            false,
                        )
                        .await;
                }
            }
        }
        meta = broker.metadata_snapshot();
    }

    let brokers: Vec<MetadataResponseBroker> = meta
        .live_brokers()
        .into_iter()
        .map(|b| {
            MetadataResponseBroker::default()
                .with_node_id(b.broker_id.into())
                .with_host(StrBytes::from_string(b.host.clone()))
                .with_port(b.port)
                .with_rack(b.rack.as_ref().map(|r| StrBytes::from_string(r.clone())))
        })
        .collect();

    let controller_id = broker
        .raft
        .leader_id()
        .map(|id| id as i32)
        .unwrap_or(broker.config.broker_id);

    let mut topic_responses = Vec::new();
    let request_all = match &req.topics {
        None => true,
        Some(list) => list.is_empty() && ctx.api_version == 0,
    };

    if request_all {
        for t in meta.topics.values() {
            if t.is_internal {
                continue;
            }
            if !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Topic,
                &t.name,
                AclOperation::Describe,
            ) {
                continue;
            }
            topic_responses.push(build_metadata_topic(
                t,
                req.include_topic_authorized_operations,
            ));
        }
    } else if let Some(req_topics) = req.topics {
        for rt in req_topics {
            let found = if let Some(ref name) = rt.name {
                meta.topics.get(name.as_str())
            } else if !rt.topic_id.is_nil() {
                meta.topic_by_id(&rt.topic_id)
            } else {
                None
            };

            match found {
                Some(t) => {
                    if !broker.authorize(
                        &ctx.principal,
                        &ctx.client_host,
                        ResourceType::Topic,
                        &t.name,
                        AclOperation::Describe,
                    ) {
                        topic_responses.push(
                            MetadataResponseTopic::default()
                                .with_error_code(ResponseError::TopicAuthorizationFailed.code())
                                .with_name(Some(TopicName::from(StrBytes::from_string(
                                    t.name.clone(),
                                ))))
                                .with_topic_id(t.topic_id),
                        );
                    } else {
                        topic_responses.push(build_metadata_topic(
                            t,
                            req.include_topic_authorized_operations,
                        ));
                    }
                }
                None => {
                    let err_code = if rt.name.is_none() && !rt.topic_id.is_nil() {
                        ResponseError::UnknownTopicId.code()
                    } else {
                        ResponseError::UnknownTopicOrPartition.code()
                    };
                    topic_responses.push(
                        MetadataResponseTopic::default()
                            .with_error_code(err_code)
                            .with_name(rt.name)
                            .with_topic_id(rt.topic_id),
                    );
                }
            }
        }
    }

    MetadataResponse::default()
        .with_throttle_time_ms(0)
        .with_brokers(brokers)
        .with_cluster_id(Some(StrBytes::from_string(meta.cluster_id.clone())))
        .with_controller_id(controller_id.into())
        .with_topics(topic_responses)
        .with_cluster_authorized_operations(-2147483648)
}

fn build_metadata_topic(
    t: &jocko_raft::TopicMetadata,
    _include_ops: bool,
) -> MetadataResponseTopic {
    let partitions: Vec<MetadataResponsePartition> = t
        .partitions
        .values()
        .map(|p| {
            MetadataResponsePartition::default()
                .with_error_code(if p.leader < 0 {
                    ResponseError::LeaderNotAvailable.code()
                } else {
                    0
                })
                .with_partition_index(p.partition_id)
                .with_leader_id(p.leader.into())
                .with_leader_epoch(p.leader_epoch)
                .with_replica_nodes(p.replicas.iter().copied().map(Into::into).collect())
                .with_isr_nodes(p.isr.iter().copied().map(Into::into).collect())
                .with_offline_replicas(p.offline_replicas.iter().copied().map(Into::into).collect())
        })
        .collect();

    MetadataResponseTopic::default()
        .with_error_code(0)
        .with_name(Some(TopicName::from(StrBytes::from_string(t.name.clone()))))
        .with_topic_id(t.topic_id)
        .with_is_internal(t.is_internal)
        .with_partitions(partitions)
        .with_topic_authorized_operations(-2147483648)
}

struct SliceReader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> SliceReader<'a> {
    fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    fn take(&mut self, n: usize) -> anyhow::Result<Range<usize>> {
        let end = self
            .pos
            .checked_add(n)
            .ok_or_else(|| anyhow::anyhow!("Kafka frame offset overflow"))?;
        if end > self.buf.len() {
            anyhow::bail!(
                "truncated Kafka request frame at offset {} (need {n}, have {})",
                self.pos,
                self.buf.len() - self.pos
            );
        }
        let start = self.pos;
        self.pos = end;
        Ok(start..end)
    }

    #[inline]
    fn read_i8(&mut self) -> anyhow::Result<i8> {
        let r = self.take(1)?;
        Ok(self.buf[r.start] as i8)
    }

    #[inline]
    fn read_i16(&mut self) -> anyhow::Result<i16> {
        let r = self.take(2)?;
        Ok(i16::from_be_bytes([
            self.buf[r.start],
            self.buf[r.start + 1],
        ]))
    }

    #[inline]
    fn read_i32(&mut self) -> anyhow::Result<i32> {
        let r = self.take(4)?;
        Ok(i32::from_be_bytes([
            self.buf[r.start],
            self.buf[r.start + 1],
            self.buf[r.start + 2],
            self.buf[r.start + 3],
        ]))
    }

    #[inline]
    fn read_i64(&mut self) -> anyhow::Result<i64> {
        let r = self.take(8)?;
        Ok(i64::from_be_bytes([
            self.buf[r.start],
            self.buf[r.start + 1],
            self.buf[r.start + 2],
            self.buf[r.start + 3],
            self.buf[r.start + 4],
            self.buf[r.start + 5],
            self.buf[r.start + 6],
            self.buf[r.start + 7],
        ]))
    }

    #[inline]
    fn read_uvarint(&mut self) -> anyhow::Result<u32> {
        let mut value = 0u32;
        let mut shift = 0u32;
        loop {
            if shift >= 35 || self.pos >= self.buf.len() {
                anyhow::bail!("invalid unsigned varint in Kafka frame");
            }
            let b = self.buf[self.pos];
            self.pos += 1;
            value |= u32::from(b & 0x7F) << shift;
            if (b & 0x80) == 0 {
                return Ok(value);
            }
            shift += 7;
        }
    }

    #[inline]
    fn read_nullable_string(&mut self, compact: bool) -> anyhow::Result<Option<Range<usize>>> {
        if compact {
            let n = self.read_uvarint()? as usize;
            if n == 0 {
                Ok(None)
            } else {
                Ok(Some(self.take(n - 1)?))
            }
        } else {
            let n = self.read_i16()?;
            if n < 0 {
                Ok(None)
            } else {
                Ok(Some(self.take(n as usize)?))
            }
        }
    }

    #[inline]
    fn read_string(&mut self, compact: bool) -> anyhow::Result<Range<usize>> {
        self.read_nullable_string(compact)?
            .ok_or_else(|| anyhow::anyhow!("unexpected null string in Kafka frame"))
    }

    #[inline]
    fn read_nullable_bytes(&mut self, compact: bool) -> anyhow::Result<Option<Range<usize>>> {
        if compact {
            let n = self.read_uvarint()? as usize;
            if n == 0 {
                Ok(None)
            } else {
                Ok(Some(self.take(n - 1)?))
            }
        } else {
            let n = self.read_i32()?;
            if n < 0 {
                Ok(None)
            } else {
                Ok(Some(self.take(n as usize)?))
            }
        }
    }

    #[inline]
    fn read_array_len(&mut self, compact: bool) -> anyhow::Result<usize> {
        if compact {
            let n = self.read_uvarint()? as usize;
            if n == 0 {
                anyhow::bail!("unexpected null compact array in Kafka frame");
            }
            Ok(n - 1)
        } else {
            let n = self.read_i32()?;
            if n < 0 {
                anyhow::bail!("unexpected negative array length {n} in Kafka frame");
            }
            Ok(n as usize)
        }
    }

    #[inline]
    fn skip_tagged_fields(&mut self) -> anyhow::Result<()> {
        let count = self.read_uvarint()?;
        for _ in 0..count {
            let _tag = self.read_uvarint()?;
            let size = self.read_uvarint()? as usize;
            self.take(size)?;
        }
        Ok(())
    }
}

struct ParsedProducePartition {
    index: i32,
    records: Option<Range<usize>>,
}

struct ParsedProduceTopic {
    name: Range<usize>,
    topic_id: Uuid,
    partitions: Vec<ParsedProducePartition>,
}

struct ParsedProduceFrame {
    correlation_id: i32,
    client_id: Option<Range<usize>>,
    transactional_id: Option<Range<usize>>,
    acks: i16,
    timeout_ms: i32,
    topics: Vec<ParsedProduceTopic>,
}

struct ParsedSingleProduceFrame {
    correlation_id: i32,
    client_id: Option<Range<usize>>,
    transactional_id: Option<Range<usize>>,
    acks: i16,
    timeout_ms: i32,
    topic_name: Range<usize>,
    topic_id: Uuid,
    partition_index: i32,
    records: Option<Range<usize>>,
}

enum ParsedProduce {
    Single(ParsedSingleProduceFrame),
    Multi(ParsedProduceFrame),
}

pub struct ProduceOutcome {
    pub acks: i16,
    pub correlation_id: i32,
    pub records: u64,
    pub bytes: u64,
    /// `None` when the framed response has already been appended to `pending_out` (or `acks == 0`).
    pub fallback_resp: Option<ProduceResponse>,
}

fn parse_produce_frame(
    buf: &[u8],
    api_version: i16,
    req_header_ver: i16,
) -> anyhow::Result<ParsedProduce> {
    if !(3..=13).contains(&api_version) {
        anyhow::bail!("unsupported Produce version {api_version}");
    }
    let mut r = SliceReader::new(buf);
    let _api_key = r.read_i16()?;
    let _api_ver = r.read_i16()?;
    let correlation_id = r.read_i32()?;
    // RequestHeader client_id is always NullableString (i16 length) even in header v2.
    let client_id = r.read_nullable_string(false)?;
    if req_header_ver >= 2 {
        r.skip_tagged_fields()?;
    }

    let flexible = api_version >= 9;
    let transactional_id = r.read_nullable_string(flexible)?;
    let acks = r.read_i16()?;
    let timeout_ms = r.read_i32()?;

    let topic_count = r.read_array_len(flexible)?;
    if topic_count == 1 {
        let name = if api_version <= 12 {
            r.read_string(flexible)?
        } else {
            0..0
        };
        let topic_id = if api_version >= 13 {
            let range = r.take(16)?;
            Uuid::from_slice(&buf[range])?
        } else {
            Uuid::nil()
        };
        let part_count = r.read_array_len(flexible)?;
        if part_count == 1 {
            let partition_index = r.read_i32()?;
            let records = r.read_nullable_bytes(flexible)?;
            if flexible {
                r.skip_tagged_fields()?; // partition tagged fields
                r.skip_tagged_fields()?; // topic tagged fields
                r.skip_tagged_fields()?; // request tagged fields
            }
            return Ok(ParsedProduce::Single(ParsedSingleProduceFrame {
                correlation_id,
                client_id,
                transactional_id,
                acks,
                timeout_ms,
                topic_name: name,
                topic_id,
                partition_index,
                records,
            }));
        }

        let mut partitions = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let index = r.read_i32()?;
            let records = r.read_nullable_bytes(flexible)?;
            if flexible {
                r.skip_tagged_fields()?;
            }
            partitions.push(ParsedProducePartition { index, records });
        }
        if flexible {
            r.skip_tagged_fields()?;
            r.skip_tagged_fields()?;
        }
        return Ok(ParsedProduce::Multi(ParsedProduceFrame {
            correlation_id,
            client_id,
            transactional_id,
            acks,
            timeout_ms,
            topics: vec![ParsedProduceTopic {
                name,
                topic_id,
                partitions,
            }],
        }));
    }

    let mut topics = Vec::with_capacity(topic_count);
    for _ in 0..topic_count {
        let name = if api_version <= 12 {
            r.read_string(flexible)?
        } else {
            0..0
        };
        let topic_id = if api_version >= 13 {
            let range = r.take(16)?;
            Uuid::from_slice(&buf[range])?
        } else {
            Uuid::nil()
        };
        let part_count = r.read_array_len(flexible)?;
        let mut partitions = Vec::with_capacity(part_count);
        for _ in 0..part_count {
            let index = r.read_i32()?;
            let records = r.read_nullable_bytes(flexible)?;
            if flexible {
                r.skip_tagged_fields()?;
            }
            partitions.push(ParsedProducePartition { index, records });
        }
        if flexible {
            r.skip_tagged_fields()?;
        }
        topics.push(ParsedProduceTopic {
            name,
            topic_id,
            partitions,
        });
    }
    if flexible {
        r.skip_tagged_fields()?;
    }

    Ok(ParsedProduce::Multi(ParsedProduceFrame {
        correlation_id,
        client_id,
        transactional_id,
        acks,
        timeout_ms,
        topics,
    }))
}

#[allow(clippy::too_many_arguments)]
fn append_single_produce_response(
    buf: &mut BytesMut,
    api_version: i16,
    correlation_id: i32,
    topic_name: &str,
    topic_id: Uuid,
    partition_index: i32,
    error_code: i16,
    base_offset: i64,
    log_append_time_ms: i64,
    log_start_offset: i64,
    throttle_time_ms: i32,
) -> anyhow::Result<()> {
    if !(3..=13).contains(&api_version) {
        anyhow::bail!("unsupported ProduceResponse version {api_version}");
    }
    let flexible = api_version >= 9;
    let start = buf.len();
    buf.reserve(64 + topic_name.len());
    // Reserve 4-byte length prefix, patched once body is encoded.
    buf.put_u32(0);

    // ResponseHeader (v1 for flexible versions >= 9, v0 otherwise).
    buf.put_i32(correlation_id);
    if flexible {
        buf.put_u8(0);
    }

    // ProduceResponse.responses: 1 topic.
    if flexible {
        buf.put_u8(2);
    } else {
        buf.put_i32(1);
    }

    // TopicProduceResponse
    if api_version <= 12 {
        let name_bytes = topic_name.as_bytes();
        if flexible {
            put_uvarint(buf, (name_bytes.len() + 1) as u32);
        } else {
            let name_len = i16::try_from(name_bytes.len())
                .map_err(|_| anyhow::anyhow!("ProduceResponse topic name too long"))?;
            buf.put_i16(name_len);
        }
        buf.put_slice(name_bytes);
    } else {
        buf.put_slice(topic_id.as_bytes());
    }

    // TopicProduceResponse.partition_responses: 1 partition.
    if flexible {
        buf.put_u8(2);
    } else {
        buf.put_i32(1);
    }

    // PartitionProduceResponse
    buf.put_i32(partition_index);
    buf.put_i16(error_code);
    buf.put_i64(base_offset);
    buf.put_i64(log_append_time_ms);
    if api_version >= 5 {
        buf.put_i64(log_start_offset);
    }
    if api_version >= 8 {
        if flexible {
            buf.put_u8(1); // empty compact array (record_errors)
            buf.put_u8(0); // null compact string (error_message)
        } else {
            buf.put_i32(0); // empty array (record_errors)
            buf.put_i16(-1); // null string (error_message)
        }
    }
    if flexible {
        buf.put_u8(0); // partition tagged fields
        buf.put_u8(0); // topic tagged fields
    }

    // ProduceResponse.throttle_time_ms
    buf.put_i32(throttle_time_ms);
    if flexible {
        buf.put_u8(0); // top-level tagged fields
    }

    let payload_len = buf.len() - start - 4;
    let len_i32 = i32::try_from(payload_len)
        .map_err(|_| anyhow::anyhow!("ProduceResponse frame too large: {payload_len}"))?;
    buf[start..start + 4].copy_from_slice(&len_i32.to_be_bytes());
    Ok(())
}

/// Zero-copy mutable `Produce` handler: parses request slices in place without freezing `raw_frame`,
/// validates CRC32C outside the partition write lock, and patches `baseOffset`/`leaderEpoch` in place.
///
/// For the common 1-topic / 1-partition Produce request, executes with zero heap allocations and
/// zero global metadata/log lock acquisitions, appending the framed response directly to `pending_out`.
pub async fn handle_produce_mut(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    api_version: i16,
    req_header_ver: i16,
    raw_frame: &mut [u8],
    pending_out: &mut BytesMut,
) -> anyhow::Result<ProduceOutcome> {
    let parsed = match parse_produce_frame(raw_frame, api_version, req_header_ver)? {
        ParsedProduce::Single(single) => {
            return handle_produce_single_mut(
                broker,
                conn,
                api_version,
                single,
                raw_frame,
                pending_out,
            )
            .await;
        }
        ParsedProduce::Multi(multi) => multi,
    };
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;
    let acks = parsed.acks;
    let timeout_ms = parsed.timeout_ms.clamp(100, 60_000) as u64;

    let txn_auth_ok = if let Some(ref txn_range) = parsed.transactional_id {
        let txn_id = std::str::from_utf8(&raw_frame[txn_range.clone()])?;
        broker.authorize(
            &conn.principal,
            &conn.client_host,
            ResourceType::TransactionalId,
            txn_id,
            AclOperation::Write,
        )
    } else {
        true
    };

    let mut total_bytes = 0usize;
    let mut total_records = 0u64;
    let mut topic_responses = Vec::with_capacity(parsed.topics.len());
    let mut pending_acks: Vec<(usize, usize, String, i32, i64, i32)> = Vec::new();

    for (t_idx, topic_data) in parsed.topics.into_iter().enumerate() {
        let raw_name = if topic_data.name.is_empty() {
            ""
        } else {
            std::str::from_utf8(&raw_frame[topic_data.name.clone()])?
        };
        let topic_meta = if !raw_name.is_empty() {
            meta.topics.get(raw_name)
        } else if !topic_data.topic_id.is_nil() {
            meta.topic_by_id(&topic_data.topic_id)
        } else {
            None
        };

        let resolved_name_owned: Option<String> = if let Some(tm) = topic_meta {
            Some(tm.name.clone())
        } else if !raw_name.is_empty() {
            Some(raw_name.to_string())
        } else {
            None
        };

        let Some(topic_name) = resolved_name_owned else {
            let part_resps = topic_data
                .partitions
                .into_iter()
                .map(|p| {
                    PartitionProduceResponse::default()
                        .with_index(p.index)
                        .with_error_code(ResponseError::UnknownTopicId.code())
                        .with_base_offset(-1)
                        .with_log_append_time_ms(-1)
                        .with_log_start_offset(-1)
                })
                .collect();
            topic_responses.push(
                TopicProduceResponse::default()
                    .with_name(TopicName::default())
                    .with_topic_id(topic_data.topic_id)
                    .with_partition_responses(part_resps),
            );
            continue;
        };

        let topic_authorized = broker.authorize(
            &conn.principal,
            &conn.client_host,
            ResourceType::Topic,
            &topic_name,
            AclOperation::Write,
        );

        let min_insync_replicas = topic_meta
            .and_then(|t| t.configs.get("min.insync.replicas"))
            .and_then(|v| v.parse::<i32>().ok())
            .unwrap_or(broker.config.default_log_config.min_insync_replicas);
        let mut part_responses = Vec::with_capacity(topic_data.partitions.len());

        for (p_idx, pdata) in topic_data.partitions.into_iter().enumerate() {
            if !txn_auth_ok {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::TransactionalIdAuthorizationFailed,
                ));
                continue;
            }
            if !topic_authorized {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::TopicAuthorizationFailed,
                ));
                continue;
            }
            let Some(tmeta) = topic_meta else {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::UnknownTopicOrPartition,
                ));
                continue;
            };
            let Some(pmeta) = tmeta.partitions.get(&pdata.index) else {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::UnknownTopicOrPartition,
                ));
                continue;
            };
            if pmeta.leader != my_id {
                part_responses.push(produce_err(pdata.index, ResponseError::NotLeaderOrFollower));
                continue;
            }
            if acks == -1 && (pmeta.isr.len() as i32) < min_insync_replicas {
                part_responses.push(produce_err(pdata.index, ResponseError::NotEnoughReplicas));
                continue;
            }

            let rec_range = pdata.records.unwrap_or(0..0);
            let rec_len = rec_range.len();
            total_bytes += rec_len;

            let log = match broker.open_or_get_log(&topic_name, pdata.index) {
                Ok(l) => l,
                Err(_) => {
                    part_responses.push(produce_err(pdata.index, ResponseError::KafkaStorageError));
                    continue;
                }
            };

            let single_isr = pmeta.isr.len() <= 1;
            let append_res = if rec_len == 0 {
                log.append_client_batches_mut(&mut [], pmeta.leader_epoch, single_isr)
            } else {
                log.append_client_batches_mut(
                    &mut raw_frame[rec_range],
                    pmeta.leader_epoch,
                    single_isr,
                )
            };
            match append_res {
                Ok(res) => {
                    total_records += res.record_count.max(0) as u64;

                    let target_leo = res.last_offset + 1;
                    if acks == -1 && !single_isr && !res.duplicate {
                        pending_acks.push((
                            t_idx,
                            p_idx,
                            topic_name.clone(),
                            pdata.index,
                            target_leo,
                            min_insync_replicas,
                        ));
                    }

                    part_responses.push(
                        PartitionProduceResponse::default()
                            .with_index(pdata.index)
                            .with_error_code(0)
                            .with_base_offset(res.base_offset)
                            .with_log_append_time_ms(res.log_append_time)
                            .with_log_start_offset(res.log_start_offset),
                    );
                }
                Err(e) => {
                    part_responses.push(produce_err(pdata.index, e.to_kafka_error()));
                }
            }
        }

        let tid = topic_meta
            .map(|t| t.topic_id)
            .unwrap_or(topic_data.topic_id);
        topic_responses.push(
            TopicProduceResponse::default()
                .with_name(TopicName::from(StrBytes::from_string(topic_name)))
                .with_topic_id(tid)
                .with_partition_responses(part_responses),
        );
    }

    if !pending_acks.is_empty() {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        for (t_idx, p_idx, topic_name, pid, target_leo, min_isr) in pending_acks {
            let Ok(log) = broker.open_or_get_log(&topic_name, pid) else {
                continue;
            };
            let notify = log.notifier();
            loop {
                if log.high_watermark() >= target_leo {
                    break;
                }
                let isr_len = broker.raft.with_metadata(|m| {
                    m.topics
                        .get(&topic_name)
                        .and_then(|t| t.partitions.get(&pid))
                        .map(|p| p.isr.len() as i32)
                        .unwrap_or(0)
                });
                if isr_len < min_isr {
                    topic_responses[t_idx].partition_responses[p_idx].error_code =
                        ResponseError::NotEnoughReplicasAfterAppend.code();
                    break;
                }
                if isr_len <= 1 {
                    log.set_high_watermark(target_leo);
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    topic_responses[t_idx].partition_responses[p_idx].error_code =
                        ResponseError::RequestTimedOut.code();
                    break;
                }
                let _ = tokio::time::timeout(deadline - now, notify.notified()).await;
            }
        }
    }

    let throttle_ms = if meta.client_quotas.is_empty() {
        0
    } else {
        let client_id = match parsed.client_id {
            Some(r) => std::str::from_utf8(&raw_frame[r]).unwrap_or(""),
            None => "",
        };
        broker.quotas.record_and_throttle(
            &meta.client_quotas,
            &conn.principal.name,
            client_id,
            "producer_byte_rate",
            total_bytes,
        )
    };

    Ok(ProduceOutcome {
        acks,
        correlation_id: parsed.correlation_id,
        records: total_records,
        bytes: total_bytes as u64,
        fallback_resp: Some(
            ProduceResponse::default()
                .with_responses(topic_responses)
                .with_throttle_time_ms(throttle_ms),
        ),
    })
}

async fn handle_produce_single_mut(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    api_version: i16,
    parsed: ParsedSingleProduceFrame,
    raw_frame: &mut [u8],
    pending_out: &mut BytesMut,
) -> anyhow::Result<ProduceOutcome> {
    conn.ensure_metadata(broker);
    let meta = &conn
        .cached_meta
        .as_ref()
        .expect("cached_meta initialized by ensure_metadata")
        .1;
    let my_id = broker.config.broker_id;
    let acks = parsed.acks;
    let timeout_ms = parsed.timeout_ms.clamp(100, 60_000) as u64;

    let txn_auth_ok = if let Some(ref txn_range) = parsed.transactional_id {
        let txn_id = std::str::from_utf8(&raw_frame[txn_range.clone()])?;
        broker.authorize(
            &conn.principal,
            &conn.client_host,
            ResourceType::TransactionalId,
            txn_id,
            AclOperation::Write,
        )
    } else {
        true
    };

    let raw_name = if parsed.topic_name.is_empty() {
        ""
    } else {
        std::str::from_utf8(&raw_frame[parsed.topic_name.clone()])?
    };
    let topic_meta = if !raw_name.is_empty() {
        meta.topics.get(raw_name)
    } else if !parsed.topic_id.is_nil() {
        meta.topic_by_id(&parsed.topic_id)
    } else {
        None
    };

    let mut total_bytes = 0usize;
    let mut total_records = 0u64;

    let (
        resp_topic_name,
        resp_topic_id,
        error_code,
        base_offset,
        log_append_time_ms,
        log_start_offset,
    ) = if let Some(tmeta) = topic_meta {
        let topic_name = tmeta.name.as_str();
        let tid = tmeta.topic_id;
        let topic_authorized = broker.authorize(
            &conn.principal,
            &conn.client_host,
            ResourceType::Topic,
            topic_name,
            AclOperation::Write,
        );
        let min_insync_replicas = if tmeta.configs.is_empty() {
            broker.config.default_log_config.min_insync_replicas
        } else {
            tmeta
                .configs
                .get("min.insync.replicas")
                .and_then(|v| v.parse::<i32>().ok())
                .unwrap_or(broker.config.default_log_config.min_insync_replicas)
        };

        if !txn_auth_ok {
            (
                topic_name,
                tid,
                ResponseError::TransactionalIdAuthorizationFailed.code(),
                -1,
                -1,
                -1,
            )
        } else if !topic_authorized {
            (
                topic_name,
                tid,
                ResponseError::TopicAuthorizationFailed.code(),
                -1,
                -1,
                -1,
            )
        } else if let Some(pmeta) = tmeta.partitions.get(&parsed.partition_index) {
            if pmeta.leader != my_id {
                (
                    topic_name,
                    tid,
                    ResponseError::NotLeaderOrFollower.code(),
                    -1,
                    -1,
                    -1,
                )
            } else if acks == -1 && (pmeta.isr.len() as i32) < min_insync_replicas {
                (
                    topic_name,
                    tid,
                    ResponseError::NotEnoughReplicas.code(),
                    -1,
                    -1,
                    -1,
                )
            } else {
                let rec_range = parsed.records.unwrap_or(0..0);
                let rec_len = rec_range.len();
                total_bytes = rec_len;
                match conn
                    .cached_logs
                    .get_or_open(broker, topic_name, parsed.partition_index)
                {
                    Ok(log) => {
                        let single_isr = pmeta.isr.len() <= 1;
                        let append_res = if rec_len == 0 {
                            log.append_client_batches_mut(&mut [], pmeta.leader_epoch, single_isr)
                        } else {
                            log.append_client_batches_mut(
                                &mut raw_frame[rec_range],
                                pmeta.leader_epoch,
                                single_isr,
                            )
                        };
                        match append_res {
                            Ok(res) => {
                                total_records = res.record_count.max(0) as u64;
                                let mut err_code = 0i16;
                                let target_leo = res.last_offset + 1;
                                if acks == -1 && !single_isr && !res.duplicate {
                                    let deadline =
                                        Instant::now() + Duration::from_millis(timeout_ms);
                                    let notify = log.notifier();
                                    let pid = parsed.partition_index;
                                    loop {
                                        if log.high_watermark() >= target_leo {
                                            break;
                                        }
                                        let isr_len = broker.raft.with_metadata(|m| {
                                            m.topics
                                                .get(topic_name)
                                                .and_then(|t| t.partitions.get(&pid))
                                                .map(|p| p.isr.len() as i32)
                                                .unwrap_or(0)
                                        });
                                        if isr_len < min_insync_replicas {
                                            err_code =
                                                ResponseError::NotEnoughReplicasAfterAppend.code();
                                            break;
                                        }
                                        if isr_len <= 1 {
                                            log.set_high_watermark(target_leo);
                                            break;
                                        }
                                        let now = Instant::now();
                                        if now >= deadline {
                                            err_code = ResponseError::RequestTimedOut.code();
                                            break;
                                        }
                                        let _ =
                                            tokio::time::timeout(deadline - now, notify.notified())
                                                .await;
                                    }
                                }
                                (
                                    topic_name,
                                    tid,
                                    err_code,
                                    res.base_offset,
                                    res.log_append_time,
                                    res.log_start_offset,
                                )
                            }
                            Err(e) => (topic_name, tid, e.to_kafka_error().code(), -1, -1, -1),
                        }
                    }
                    Err(_) => (
                        topic_name,
                        tid,
                        ResponseError::KafkaStorageError.code(),
                        -1,
                        -1,
                        -1,
                    ),
                }
            }
        } else {
            (
                topic_name,
                tid,
                ResponseError::UnknownTopicOrPartition.code(),
                -1,
                -1,
                -1,
            )
        }
    } else if !raw_name.is_empty() {
        let topic_authorized = broker.authorize(
            &conn.principal,
            &conn.client_host,
            ResourceType::Topic,
            raw_name,
            AclOperation::Write,
        );
        let err_code = if !txn_auth_ok {
            ResponseError::TransactionalIdAuthorizationFailed.code()
        } else if !topic_authorized {
            ResponseError::TopicAuthorizationFailed.code()
        } else {
            ResponseError::UnknownTopicOrPartition.code()
        };
        (raw_name, parsed.topic_id, err_code, -1, -1, -1)
    } else {
        (
            "",
            parsed.topic_id,
            ResponseError::UnknownTopicId.code(),
            -1,
            -1,
            -1,
        )
    };

    let throttle_ms = if meta.client_quotas.is_empty() {
        0
    } else {
        let client_id = match parsed.client_id {
            Some(r) => std::str::from_utf8(&raw_frame[r]).unwrap_or(""),
            None => "",
        };
        broker.quotas.record_and_throttle(
            &meta.client_quotas,
            &conn.principal.name,
            client_id,
            "producer_byte_rate",
            total_bytes,
        )
    };

    if acks != 0 {
        append_single_produce_response(
            pending_out,
            api_version,
            parsed.correlation_id,
            resp_topic_name,
            resp_topic_id,
            parsed.partition_index,
            error_code,
            base_offset,
            log_append_time_ms,
            log_start_offset,
            throttle_ms,
        )?;
    }

    Ok(ProduceOutcome {
        acks,
        correlation_id: parsed.correlation_id,
        records: total_records,
        bytes: total_bytes as u64,
        fallback_resp: None,
    })
}

/// Group-commit fast path for a burst of 2..=8 pipelined single-partition `Produce` frames
/// already buffered in the connection's read buffer.
///
/// Validates CRC32C outside the partition lock, acquires the partition write lock once, writes
/// all contiguous eligible frames in a single `writev` syscall, and appends all framed
/// `ProduceResponse`s directly to `pending_out`.
///
/// Returns `Ok(Some((handled_count, total_records, total_bytes)))` when at least 2 leading frames
/// matched the same single-ISR local leader partition; returns `Ok(None)` without side effects
/// so the caller processes frames individually via `dispatch_request`.
pub fn try_handle_produce_group_mut(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    frames: &mut [BytesMut],
    pending_out: &mut BytesMut,
    group_results: &mut Vec<jocko_storage::Result<jocko_storage::AppendResult>>,
) -> anyhow::Result<Option<(usize, u64, u64)>> {
    const MAX_GROUP: usize = 8;

    let limit = frames.len().min(MAX_GROUP);
    if limit < 2 {
        return Ok(None);
    }

    let first_buf = &frames[0];
    if first_buf.len() < 8 {
        return Ok(None);
    }
    let api_version = i16::from_be_bytes([first_buf[2], first_buf[3]]);
    if !(3..=13).contains(&api_version) {
        return Ok(None);
    }
    let req_header_ver =
        kafka_protocol::messages::ApiKey::Produce.request_header_version(api_version);
    let ParsedProduce::Single(first) = parse_produce_frame(first_buf, api_version, req_header_ver)?
    else {
        return Ok(None);
    };

    conn.ensure_metadata(broker);
    let meta = &conn
        .cached_meta
        .as_ref()
        .expect("cached_meta initialized by ensure_metadata")
        .1;
    // Keep quota enforcement on the normal path when client quotas are configured.
    if !meta.client_quotas.is_empty() {
        return Ok(None);
    }
    if let Some(ref txn_range) = first.transactional_id {
        let txn_id = std::str::from_utf8(&first_buf[txn_range.clone()])?;
        if !broker.authorize(
            &conn.principal,
            &conn.client_host,
            ResourceType::TransactionalId,
            txn_id,
            AclOperation::Write,
        ) {
            return Ok(None);
        }
    }

    let first_raw_name = if first.topic_name.is_empty() {
        ""
    } else {
        std::str::from_utf8(&first_buf[first.topic_name.clone()])?
    };
    let Some(tmeta) = (if !first_raw_name.is_empty() {
        meta.topics.get(first_raw_name)
    } else if !first.topic_id.is_nil() {
        meta.topic_by_id(&first.topic_id)
    } else {
        None
    }) else {
        return Ok(None);
    };

    let topic_name = tmeta.name.as_str();
    let topic_id = tmeta.topic_id;
    if !broker.authorize(
        &conn.principal,
        &conn.client_host,
        ResourceType::Topic,
        topic_name,
        AclOperation::Write,
    ) {
        return Ok(None);
    }

    let Some(pmeta) = tmeta.partitions.get(&first.partition_index) else {
        return Ok(None);
    };
    if pmeta.leader != broker.config.broker_id || pmeta.isr.len() > 1 {
        return Ok(None);
    }
    let min_insync_replicas = if tmeta.configs.is_empty() {
        broker.config.default_log_config.min_insync_replicas
    } else {
        tmeta
            .configs
            .get("min.insync.replicas")
            .and_then(|v| v.parse::<i32>().ok())
            .unwrap_or(broker.config.default_log_config.min_insync_replicas)
    };
    if first.acks == -1 && (pmeta.isr.len() as i32) < min_insync_replicas {
        return Ok(None);
    }

    #[derive(Clone, Default)]
    struct SlotMeta {
        correlation_id: i32,
        acks: i16,
        records: Range<usize>,
    }

    let mut slots: [SlotMeta; MAX_GROUP] = std::array::from_fn(|_| SlotMeta::default());
    slots[0] = SlotMeta {
        correlation_id: first.correlation_id,
        acks: first.acks,
        records: first.records.unwrap_or(0..0),
    };

    let target_partition = first.partition_index;
    let first_name_bytes = topic_name.as_bytes();
    let mut count = 1usize;

    for frame in &frames[1..limit] {
        if frame.len() < 8 {
            break;
        }
        let ver = i16::from_be_bytes([frame[2], frame[3]]);
        if ver != api_version {
            break;
        }
        let Ok(ParsedProduce::Single(p)) = parse_produce_frame(frame, api_version, req_header_ver)
        else {
            break;
        };
        if p.partition_index != target_partition {
            break;
        }
        if p.acks == -1 && (pmeta.isr.len() as i32) < min_insync_replicas {
            break;
        }
        let same_topic = if api_version <= 12 {
            !p.topic_name.is_empty() && &frame[p.topic_name.clone()] == first_name_bytes
        } else {
            p.topic_id == topic_id
        };
        if !same_topic {
            break;
        }
        if let Some(ref txn_range) = p.transactional_id {
            let Ok(txn_id) = std::str::from_utf8(&frame[txn_range.clone()]) else {
                break;
            };
            if !broker.authorize(
                &conn.principal,
                &conn.client_host,
                ResourceType::TransactionalId,
                txn_id,
                AclOperation::Write,
            ) {
                break;
            }
        }
        slots[count] = SlotMeta {
            correlation_id: p.correlation_id,
            acks: p.acks,
            records: p.records.unwrap_or(0..0),
        };
        count += 1;
    }

    if count < 2 {
        return Ok(None);
    }

    let Ok(log) = conn
        .cached_logs
        .get_or_open(broker, topic_name, target_partition)
    else {
        return Ok(None);
    };

    let mut total_bytes = 0u64;
    let mut items: [&mut [u8]; MAX_GROUP] = std::array::from_fn(|_| &mut [][..]);
    for (slot_idx, (frame, slot)) in frames[..count]
        .iter_mut()
        .zip(slots[..count].iter())
        .enumerate()
    {
        total_bytes += slot.records.len() as u64;
        if !slot.records.is_empty() {
            items[slot_idx] = &mut frame[slot.records.clone()];
        }
    }

    log.append_client_batches_group_mut(
        &mut items[..count],
        pmeta.leader_epoch,
        true,
        group_results,
    );

    let mut total_records = 0u64;
    for (slot, res) in slots[..count].iter().zip(group_results.iter()) {
        match res {
            Ok(r) => {
                total_records += r.record_count.max(0) as u64;
                if slot.acks != 0 {
                    append_single_produce_response(
                        pending_out,
                        api_version,
                        slot.correlation_id,
                        topic_name,
                        topic_id,
                        target_partition,
                        0,
                        r.base_offset,
                        r.log_append_time,
                        r.log_start_offset,
                        0,
                    )?;
                }
            }
            Err(e) => {
                if slot.acks != 0 {
                    append_single_produce_response(
                        pending_out,
                        api_version,
                        slot.correlation_id,
                        topic_name,
                        topic_id,
                        target_partition,
                        e.to_kafka_error().code(),
                        -1,
                        -1,
                        -1,
                        0,
                    )?;
                }
            }
        }
    }

    Ok(Some((count, total_records, total_bytes)))
}

pub async fn handle_produce(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: ProduceRequest,
) -> ProduceResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;
    let acks = req.acks;
    let timeout_ms = req.timeout_ms.clamp(100, 60_000) as u64;

    // Optional transactional_id ACL check.
    let txn_auth_ok = if let Some(ref txn_id) = req.transactional_id {
        broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::TransactionalId,
            txn_id.as_str(),
            AclOperation::Write,
        )
    } else {
        true
    };

    let mut total_bytes = 0usize;
    let mut topic_responses = Vec::with_capacity(req.topic_data.len());
    // Track replicated writes awaiting ISR catch-up when acks == -1.
    let mut pending_acks: Vec<(usize, usize, String, i32, i64, i32)> = Vec::new();

    for (t_idx, topic_data) in req.topic_data.into_iter().enumerate() {
        let resolved_name: Option<&str> = if !topic_data.name.is_empty() {
            Some(topic_data.name.as_str())
        } else if !topic_data.topic_id.is_nil() {
            meta.topic_ids.get(&topic_data.topic_id).map(String::as_str)
        } else {
            None
        };
        let Some(topic_name) = resolved_name else {
            let part_resps = topic_data
                .partition_data
                .into_iter()
                .map(|p| {
                    PartitionProduceResponse::default()
                        .with_index(p.index)
                        .with_error_code(ResponseError::UnknownTopicId.code())
                        .with_base_offset(-1)
                        .with_log_append_time_ms(-1)
                        .with_log_start_offset(-1)
                })
                .collect();
            topic_responses.push(
                TopicProduceResponse::default()
                    .with_name(topic_data.name)
                    .with_topic_id(topic_data.topic_id)
                    .with_partition_responses(part_resps),
            );
            continue;
        };

        let topic_authorized = broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            topic_name,
            AclOperation::Write,
        );

        let topic_meta = meta.topics.get(topic_name);
        let min_insync_replicas = topic_meta
            .and_then(|t| t.configs.get("min.insync.replicas"))
            .and_then(|v| v.parse::<i32>().ok())
            .unwrap_or(broker.config.default_log_config.min_insync_replicas);
        let mut part_responses = Vec::with_capacity(topic_data.partition_data.len());

        for (p_idx, pdata) in topic_data.partition_data.into_iter().enumerate() {
            if !txn_auth_ok {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::TransactionalIdAuthorizationFailed,
                ));
                continue;
            }
            if !topic_authorized {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::TopicAuthorizationFailed,
                ));
                continue;
            }
            let Some(tmeta) = topic_meta else {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::UnknownTopicOrPartition,
                ));
                continue;
            };
            let Some(pmeta) = tmeta.partitions.get(&pdata.index) else {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::UnknownTopicOrPartition,
                ));
                continue;
            };
            if pmeta.leader != my_id {
                part_responses.push(produce_err(pdata.index, ResponseError::NotLeaderOrFollower));
                continue;
            }
            if acks == -1 && (pmeta.isr.len() as i32) < min_insync_replicas {
                part_responses.push(produce_err(pdata.index, ResponseError::NotEnoughReplicas));
                continue;
            }

            let raw = pdata.records.unwrap_or_default();
            total_bytes += raw.len();

            let log = match broker.open_or_get_log(topic_name, pdata.index) {
                Ok(l) => l,
                Err(_) => {
                    part_responses.push(produce_err(pdata.index, ResponseError::KafkaStorageError));
                    continue;
                }
            };

            let single_isr = pmeta.isr.len() <= 1;
            match log.append_client_batches(&raw, pmeta.leader_epoch, single_isr) {
                Ok(res) => {
                    broker
                        .metrics
                        .produce_records_total
                        .inc_by(res.record_count.max(0) as u64);
                    broker.metrics.produce_bytes_total.inc_by(raw.len() as u64);

                    let target_leo = res.last_offset + 1;
                    if acks == -1 && !single_isr && !res.duplicate {
                        pending_acks.push((
                            t_idx,
                            p_idx,
                            topic_name.to_string(),
                            pdata.index,
                            target_leo,
                            min_insync_replicas,
                        ));
                    }

                    part_responses.push(
                        PartitionProduceResponse::default()
                            .with_index(pdata.index)
                            .with_error_code(0)
                            .with_base_offset(res.base_offset)
                            .with_log_append_time_ms(res.log_append_time)
                            .with_log_start_offset(res.log_start_offset),
                    );
                }
                Err(e) => {
                    part_responses.push(produce_err(pdata.index, e.to_kafka_error()));
                }
            }
        }

        let tid = topic_meta
            .map(|t| t.topic_id)
            .unwrap_or(topic_data.topic_id);
        let resp_name = if !topic_data.name.is_empty() {
            topic_data.name
        } else {
            TopicName::from(StrBytes::from_string(topic_name.to_string()))
        };
        topic_responses.push(
            TopicProduceResponse::default()
                .with_name(resp_name)
                .with_topic_id(tid)
                .with_partition_responses(part_responses),
        );
    }

    // Wait for ISR replication on `acks = -1` replicated partitions until HW reaches target LEO or timeout.
    if !pending_acks.is_empty() {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        for (t_idx, p_idx, topic_name, pid, target_leo, min_isr) in pending_acks {
            let Ok(log) = broker.open_or_get_log(&topic_name, pid) else {
                continue;
            };
            let notify = log.notifier();
            loop {
                if log.high_watermark() >= target_leo {
                    break;
                }
                let isr_len = broker.raft.with_metadata(|m| {
                    m.topics
                        .get(&topic_name)
                        .and_then(|t| t.partitions.get(&pid))
                        .map(|p| p.isr.len() as i32)
                        .unwrap_or(0)
                });
                if isr_len < min_isr {
                    topic_responses[t_idx].partition_responses[p_idx].error_code =
                        ResponseError::NotEnoughReplicasAfterAppend.code();
                    break;
                }
                if isr_len <= 1 {
                    log.set_high_watermark(target_leo);
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    topic_responses[t_idx].partition_responses[p_idx].error_code =
                        ResponseError::RequestTimedOut.code();
                    break;
                }
                let _ = tokio::time::timeout(deadline - now, notify.notified()).await;
            }
        }
    }

    let throttle_ms = broker.quotas.record_and_throttle(
        &meta.client_quotas,
        &ctx.principal.name,
        &ctx.client_id,
        "producer_byte_rate",
        total_bytes,
    );

    ProduceResponse::default()
        .with_responses(topic_responses)
        .with_throttle_time_ms(throttle_ms)
}

fn produce_err(index: i32, err: ResponseError) -> PartitionProduceResponse {
    PartitionProduceResponse::default()
        .with_index(index)
        .with_error_code(err.code())
        .with_base_offset(-1)
        .with_log_append_time_ms(-1)
        .with_log_start_offset(-1)
}

struct ParsedSingleFetch {
    correlation_id: i32,
    client_id: Option<Range<usize>>,
    min_bytes: i32,
    max_bytes: i32,
    session_id: i32,
    session_epoch: i32,
    topic_name: Range<usize>,
    topic_id: Uuid,
    partition: i32,
    current_leader_epoch: i32,
    fetch_offset: i64,
    log_start_offset: i64,
    partition_max_bytes: i32,
}

/// Parse a client `FetchRequest` (v4..=v18) without allocating when it targets a single topic,
/// single partition, `ReadUncommitted`, empty `forgotten_topics_data`, and steady-state incremental
/// or sessionless fetch. Returns `Ok(None)` to fall back to the full `FetchRequest::decode` path.
fn parse_single_fetch_fast(
    buf: &[u8],
    api_version: i16,
    req_header_ver: i16,
) -> anyhow::Result<Option<ParsedSingleFetch>> {
    if !(4..=18).contains(&api_version) {
        return Ok(None);
    }
    let mut r = SliceReader::new(buf);
    let _api_key = r.read_i16()?;
    let _api_ver = r.read_i16()?;
    let correlation_id = r.read_i32()?;
    // RequestHeader client_id is always NullableString (i16 length) even in header v2.
    let client_id = r.read_nullable_string(false)?;
    if req_header_ver >= 2 {
        r.skip_tagged_fields()?;
    }

    let flexible = api_version >= 12;
    let replica_id = if api_version <= 14 { r.read_i32()? } else { -1 };
    if replica_id >= 0 {
        return Ok(None);
    }
    let _max_wait_ms = r.read_i32()?;
    let min_bytes = r.read_i32()?;
    let max_bytes = r.read_i32()?;
    let isolation_level = r.read_i8()?;
    if isolation_level != 0 {
        return Ok(None);
    }
    let (session_id, session_epoch) = if api_version >= 7 {
        (r.read_i32()?, r.read_i32()?)
    } else {
        (0, -1)
    };
    // Only handle sessionless fetches or steady-state incremental fetches in the fast path.
    if api_version >= 7
        && !(session_id == 0 && session_epoch < 0)
        && !(session_id > 0 && session_epoch > 0)
    {
        return Ok(None);
    }

    let topic_count = r.read_array_len(flexible)?;
    if topic_count != 1 {
        return Ok(None);
    }
    let topic_name = if api_version <= 12 {
        r.read_string(flexible)?
    } else {
        0..0
    };
    let topic_id = if api_version >= 13 {
        let range = r.take(16)?;
        Uuid::from_slice(&buf[range])?
    } else {
        Uuid::nil()
    };
    let part_count = r.read_array_len(flexible)?;
    if part_count != 1 {
        return Ok(None);
    }
    let partition = r.read_i32()?;
    let current_leader_epoch = if api_version >= 9 { r.read_i32()? } else { -1 };
    let fetch_offset = r.read_i64()?;
    if api_version >= 12 {
        let _last_fetched_epoch = r.read_i32()?;
    }
    let log_start_offset = if api_version >= 5 { r.read_i64()? } else { -1 };
    let partition_max_bytes = r.read_i32()?;
    if flexible {
        r.skip_tagged_fields()?; // partition tagged fields
        r.skip_tagged_fields()?; // topic tagged fields
    }

    if api_version >= 7 {
        let forgotten_count = r.read_array_len(flexible)?;
        if forgotten_count != 0 {
            return Ok(None);
        }
    }
    if api_version >= 11 {
        let _rack_id = r.read_string(flexible)?;
    }
    if flexible {
        let num_tags = r.read_uvarint()?;
        for _ in 0..num_tags {
            let tag = r.read_uvarint()?;
            let size = r.read_uvarint()? as usize;
            if tag == 1 {
                // Tag 1 is `replica_state` (v15+), which could indicate a follower fetch.
                return Ok(None);
            }
            r.take(size)?;
        }
    }

    Ok(Some(ParsedSingleFetch {
        correlation_id,
        client_id,
        min_bytes,
        max_bytes,
        session_id,
        session_epoch,
        topic_name,
        topic_id,
        partition,
        current_leader_epoch,
        fetch_offset,
        log_start_offset,
        partition_max_bytes,
    }))
}

/// Zero-allocation fast path for steady-state single-topic, single-partition client `Fetch` RPCs
/// when records are immediately available in a single segment.
///
/// Returns `Ok(Some(plan))` if fully handled without mutating or falling back; returns `Ok(None)`
/// without mutating session state so the caller can run the general `FetchRequest::decode` path.
pub fn try_handle_fetch_fast(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    api_version: i16,
    req_header_ver: i16,
    raw_frame: &[u8],
    fetch_hdr_buf: &mut [u8; 256],
) -> anyhow::Result<Option<SingleFetchWirePlan>> {
    let Some(parsed) = parse_single_fetch_fast(raw_frame, api_version, req_header_ver)? else {
        return Ok(None);
    };

    conn.ensure_metadata(broker);
    let meta = &conn
        .cached_meta
        .as_ref()
        .expect("cached_meta initialized by ensure_metadata")
        .1;

    let raw_name = if parsed.topic_name.is_empty() {
        ""
    } else {
        std::str::from_utf8(&raw_frame[parsed.topic_name.clone()])?
    };
    let tmeta = if !raw_name.is_empty() {
        match meta.topics.get(raw_name) {
            Some(t) => t,
            None => return Ok(None),
        }
    } else if !parsed.topic_id.is_nil() {
        match meta.topic_by_id(&parsed.topic_id) {
            Some(t) => t,
            None => return Ok(None),
        }
    } else {
        return Ok(None);
    };

    let topic_name = tmeta.name.as_str();
    if api_version <= 12 && topic_name.len() > 128 {
        return Ok(None);
    }

    if !broker.authorize(
        &conn.principal,
        &conn.client_host,
        ResourceType::Topic,
        topic_name,
        AclOperation::Read,
    ) {
        return Ok(None);
    }

    let Some(pmeta) = tmeta.partitions.get(&parsed.partition) else {
        return Ok(None);
    };
    if pmeta.leader != broker.config.broker_id {
        return Ok(None);
    }
    if parsed.current_leader_epoch >= 0 && parsed.current_leader_epoch != pmeta.leader_epoch {
        return Ok(None);
    }

    let max_bytes = if parsed.max_bytes > 0 {
        parsed.max_bytes as usize
    } else {
        10 * 1024 * 1024
    };
    let min_bytes = parsed.min_bytes.max(1) as usize;
    let part_budget = if parsed.partition_max_bytes > 0 {
        (parsed.partition_max_bytes as usize).min(max_bytes.max(1))
    } else {
        max_bytes
    };

    let Ok(log) = conn
        .cached_logs
        .get_or_open(broker, topic_name, parsed.partition)
    else {
        return Ok(None);
    };

    let Ok(SingleSliceRead::Single {
        slice: Some(slice),
        high_watermark,
        last_stable_offset,
        log_start_offset,
    }) = log.read_single_slice(parsed.fetch_offset, part_budget, true)
    else {
        return Ok(None);
    };

    if slice.len < min_bytes {
        return Ok(None);
    }

    // All read checks succeeded and data is ready; now advance incremental KIP-227 session
    // in place (zero allocation). Only `Some(Ok(()))` advances session epoch.
    let resp_session_id = if api_version >= 7 && parsed.session_id > 0 && parsed.session_epoch > 0 {
        let part_state = CachedFetchPartition {
            fetch_offset: parsed.fetch_offset,
            current_leader_epoch: parsed.current_leader_epoch,
            log_start_offset: parsed.log_start_offset,
            partition_max_bytes: parsed.partition_max_bytes,
        };
        match broker.fetch_sessions.try_update_single_incremental(
            parsed.session_id,
            parsed.session_epoch,
            topic_name,
            parsed.topic_id,
            parsed.partition,
            &part_state,
        ) {
            Some(Ok(())) => parsed.session_id,
            _ => return Ok(None),
        }
    } else {
        0
    };

    let throttle_ms = if meta.client_quotas.is_empty() {
        0
    } else {
        let client_id = match parsed.client_id {
            Some(r) => std::str::from_utf8(&raw_frame[r]).unwrap_or(""),
            None => "",
        };
        broker.quotas.record_and_throttle(
            &meta.client_quotas,
            &conn.principal.name,
            client_id,
            "consumer_byte_rate",
            slice.len,
        )
    };

    let plan = encode_single_fetch_fast(
        fetch_hdr_buf,
        api_version,
        parsed.correlation_id,
        throttle_ms,
        resp_session_id,
        topic_name,
        tmeta.topic_id,
        parsed.partition,
        high_watermark,
        last_stable_offset,
        log_start_offset,
        slice,
    )?;

    Ok(Some(plan))
}

pub async fn handle_fetch_plan(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    ctx: &RequestContext,
    req: FetchRequest,
) -> anyhow::Result<FetchWirePlan> {
    let replica_id = if ctx.api_version >= 15 {
        req.replica_state.replica_id.0
    } else {
        req.replica_id.0
    };
    let is_follower = replica_id >= 0;
    let isolation = IsolationLevel::from_i8(req.isolation_level);
    let max_bytes = if req.max_bytes > 0 {
        req.max_bytes as usize
    } else {
        10 * 1024 * 1024
    };
    let min_bytes = req.min_bytes.max(1) as usize;
    let max_wait_ms = req.max_wait_ms.clamp(0, 30_000) as u64;

    conn.ensure_metadata(broker);
    let meta_ref = &conn
        .cached_meta
        .as_ref()
        .expect("cached_meta initialized by ensure_metadata")
        .1;

    // Flatten requested partitions and resolve KIP-227 fetch session (for client fetches).
    let mut requested_list = Vec::with_capacity(req.topics.len());
    for topic in &req.topics {
        let resolved_name = if !topic.topic.is_empty() {
            topic.topic.0.clone()
        } else if !topic.topic_id.is_nil() {
            meta_ref
                .topic_ids
                .get(&topic.topic_id)
                .map(|s| StrBytes::from_string(s.clone()))
                .unwrap_or_default()
        } else {
            StrBytes::default()
        };
        for part in &topic.partitions {
            requested_list.push((
                FetchPartitionKey {
                    topic: resolved_name.clone(),
                    topic_id: topic.topic_id,
                    partition: part.partition,
                },
                CachedFetchPartition {
                    fetch_offset: part.fetch_offset,
                    current_leader_epoch: part.current_leader_epoch,
                    log_start_offset: part.log_start_offset,
                    partition_max_bytes: part.partition_max_bytes,
                },
            ));
        }
    }

    let forgotten: Vec<FetchPartitionKey> = if req.forgotten_topics_data.is_empty() {
        Vec::new()
    } else {
        req.forgotten_topics_data
            .iter()
            .flat_map(|ft| {
                let name = if !ft.topic.is_empty() {
                    ft.topic.0.clone()
                } else if !ft.topic_id.is_nil() {
                    meta_ref
                        .topic_ids
                        .get(&ft.topic_id)
                        .map(|s| StrBytes::from_string(s.clone()))
                        .unwrap_or_default()
                } else {
                    StrBytes::default()
                };
                ft.partitions.iter().map(move |&p| FetchPartitionKey {
                    topic: name.clone(),
                    topic_id: ft.topic_id,
                    partition: p,
                })
            })
            .collect()
    };

    let (session_id, is_incremental, effective_partitions) = if !is_follower && ctx.api_version >= 7
    {
        match broker.fetch_sessions.process(
            req.session_id,
            req.session_epoch,
            requested_list,
            &forgotten,
        ) {
            Ok(resolved) => (
                resolved.session_id,
                resolved.is_incremental,
                resolved.partitions,
            ),
            Err(err) => {
                return encode_fetch_wire_plan(
                    ctx.api_version,
                    ctx.correlation_id,
                    0,
                    err.code(),
                    0,
                    Vec::new(),
                );
            }
        }
    } else {
        (0, false, requested_list)
    };

    // Perform first read attempt.
    let (mut responses, mut total_record_bytes, mut has_error) = execute_fetch_pass(
        broker,
        meta_ref,
        &mut conn.cached_logs,
        ctx,
        &effective_partitions,
        isolation,
        is_follower,
        max_bytes,
        replica_id,
    );

    // Fetch Purgatory: if bytes < min_bytes and no errors and max_wait_ms > 0, await partition notify.
    if total_record_bytes < min_bytes && !has_error && max_wait_ms > 0 {
        let mut waiters: Vec<Arc<tokio::sync::Notify>> =
            Vec::with_capacity(effective_partitions.len());
        for (key, _) in &effective_partitions {
            let topic_name = if !key.topic.is_empty() {
                Some(key.topic.as_str())
            } else if !key.topic_id.is_nil() {
                meta_ref.topic_ids.get(&key.topic_id).map(String::as_str)
            } else {
                None
            };
            if let Some(name) = topic_name
                && let Ok(log) = conn.cached_logs.get_or_open(broker, name, key.partition)
            {
                waiters.push(log.notifier());
            }
        }
        if !waiters.is_empty() {
            let deadline = Instant::now() + Duration::from_millis(max_wait_ms);
            loop {
                let now = Instant::now();
                if now >= deadline {
                    break;
                }
                let remaining = deadline - now;
                let woke = if waiters.len() == 1 {
                    tokio::time::timeout(remaining, waiters[0].notified())
                        .await
                        .is_ok()
                } else {
                    let mut futs = Vec::with_capacity(waiters.len());
                    for w in &waiters {
                        futs.push(Box::pin(w.notified()));
                    }
                    tokio::time::timeout(remaining, futures::future::select_all(futs))
                        .await
                        .is_ok()
                };
                if !woke {
                    break;
                }
                conn.ensure_metadata(broker);
                let fresh_meta = &conn
                    .cached_meta
                    .as_ref()
                    .expect("cached_meta initialized by ensure_metadata")
                    .1;
                let pass = execute_fetch_pass(
                    broker,
                    fresh_meta,
                    &mut conn.cached_logs,
                    ctx,
                    &effective_partitions,
                    isolation,
                    is_follower,
                    max_bytes,
                    replica_id,
                );
                responses = pass.0;
                total_record_bytes = pass.1;
                has_error = pass.2;
                if total_record_bytes >= min_bytes || has_error {
                    break;
                }
            }
        }
    }

    // For incremental fetch sessions (KIP-227), omit unchanged empty/error-free partitions.
    if is_incremental {
        responses.retain_mut(|t| {
            t.partitions
                .retain(|p| p.error_code != 0 || p.has_records());
            !t.partitions.is_empty()
        });
    }

    let throttle_ms = {
        let meta = &conn
            .cached_meta
            .as_ref()
            .expect("cached_meta initialized by ensure_metadata")
            .1;
        if is_follower || meta.client_quotas.is_empty() {
            0
        } else {
            broker.quotas.record_and_throttle(
                &meta.client_quotas,
                &ctx.principal.name,
                &ctx.client_id,
                "consumer_byte_rate",
                total_record_bytes,
            )
        }
    };

    encode_fetch_wire_plan(
        ctx.api_version,
        ctx.correlation_id,
        throttle_ms,
        0,
        session_id,
        responses,
    )
}

#[allow(clippy::too_many_arguments)]
fn execute_fetch_pass(
    broker: &Arc<BrokerState>,
    meta: &jocko_raft::ClusterMetadata,
    cached_logs: &mut ConnectionLogCache,
    ctx: &RequestContext,
    partitions: &[(FetchPartitionKey, CachedFetchPartition)],
    isolation: IsolationLevel,
    is_follower: bool,
    max_bytes: usize,
    replica_id: i32,
) -> (Vec<FetchTopicPlan>, usize, bool) {
    let my_id = broker.config.broker_id;

    let mut responses: Vec<FetchTopicPlan> = Vec::with_capacity(1);
    let mut total_bytes = 0usize;
    let mut has_error = false;

    for (key, fpart) in partitions {
        let (topic_name, topic_id, tmeta_opt) = if !key.topic.is_empty() {
            let tm = meta.topics.get(key.topic.as_str());
            let tid = tm.map(|t| t.topic_id).unwrap_or(key.topic_id);
            (key.topic.clone(), tid, tm)
        } else if !key.topic_id.is_nil() {
            if let Some(tm) = meta.topic_by_id(&key.topic_id) {
                (
                    StrBytes::from_string(tm.name.clone()),
                    tm.topic_id,
                    Some(tm),
                )
            } else {
                (StrBytes::default(), key.topic_id, None)
            }
        } else {
            (StrBytes::default(), Uuid::nil(), None)
        };

        let pdata = if !is_follower
            && !topic_name.is_empty()
            && !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Topic,
                topic_name.as_str(),
                AclOperation::Read,
            ) {
            has_error = true;
            fetch_part_err(key.partition, ResponseError::TopicAuthorizationFailed)
        } else if let Some(tmeta) = tmeta_opt {
            if let Some(pmeta) = tmeta.partitions.get(&key.partition) {
                if pmeta.leader != my_id {
                    has_error = true;
                    fetch_part_err(key.partition, ResponseError::NotLeaderOrFollower)
                } else if fpart.current_leader_epoch >= 0
                    && fpart.current_leader_epoch < pmeta.leader_epoch
                {
                    has_error = true;
                    fetch_part_err(key.partition, ResponseError::FencedLeaderEpoch)
                } else if fpart.current_leader_epoch > pmeta.leader_epoch {
                    has_error = true;
                    fetch_part_err(key.partition, ResponseError::UnknownLeaderEpoch)
                } else if let Ok(log) =
                    cached_logs.get_or_open(broker, topic_name.as_str(), key.partition)
                {
                    if is_follower {
                        broker.record_follower_fetch(
                            topic_name.as_str(),
                            key.partition,
                            replica_id,
                            fpart.fetch_offset,
                            log.log_end_offset(),
                        );
                    }
                    let remaining_budget = max_bytes.saturating_sub(total_bytes);
                    let part_budget = if fpart.partition_max_bytes > 0 {
                        (fpart.partition_max_bytes as usize).min(remaining_budget.max(1))
                    } else {
                        remaining_budget
                    };
                    let allow_oversize = total_bytes == 0;
                    match log.read_slices(
                        fpart.fetch_offset,
                        part_budget,
                        isolation,
                        is_follower,
                        allow_oversize,
                    ) {
                        Ok(res) => {
                            total_bytes += res.total_bytes;
                            let aborted =
                                if isolation == IsolationLevel::ReadCommitted && !is_follower {
                                    Some(
                                        res.aborted_transactions
                                            .into_iter()
                                            .map(|a| {
                                                WireAbortedTxn::default()
                                                    .with_producer_id(a.producer_id.into())
                                                    .with_first_offset(a.first_offset)
                                            })
                                            .collect(),
                                    )
                                } else {
                                    None
                                };
                            let records = if res.total_bytes == 0 {
                                PartitionRecordsPlan::Empty
                            } else {
                                PartitionRecordsPlan::Slices {
                                    slices: res.slices,
                                    total_bytes: res.total_bytes,
                                }
                            };
                            FetchPartitionPlan {
                                partition_index: key.partition,
                                error_code: 0,
                                high_watermark: res.high_watermark,
                                last_stable_offset: res.last_stable_offset,
                                log_start_offset: res.log_start_offset,
                                aborted_transactions: aborted,
                                records,
                            }
                        }
                        Err(e) => {
                            has_error = true;
                            FetchPartitionPlan {
                                partition_index: key.partition,
                                error_code: e.to_kafka_error().code(),
                                high_watermark: log.high_watermark(),
                                last_stable_offset: log.last_stable_offset(),
                                log_start_offset: log.log_start_offset(),
                                aborted_transactions: Some(Vec::new()),
                                records: PartitionRecordsPlan::Empty,
                            }
                        }
                    }
                } else {
                    has_error = true;
                    fetch_part_err(key.partition, ResponseError::KafkaStorageError)
                }
            } else {
                has_error = true;
                fetch_part_err(key.partition, ResponseError::UnknownTopicOrPartition)
            }
        } else {
            has_error = true;
            let err = if key.topic.is_empty() && !key.topic_id.is_nil() {
                ResponseError::UnknownTopicId
            } else {
                ResponseError::UnknownTopicOrPartition
            };
            fetch_part_err(key.partition, err)
        };

        if let Some(existing) = responses
            .iter_mut()
            .find(|t| t.topic_id == topic_id && t.topic.as_str() == topic_name.as_str())
        {
            existing.partitions.push(pdata);
        } else {
            let mut parts = Vec::with_capacity(partitions.len());
            parts.push(pdata);
            responses.push(FetchTopicPlan {
                topic: topic_name,
                topic_id,
                partitions: parts,
            });
        }
    }

    (responses, total_bytes, has_error)
}

fn fetch_part_err(partition: i32, err: ResponseError) -> FetchPartitionPlan {
    FetchPartitionPlan {
        partition_index: partition,
        error_code: err.code(),
        high_watermark: -1,
        last_stable_offset: -1,
        log_start_offset: -1,
        aborted_transactions: Some(Vec::new()),
        records: PartitionRecordsPlan::Empty,
    }
}

pub fn handle_list_offsets(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: ListOffsetsRequest,
) -> ListOffsetsResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;
    let isolation = IsolationLevel::from_i8(req.isolation_level);

    let mut topic_resps = Vec::with_capacity(req.topics.len());
    for topic in req.topics {
        let tname = topic.name.as_str();
        let authorized = broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            tname,
            AclOperation::Describe,
        );
        let tmeta = meta.topics.get(tname);

        let mut part_resps = Vec::with_capacity(topic.partitions.len());
        for p in topic.partitions {
            if !authorized {
                part_resps.push(
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(ResponseError::TopicAuthorizationFailed.code())
                        .with_offset(-1)
                        .with_timestamp(-1)
                        .with_leader_epoch(-1),
                );
                continue;
            }
            let Some(pmeta) = tmeta.and_then(|t| t.partitions.get(&p.partition_index)) else {
                part_resps.push(
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(ResponseError::UnknownTopicOrPartition.code())
                        .with_offset(-1)
                        .with_timestamp(-1)
                        .with_leader_epoch(-1),
                );
                continue;
            };
            if pmeta.leader != my_id {
                part_resps.push(
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(ResponseError::NotLeaderOrFollower.code())
                        .with_offset(-1)
                        .with_timestamp(-1)
                        .with_leader_epoch(-1),
                );
                continue;
            }
            match broker
                .open_or_get_log(tname, p.partition_index)
                .and_then(|log| log.list_offsets(p.timestamp, isolation).map_err(Into::into))
            {
                Ok((offset, timestamp, epoch)) => {
                    part_resps.push(
                        ListOffsetsPartitionResponse::default()
                            .with_partition_index(p.partition_index)
                            .with_error_code(0)
                            .with_timestamp(timestamp)
                            .with_offset(offset)
                            .with_leader_epoch(if ctx.api_version >= 4 { epoch } else { -1 }),
                    );
                }
                Err(_) => {
                    part_resps.push(
                        ListOffsetsPartitionResponse::default()
                            .with_partition_index(p.partition_index)
                            .with_error_code(ResponseError::KafkaStorageError.code())
                            .with_offset(-1)
                            .with_timestamp(-1)
                            .with_leader_epoch(-1),
                    );
                }
            }
        }

        topic_resps.push(
            ListOffsetsTopicResponse::default()
                .with_name(topic.name)
                .with_partitions(part_resps),
        );
    }

    ListOffsetsResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topic_resps)
}

pub fn handle_offset_for_leader_epoch(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    req: OffsetForLeaderEpochRequest,
) -> OffsetForLeaderEpochResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;

    let mut topic_resps = Vec::with_capacity(req.topics.len());
    for topic in req.topics {
        let tname = topic.topic.as_str();
        let tmeta = meta.topics.get(tname);
        let mut part_resps = Vec::with_capacity(topic.partitions.len());
        for p in topic.partitions {
            let Some(pmeta) = tmeta.and_then(|t| t.partitions.get(&p.partition)) else {
                part_resps.push(
                    EpochEndOffset::default()
                        .with_error_code(ResponseError::UnknownTopicOrPartition.code())
                        .with_partition(p.partition)
                        .with_leader_epoch(-1)
                        .with_end_offset(-1),
                );
                continue;
            };
            if pmeta.leader != my_id {
                part_resps.push(
                    EpochEndOffset::default()
                        .with_error_code(ResponseError::NotLeaderOrFollower.code())
                        .with_partition(p.partition)
                        .with_leader_epoch(-1)
                        .with_end_offset(-1),
                );
                continue;
            }
            if let Ok(log) = broker.open_or_get_log(tname, p.partition) {
                let (epoch, end_offset) = log.offset_for_leader_epoch(p.leader_epoch);
                part_resps.push(
                    EpochEndOffset::default()
                        .with_error_code(0)
                        .with_partition(p.partition)
                        .with_leader_epoch(epoch)
                        .with_end_offset(end_offset),
                );
            } else {
                part_resps.push(
                    EpochEndOffset::default()
                        .with_error_code(ResponseError::KafkaStorageError.code())
                        .with_partition(p.partition)
                        .with_leader_epoch(-1)
                        .with_end_offset(-1),
                );
            }
        }
        topic_resps.push(
            OffsetForLeaderTopicResult::default()
                .with_topic(topic.topic)
                .with_partitions(part_resps),
        );
    }

    OffsetForLeaderEpochResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topic_resps)
}

#[cfg(test)]
mod tests {
    use super::*;
    use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
    use std::fs::{self, File};
    use tempfile::TempDir;

    #[test]
    fn fetch_wire_plan_matches_kafka_protocol_byte_for_byte_all_versions() {
        let tmp = TempDir::new().unwrap();
        let path1 = tmp.path().join("seg1.log");
        let path2 = tmp.path().join("seg2.log");
        let rec1 = b"record-batch-payload-one-0123456789".to_vec();
        let rec2 = b"second-segment-batch-payload-abcdef".to_vec();
        fs::write(&path1, &rec1).unwrap();
        fs::write(&path2, &rec2).unwrap();
        let f1 = Arc::new(File::open(&path1).unwrap());
        let f2 = Arc::new(File::open(&path2).unwrap());

        let tid1 = Uuid::new_v4();
        let tid2 = Uuid::new_v4();

        for version in 4..=17 {
            let session_id = if version >= 7 { 42 } else { 0 };
            let aborted = vec![
                WireAbortedTxn::default()
                    .with_producer_id(77.into())
                    .with_first_offset(10),
            ];
            let mut combined = rec1.clone();
            combined.extend_from_slice(&rec2);

            let plan = encode_fetch_wire_plan(
                version,
                12345,
                5,
                0,
                session_id,
                vec![
                    FetchTopicPlan {
                        topic: StrBytes::from_static_str("orders"),
                        topic_id: tid1,
                        partitions: vec![
                            FetchPartitionPlan {
                                partition_index: 0,
                                error_code: 0,
                                high_watermark: 100,
                                last_stable_offset: 95,
                                log_start_offset: 2,
                                aborted_transactions: Some(aborted.clone()),
                                records: PartitionRecordsPlan::Slices {
                                    slices: vec![
                                        SegmentSlice::new(
                                            Arc::clone(&f1),
                                            path1.clone(),
                                            0,
                                            rec1.len(),
                                            50,
                                        ),
                                        SegmentSlice::new(
                                            Arc::clone(&f2),
                                            path2.clone(),
                                            0,
                                            rec2.len(),
                                            95,
                                        ),
                                    ],
                                    total_bytes: combined.len(),
                                },
                            },
                            FetchPartitionPlan {
                                partition_index: 1,
                                error_code: 0,
                                high_watermark: 10,
                                last_stable_offset: 10,
                                log_start_offset: 0,
                                aborted_transactions: None,
                                records: PartitionRecordsPlan::Empty,
                            },
                        ],
                    },
                    FetchTopicPlan {
                        topic: StrBytes::from_static_str("payments"),
                        topic_id: tid2,
                        partitions: vec![fetch_part_err(0, ResponseError::NotLeaderOrFollower)],
                    },
                ],
            )
            .unwrap();

            let actual = plan.to_framed_bytes().unwrap();

            let expected_resp = FetchResponse::default()
                .with_throttle_time_ms(5)
                .with_error_code(0)
                .with_session_id(session_id)
                .with_responses(vec![
                    FetchableTopicResponse::default()
                        .with_topic(TopicName::from(StrBytes::from_static_str("orders")))
                        .with_topic_id(tid1)
                        .with_partitions(vec![
                            PartitionData::default()
                                .with_partition_index(0)
                                .with_error_code(0)
                                .with_high_watermark(100)
                                .with_last_stable_offset(95)
                                .with_log_start_offset(2)
                                .with_aborted_transactions(Some(aborted))
                                .with_records(Some(Bytes::from(combined))),
                            PartitionData::default()
                                .with_partition_index(1)
                                .with_error_code(0)
                                .with_high_watermark(10)
                                .with_last_stable_offset(10)
                                .with_log_start_offset(0)
                                .with_aborted_transactions(None)
                                .with_records(Some(Bytes::new())),
                        ]),
                    FetchableTopicResponse::default()
                        .with_topic(TopicName::from(StrBytes::from_static_str("payments")))
                        .with_topic_id(tid2)
                        .with_partitions(vec![
                            PartitionData::default()
                                .with_partition_index(0)
                                .with_error_code(ResponseError::NotLeaderOrFollower.code())
                                .with_high_watermark(-1)
                                .with_last_stable_offset(-1)
                                .with_log_start_offset(-1),
                        ]),
                ]);

            let mut expected_payload = BytesMut::new();
            ResponseHeader::default()
                .with_correlation_id(12345)
                .encode(
                    &mut expected_payload,
                    FetchResponse::header_version(version),
                )
                .unwrap();
            expected_resp
                .encode(&mut expected_payload, version)
                .unwrap();
            let mut expected_framed = BytesMut::with_capacity(4 + expected_payload.len());
            expected_framed.put_i32(expected_payload.len() as i32);
            expected_framed.put_slice(&expected_payload);

            assert_eq!(
                actual.as_ref(),
                expected_framed.as_ref(),
                "wire mismatch on FetchResponse v{version}"
            );
        }
    }

    #[test]
    fn parse_produce_frame_ranges_matches_kafka_protocol_all_versions() {
        use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
        use kafka_protocol::messages::{ApiKey, RequestHeader, TransactionalId};

        let tid1 = Uuid::new_v4();
        let tid2 = Uuid::new_v4();
        for version in 3..=13 {
            let hdr_ver = ApiKey::Produce.request_header_version(version);
            let req = ProduceRequest::default()
                .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                    "txn-42",
                ))))
                .with_acks(-1)
                .with_timeout_ms(5000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(if version <= 12 {
                            TopicName::from(StrBytes::from_static_str("orders"))
                        } else {
                            TopicName::default()
                        })
                        .with_topic_id(if version >= 13 { tid1 } else { Uuid::nil() })
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(Bytes::from_static(b"batch-bytes-0"))),
                            PartitionProduceData::default()
                                .with_index(2)
                                .with_records(None),
                        ]),
                    TopicProduceData::default()
                        .with_name(if version <= 12 {
                            TopicName::from(StrBytes::from_static_str("events"))
                        } else {
                            TopicName::default()
                        })
                        .with_topic_id(if version >= 13 { tid2 } else { Uuid::nil() })
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(1)
                                .with_records(Some(Bytes::from_static(b"batch-bytes-1"))),
                        ]),
                ]);
            let hdr = RequestHeader::default()
                .with_request_api_key(ApiKey::Produce as i16)
                .with_request_api_version(version)
                .with_correlation_id(999)
                .with_client_id(Some(StrBytes::from_static_str("bench-client")));

            let mut frame = BytesMut::new();
            hdr.encode(&mut frame, hdr_ver).unwrap();
            req.encode(&mut frame, version).unwrap();

            let ParsedProduce::Multi(parsed) =
                parse_produce_frame(&frame, version, hdr_ver).unwrap()
            else {
                panic!("expected Multi produce frame for v{version}");
            };
            assert_eq!(parsed.correlation_id, 999);
            assert_eq!(
                parsed.client_id.as_ref().map(|r| &frame[r.clone()]),
                Some(b"bench-client".as_slice())
            );
            assert_eq!(
                parsed.transactional_id.as_ref().map(|r| &frame[r.clone()]),
                Some(b"txn-42".as_slice())
            );
            assert_eq!(parsed.acks, -1);
            assert_eq!(parsed.timeout_ms, 5000);
            assert_eq!(parsed.topics.len(), 2);
            if version <= 12 {
                assert_eq!(&frame[parsed.topics[0].name.clone()], b"orders");
                assert_eq!(&frame[parsed.topics[1].name.clone()], b"events");
            } else {
                assert_eq!(parsed.topics[0].topic_id, tid1);
                assert_eq!(parsed.topics[1].topic_id, tid2);
            }
            assert_eq!(parsed.topics[0].partitions[0].index, 0);
            assert_eq!(
                parsed.topics[0].partitions[0]
                    .records
                    .as_ref()
                    .map(|r| &frame[r.clone()]),
                Some(b"batch-bytes-0".as_slice())
            );
            assert_eq!(parsed.topics[0].partitions[1].index, 2);
            assert!(parsed.topics[0].partitions[1].records.is_none());
            assert_eq!(parsed.topics[1].partitions[0].index, 1);
            assert_eq!(
                parsed.topics[1].partitions[0]
                    .records
                    .as_ref()
                    .map(|r| &frame[r.clone()]),
                Some(b"batch-bytes-1".as_slice())
            );
        }
    }

    #[test]
    fn single_produce_parse_and_response_match_kafka_protocol_all_versions() {
        use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
        use kafka_protocol::messages::{ApiKey, RequestHeader, TransactionalId};

        let tid = Uuid::new_v4();
        let mut fast_buf = BytesMut::with_capacity(256);
        for version in 3..=13 {
            let hdr_ver = ApiKey::Produce.request_header_version(version);
            let req = ProduceRequest::default()
                .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                    "txn-single",
                ))))
                .with_acks(-1)
                .with_timeout_ms(3000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(if version <= 12 {
                            TopicName::from(StrBytes::from_static_str("payments"))
                        } else {
                            TopicName::default()
                        })
                        .with_topic_id(if version >= 13 { tid } else { Uuid::nil() })
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(2)
                                .with_records(Some(Bytes::from_static(b"single-batch"))),
                        ]),
                ]);
            let hdr = RequestHeader::default()
                .with_request_api_key(ApiKey::Produce as i16)
                .with_request_api_version(version)
                .with_correlation_id(4242)
                .with_client_id(Some(StrBytes::from_static_str("producer-1")));

            let mut frame = BytesMut::new();
            hdr.encode(&mut frame, hdr_ver).unwrap();
            req.encode(&mut frame, version).unwrap();

            let ParsedProduce::Single(parsed) =
                parse_produce_frame(&frame, version, hdr_ver).unwrap()
            else {
                panic!("expected Single produce frame for v{version}");
            };
            assert_eq!(parsed.correlation_id, 4242);
            assert_eq!(
                parsed.client_id.as_ref().map(|r| &frame[r.clone()]),
                Some(b"producer-1".as_slice())
            );
            assert_eq!(
                parsed.transactional_id.as_ref().map(|r| &frame[r.clone()]),
                Some(b"txn-single".as_slice())
            );
            assert_eq!(parsed.acks, -1);
            assert_eq!(parsed.timeout_ms, 3000);
            if version <= 12 {
                assert_eq!(&frame[parsed.topic_name.clone()], b"payments");
            } else {
                assert_eq!(parsed.topic_id, tid);
            }
            assert_eq!(parsed.partition_index, 2);
            assert_eq!(
                parsed.records.as_ref().map(|r| &frame[r.clone()]),
                Some(b"single-batch".as_slice())
            );

            for &(err_code, base_off, append_ts, start_off, throttle) in &[
                (0i16, 12345i64, -1i64, 100i64, 0i32),
                (3, -1, 1700000000000, -1, 25),
            ] {
                fast_buf.clear();
                append_single_produce_response(
                    &mut fast_buf,
                    version,
                    4242,
                    "payments",
                    tid,
                    2,
                    err_code,
                    base_off,
                    append_ts,
                    start_off,
                    throttle,
                )
                .unwrap();

                let expected_resp = ProduceResponse::default()
                    .with_responses(vec![
                        TopicProduceResponse::default()
                            .with_name(TopicName::from(StrBytes::from_static_str("payments")))
                            .with_topic_id(tid)
                            .with_partition_responses(vec![
                                PartitionProduceResponse::default()
                                    .with_index(2)
                                    .with_error_code(err_code)
                                    .with_base_offset(base_off)
                                    .with_log_append_time_ms(append_ts)
                                    .with_log_start_offset(start_off),
                            ]),
                    ])
                    .with_throttle_time_ms(throttle);

                let resp_hdr = ResponseHeader::default().with_correlation_id(4242);
                let resp_hdr_ver = ApiKey::Produce.response_header_version(version);
                let mut expected_payload = BytesMut::new();
                resp_hdr
                    .encode(&mut expected_payload, resp_hdr_ver)
                    .unwrap();
                expected_resp
                    .encode(&mut expected_payload, version)
                    .unwrap();
                let mut expected_framed = BytesMut::with_capacity(4 + expected_payload.len());
                expected_framed.put_i32(expected_payload.len() as i32);
                expected_framed.put_slice(&expected_payload);

                assert_eq!(
                    fast_buf.as_ref(),
                    expected_framed.as_ref(),
                    "ProduceResponse wire mismatch on v{version} (err_code={err_code})"
                );
            }
        }
    }

    #[test]
    fn single_fetch_fast_parse_and_response_match_kafka_protocol_all_versions() {
        use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
        use kafka_protocol::messages::fetch_response::{FetchableTopicResponse, PartitionData};
        use kafka_protocol::messages::{ApiKey, RequestHeader};
        use std::io::Write;
        use tempfile::NamedTempFile;

        let mut tmp = NamedTempFile::new().unwrap();
        let payload = b"fast-fetch-record-batch-payload-0123456789";
        tmp.write_all(payload).unwrap();
        tmp.flush().unwrap();
        let file = Arc::new(tmp.reopen().unwrap());
        let tid = Uuid::new_v4();

        for version in 4..=18 {
            let req_hdr_ver = ApiKey::Fetch.request_header_version(version);
            let session_id = if version >= 7 { 77 } else { 0 };
            let session_epoch = if version >= 7 { 5 } else { -1 };
            let req = FetchRequest::default()
                .with_replica_id((-1).into())
                .with_max_wait_ms(500)
                .with_min_bytes(1)
                .with_max_bytes(1_048_576)
                .with_isolation_level(0)
                .with_session_id(session_id)
                .with_session_epoch(session_epoch)
                .with_topics(vec![
                    FetchTopic::default()
                        .with_topic(if version <= 12 {
                            TopicName::from(StrBytes::from_static_str("events"))
                        } else {
                            TopicName::default()
                        })
                        .with_topic_id(if version >= 13 { tid } else { Uuid::nil() })
                        .with_partitions(vec![
                            FetchPartition::default()
                                .with_partition(2)
                                .with_current_leader_epoch(if version >= 9 { 3 } else { -1 })
                                .with_fetch_offset(100)
                                .with_log_start_offset(if version >= 5 { 10 } else { -1 })
                                .with_partition_max_bytes(524_288),
                        ]),
                ])
                .with_rack_id(StrBytes::from_static_str("us-east-1a"));
            let hdr = RequestHeader::default()
                .with_request_api_key(ApiKey::Fetch as i16)
                .with_request_api_version(version)
                .with_correlation_id(8080)
                .with_client_id(Some(StrBytes::from_static_str("consumer-1")));

            let mut frame = BytesMut::new();
            hdr.encode(&mut frame, req_hdr_ver).unwrap();
            req.encode(&mut frame, version).unwrap();

            let parsed = parse_single_fetch_fast(&frame, version, req_hdr_ver)
                .unwrap()
                .unwrap_or_else(|| panic!("expected fast fetch parse on v{version}"));
            assert_eq!(parsed.correlation_id, 8080);
            assert_eq!(
                parsed.client_id.as_ref().map(|r| &frame[r.clone()]),
                Some(b"consumer-1".as_slice())
            );
            assert_eq!(parsed.min_bytes, 1);
            assert_eq!(parsed.max_bytes, 1_048_576);
            assert_eq!(parsed.session_id, session_id);
            assert_eq!(parsed.session_epoch, session_epoch);
            if version <= 12 {
                assert_eq!(&frame[parsed.topic_name.clone()], b"events");
            } else {
                assert_eq!(parsed.topic_id, tid);
            }
            assert_eq!(parsed.partition, 2);
            assert_eq!(parsed.fetch_offset, 100);
            assert_eq!(parsed.partition_max_bytes, 524_288);

            let slice = SegmentSlice::new(
                Arc::clone(&file),
                tmp.path().to_path_buf(),
                0,
                payload.len(),
                101,
            );
            let mut hdr_buf = [0u8; 256];
            let fast_plan = encode_single_fetch_fast(
                &mut hdr_buf,
                version,
                8080,
                0,
                session_id,
                "events",
                tid,
                2,
                200,
                195,
                10,
                slice,
            )
            .unwrap();
            let actual = fast_plan.to_framed_bytes(&hdr_buf).unwrap();

            let expected_resp = FetchResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(0)
                .with_session_id(session_id)
                .with_responses(vec![
                    FetchableTopicResponse::default()
                        .with_topic(TopicName::from(StrBytes::from_static_str("events")))
                        .with_topic_id(tid)
                        .with_partitions(vec![
                            PartitionData::default()
                                .with_partition_index(2)
                                .with_error_code(0)
                                .with_high_watermark(200)
                                .with_last_stable_offset(195)
                                .with_log_start_offset(10)
                                .with_aborted_transactions(None)
                                .with_preferred_read_replica((-1).into())
                                .with_records(Some(Bytes::from_static(payload))),
                        ]),
                ]);
            let resp_hdr = ResponseHeader::default().with_correlation_id(8080);
            let mut expected_payload = BytesMut::new();
            resp_hdr
                .encode(
                    &mut expected_payload,
                    FetchResponse::header_version(version),
                )
                .unwrap();
            expected_resp
                .encode(&mut expected_payload, version)
                .unwrap();
            let mut expected_framed = BytesMut::with_capacity(4 + expected_payload.len());
            expected_framed.put_i32(expected_payload.len() as i32);
            expected_framed.put_slice(&expected_payload);

            assert_eq!(
                actual.as_ref(),
                expected_framed.as_ref(),
                "SingleFetchWirePlan wire mismatch on v{version}"
            );
        }
    }
}
