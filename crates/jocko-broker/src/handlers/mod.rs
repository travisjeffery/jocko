pub mod admin;
pub mod groups;
pub mod messaging;
pub mod security;
pub mod transactions;

use crate::broker::BrokerState;
use crate::metrics::ConnectionMetrics;
use crate::protocol_versions::{advertised_api_versions, is_supported};
use bytes::{BufMut, Bytes, BytesMut};
use jocko_raft::ClusterMetadata;
use jocko_security::{Principal, SaslMechanism, SaslServerSession, SaslStepOutput};
use jocko_storage::PartitionLog;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddPartitionsToTxnRequest, AlterClientQuotasRequest,
    AlterConfigsRequest, AlterPartitionReassignmentsRequest, AlterUserScramCredentialsRequest,
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, ConsumerGroupDescribeRequest,
    ConsumerGroupHeartbeatRequest, CreateAclsRequest, CreatePartitionsRequest, CreateTopicsRequest,
    DeleteAclsRequest, DeleteGroupsRequest, DeleteRecordsRequest, DeleteTopicsRequest,
    DescribeAclsRequest, DescribeClientQuotasRequest, DescribeClusterRequest,
    DescribeConfigsRequest, DescribeGroupsRequest, DescribeLogDirsRequest,
    DescribeProducersRequest, DescribeQuorumRequest, DescribeTopicPartitionsRequest,
    DescribeTransactionsRequest, DescribeUserScramCredentialsRequest, ElectLeadersRequest,
    EndTxnRequest, FetchRequest, FindCoordinatorRequest, HeartbeatRequest,
    IncrementalAlterConfigsRequest, InitProducerIdRequest, JoinGroupRequest, LeaveGroupRequest,
    ListGroupsRequest, ListOffsetsRequest, ListPartitionReassignmentsRequest,
    ListTransactionsRequest, MetadataRequest, OffsetCommitRequest, OffsetDeleteRequest,
    OffsetFetchRequest, OffsetForLeaderEpochRequest, ProduceRequest, RequestHeader, ResponseHeader,
    SaslAuthenticateRequest, SaslAuthenticateResponse, SaslHandshakeRequest, SaslHandshakeResponse,
    SyncGroupRequest, TxnOffsetCommitRequest, WriteTxnMarkersRequest,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
use std::sync::Arc;
use std::time::Instant;

/// Per-request metadata derived from connection state and `RequestHeader`.
#[derive(Debug, Clone)]
pub struct RequestContext {
    pub client_id: StrBytes,
    pub client_host: StrBytes,
    pub principal: Arc<Principal>,
    pub api_version: i16,
    pub correlation_id: i32,
}

const MAX_CACHED_CONN_LOGS: usize = 16;

/// Lock-free epoch-validated per-connection partition log cache.
pub struct ConnectionLogCache {
    epoch: u64,
    entries: Vec<(String, i32, PartitionLog)>,
}

impl Default for ConnectionLogCache {
    fn default() -> Self {
        Self::new()
    }
}

impl ConnectionLogCache {
    pub fn new() -> Self {
        Self {
            epoch: 0,
            entries: Vec::new(),
        }
    }

    #[inline]
    pub fn get_or_open(
        &mut self,
        broker: &BrokerState,
        topic: &str,
        partition: i32,
    ) -> anyhow::Result<&PartitionLog> {
        let cur_epoch = broker.log_lookup_epoch();
        if self.epoch != cur_epoch {
            self.entries.clear();
            self.epoch = cur_epoch;
        }
        if let Some(pos) = self
            .entries
            .iter()
            .position(|(t, p, _)| *p == partition && t == topic)
        {
            return Ok(&self.entries[pos].2);
        }
        // Load epoch BEFORE opening so any concurrent registration/removal invalidates cleanly.
        let snap_epoch = broker.log_lookup_epoch();
        let log = broker.open_or_get_log(topic, partition)?;
        if snap_epoch != self.epoch {
            self.entries.clear();
            self.epoch = snap_epoch;
        }
        if self.entries.len() >= MAX_CACHED_CONN_LOGS {
            self.entries.remove(0);
        }
        self.entries.push((topic.to_string(), partition, log));
        Ok(&self.entries[self.entries.len() - 1].2)
    }
}

/// Mutable per-connection security, SASL, and lock-free lookup cache state.
pub struct ConnectionState {
    pub client_host: StrBytes,
    pub principal: Arc<Principal>,
    pub authenticated: bool,
    pub sasl_session: Option<SaslServerSession>,
    /// True after `SaslHandshake` v0 (bare SASL frames instead of `SaslAuthenticate` RPCs).
    pub sasl_bare_mode: bool,
    pub cached_meta: Option<(u64, Arc<ClusterMetadata>)>,
    pub cached_logs: ConnectionLogCache,
}

impl ConnectionState {
    pub fn new(client_host: StrBytes, principal: Arc<Principal>, authenticated: bool) -> Self {
        Self {
            client_host,
            principal,
            authenticated,
            sasl_session: None,
            sasl_bare_mode: false,
            cached_meta: None,
            cached_logs: ConnectionLogCache::new(),
        }
    }

    /// Refresh `self.cached_meta` only when the cluster metadata epoch has advanced.
    #[inline]
    pub fn ensure_metadata(&mut self, broker: &BrokerState) {
        let cur_epoch = broker.metadata_epoch();
        if let Some((epoch, _)) = self.cached_meta
            && epoch == cur_epoch
        {
            return;
        }
        let snap = broker.metadata_snapshot();
        self.cached_meta = Some((cur_epoch, snap));
    }
}

/// Outcome of dispatching a single framed Kafka wire request.
pub enum DispatchResult {
    /// Send this framed response payload (already prefixed with the 4-byte Kafka length).
    Reply(Bytes),
    /// Framed response has already been appended directly to the connection's `pending_out` buffer.
    ReplyInPendingOut,
    /// Send a framed `FetchResponse` plan (already length-prefixed; eligible for zero-copy `sendfile`).
    FetchPlan(messaging::FetchWirePlan),
    /// Send a stack-allocated single-slice `FetchResponse` plan (zero heap allocation, `sendfile`).
    FetchFast(messaging::SingleFetchWirePlan),
    /// Produce with `acks == 0` expects NO response on the wire.
    NoReply,
    /// Protocol or authentication error requiring the server to close the connection
    /// (already prefixed with the 4-byte Kafka length).
    CloseWithReply(Bytes),
}

fn frame_bytes(payload: &[u8]) -> anyhow::Result<Bytes> {
    let len =
        i32::try_from(payload.len()).map_err(|_| anyhow::anyhow!("response exceeds i32::MAX"))?;
    let mut out = BytesMut::with_capacity(4 + payload.len());
    out.put_i32(len);
    out.put_slice(payload);
    Ok(out.freeze())
}

fn encode_response<Resp: Encodable + HeaderVersion>(
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
    resp: &Resp,
) -> anyhow::Result<Bytes> {
    // Apache Kafka rule: ApiVersions ALWAYS uses ResponseHeader v0 regardless of request version.
    let header_version = if api_key == ApiKey::ApiVersions {
        0
    } else {
        Resp::header_version(api_version)
    };
    let hdr = ResponseHeader::default().with_correlation_id(correlation_id);
    let payload_len = hdr.compute_size(header_version)? + resp.compute_size(api_version)?;
    let frame_len =
        i32::try_from(payload_len).map_err(|_| anyhow::anyhow!("response exceeds i32::MAX"))?;
    let mut out = BytesMut::with_capacity(4 + payload_len);
    out.put_i32(frame_len);
    hdr.encode(&mut out, header_version)?;
    resp.encode(&mut out, api_version)?;
    debug_assert_eq!(out.len(), 4 + payload_len);
    Ok(out.freeze())
}

/// Dispatch a burst of pipelined `Produce` frames already buffered on a connection, using
/// single-lock vectored `writev` group commit for consecutive frames targeting the same
/// single-ISR partition and falling back cleanly to `dispatch_request` for any remaining frames.
pub async fn dispatch_produce_group(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    conn_metrics: &mut ConnectionMetrics,
    pending_out: &mut BytesMut,
    fetch_hdr_buf: &mut [u8; 256],
    frames: &mut [BytesMut],
    group_results: &mut Vec<jocko_storage::Result<jocko_storage::AppendResult>>,
) -> anyhow::Result<Option<Bytes>> {
    let mut idx = 0usize;
    while idx < frames.len() {
        if frames.len() - idx >= 2 {
            let started = Instant::now();
            if let Some((handled, records, bytes)) = messaging::try_handle_produce_group_mut(
                broker,
                conn,
                &mut frames[idx..],
                pending_out,
                group_results,
            )? {
                let avg_secs = started.elapsed().as_secs_f64() / handled as f64;
                conn_metrics.record_produce_batch(handled, avg_secs, records, bytes);
                idx += handled;
                continue;
            }
        }
        let payload = std::mem::take(&mut frames[idx]);
        match dispatch_request(
            broker,
            conn,
            conn_metrics,
            pending_out,
            fetch_hdr_buf,
            payload,
        )
        .await?
        {
            DispatchResult::Reply(reply) => pending_out.extend_from_slice(&reply),
            DispatchResult::ReplyInPendingOut | DispatchResult::NoReply => {}
            DispatchResult::CloseWithReply(reply) => return Ok(Some(reply)),
            DispatchResult::FetchPlan(_) | DispatchResult::FetchFast(_) => {
                anyhow::bail!("unexpected Fetch result inside Produce group dispatch");
            }
        }
        idx += 1;
    }
    Ok(None)
}

/// Decode and dispatch a single framed Kafka request payload.
pub async fn dispatch_request(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    conn_metrics: &mut ConnectionMetrics,
    pending_out: &mut BytesMut,
    fetch_hdr_buf: &mut [u8; 256],
    mut raw_frame: BytesMut,
) -> anyhow::Result<DispatchResult> {
    // Handle SASL v0 bare framing (after SaslHandshake v0).
    if conn.sasl_bare_mode {
        return handle_bare_sasl_frame(broker, conn, &raw_frame);
    }

    if raw_frame.len() < 8 {
        anyhow::bail!("truncated Kafka request frame ({} bytes)", raw_frame.len());
    }

    let api_key_raw = i16::from_be_bytes([raw_frame[0], raw_frame[1]]);
    let api_version = i16::from_be_bytes([raw_frame[2], raw_frame[3]]);
    let api_key = ApiKey::try_from(api_key_raw)
        .map_err(|_| anyhow::anyhow!("unknown Kafka ApiKey {api_key_raw}"))?;

    // KIP-511: If client sends an unsupported ApiVersions version, respond with v0 UNSUPPORTED_VERSION + supported keys.
    if api_key == ApiKey::ApiVersions && !is_supported(api_key, api_version) {
        let corr_id = i32::from_be_bytes([raw_frame[4], raw_frame[5], raw_frame[6], raw_frame[7]]);
        let resp = ApiVersionsResponse::default()
            .with_error_code(ResponseError::UnsupportedVersion.code())
            .with_api_keys(advertised_api_versions());
        return Ok(DispatchResult::Reply(encode_response(
            ApiKey::ApiVersions,
            0,
            corr_id,
            &resp,
        )?));
    }

    if !is_supported(api_key, api_version) {
        anyhow::bail!("unsupported {:?} version {api_version}", api_key);
    }

    // Enforce SASL authentication before any non-handshake RPC on SASL_* listeners.
    if broker.config.security_protocol.requires_sasl()
        && !conn.authenticated
        && !matches!(
            api_key,
            ApiKey::ApiVersions | ApiKey::SaslHandshake | ApiKey::SaslAuthenticate
        )
    {
        anyhow::bail!(
            "unauthenticated client attempted {:?} on SASL listener",
            api_key
        );
    }

    let req_header_ver = api_key.request_header_version(api_version);

    // Zero-copy mutable fast path for Produce: keep `raw_frame` mutable so RecordBatch v2
    // baseOffset and partitionLeaderEpoch are patched in place without copying the payload.
    if api_key == ApiKey::Produce {
        let started = Instant::now();
        let mut produce_records = 0u64;
        let mut produce_bytes = 0u64;
        let res = match messaging::handle_produce_mut(
            broker,
            conn,
            api_version,
            req_header_ver,
            &mut raw_frame,
            pending_out,
        )
        .await
        {
            Ok(outcome) => {
                produce_records = outcome.records;
                produce_bytes = outcome.bytes;
                if outcome.acks == 0 {
                    Ok(DispatchResult::NoReply)
                } else if let Some(resp) = outcome.fallback_resp {
                    Ok(DispatchResult::Reply(encode_response(
                        ApiKey::Produce,
                        api_version,
                        outcome.correlation_id,
                        &resp,
                    )?))
                } else {
                    Ok(DispatchResult::ReplyInPendingOut)
                }
            }
            Err(e) => Err(e),
        };
        conn_metrics.record_produce(
            res.is_ok(),
            started.elapsed().as_secs_f64(),
            produce_records,
            produce_bytes,
        );
        return res;
    }

    if api_key == ApiKey::Fetch {
        let started = Instant::now();
        match messaging::try_handle_fetch_fast(
            broker,
            conn,
            api_version,
            req_header_ver,
            &raw_frame,
            fetch_hdr_buf,
        ) {
            Ok(Some(plan)) => {
                let fetch_bytes = plan.file_slice.len as u64;
                conn_metrics.record_fetch(true, started.elapsed().as_secs_f64(), fetch_bytes);
                return Ok(DispatchResult::FetchFast(plan));
            }
            Ok(None) => {}
            Err(e) => {
                conn_metrics.record_fetch(false, started.elapsed().as_secs_f64(), 0);
                return Err(e);
            }
        }
    }

    let mut cursor = raw_frame.freeze();
    let header = RequestHeader::decode(&mut cursor, req_header_ver)?;

    let ctx = RequestContext {
        client_id: header.client_id.unwrap_or_default(),
        client_host: conn.client_host.clone(),
        principal: Arc::clone(&conn.principal),
        api_version,
        correlation_id: header.correlation_id,
    };

    let started = Instant::now();
    tracing::debug!(?api_key, api_version, corr = ctx.correlation_id, client = %ctx.client_id, "dispatch");

    let res: anyhow::Result<DispatchResult> = match api_key {
        ApiKey::ApiVersions => {
            let req = ApiVersionsRequest::decode(&mut cursor, api_version)?;
            let resp = messaging::handle_api_versions(&ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::SaslHandshake => {
            let req = SaslHandshakeRequest::decode(&mut cursor, api_version)?;
            handle_sasl_handshake(broker, conn, &ctx, req)
        }
        ApiKey::SaslAuthenticate => {
            let req = SaslAuthenticateRequest::decode(&mut cursor, api_version)?;
            handle_sasl_authenticate(broker, conn, &ctx, req)
        }
        ApiKey::Metadata => {
            let req = MetadataRequest::decode(&mut cursor, api_version)?;
            let resp = messaging::handle_metadata(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::Produce => {
            let req = ProduceRequest::decode(&mut cursor, api_version)?;
            let acks = req.acks;
            let resp = messaging::handle_produce(broker, &ctx, req).await;
            if acks == 0 {
                Ok(DispatchResult::NoReply)
            } else {
                Ok(DispatchResult::Reply(encode_response(
                    api_key,
                    api_version,
                    ctx.correlation_id,
                    &resp,
                )?))
            }
        }
        ApiKey::Fetch => {
            let req = FetchRequest::decode(&mut cursor, api_version)?;
            let plan = messaging::handle_fetch_plan(broker, conn, &ctx, req).await?;
            Ok(DispatchResult::FetchPlan(plan))
        }
        ApiKey::ListOffsets => {
            let req = ListOffsetsRequest::decode(&mut cursor, api_version)?;
            let resp = messaging::handle_list_offsets(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::OffsetForLeaderEpoch => {
            let req = OffsetForLeaderEpochRequest::decode(&mut cursor, api_version)?;
            let resp = messaging::handle_offset_for_leader_epoch(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::FindCoordinator => {
            let req = FindCoordinatorRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_find_coordinator(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::JoinGroup => {
            let req = JoinGroupRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_join_group(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::SyncGroup => {
            let req = SyncGroupRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_sync_group(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::Heartbeat => {
            let req = HeartbeatRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_heartbeat(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::LeaveGroup => {
            let req = LeaveGroupRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_leave_group(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::OffsetCommit => {
            let req = OffsetCommitRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_offset_commit(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::OffsetFetch => {
            let req = OffsetFetchRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_offset_fetch(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeGroups => {
            let req = DescribeGroupsRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_describe_groups(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::ListGroups => {
            let req = ListGroupsRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_list_groups(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DeleteGroups => {
            let req = DeleteGroupsRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_delete_groups(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::OffsetDelete => {
            let req = OffsetDeleteRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_offset_delete(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::ConsumerGroupHeartbeat => {
            let req = ConsumerGroupHeartbeatRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_consumer_group_heartbeat(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::ConsumerGroupDescribe => {
            let req = ConsumerGroupDescribeRequest::decode(&mut cursor, api_version)?;
            let resp = groups::handle_consumer_group_describe(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::InitProducerId => {
            let req = InitProducerIdRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_init_producer_id(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::AddPartitionsToTxn => {
            let req = AddPartitionsToTxnRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_add_partitions_to_txn(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::AddOffsetsToTxn => {
            let req = AddOffsetsToTxnRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_add_offsets_to_txn(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::TxnOffsetCommit => {
            let req = TxnOffsetCommitRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_txn_offset_commit(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::EndTxn => {
            let req = EndTxnRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_end_txn(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::WriteTxnMarkers => {
            let req = WriteTxnMarkersRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_write_txn_markers(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeProducers => {
            let req = DescribeProducersRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_describe_producers(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeTransactions => {
            let req = DescribeTransactionsRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_describe_transactions(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::ListTransactions => {
            let req = ListTransactionsRequest::decode(&mut cursor, api_version)?;
            let resp = transactions::handle_list_transactions(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::CreateTopics => {
            let req = CreateTopicsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_create_topics(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DeleteTopics => {
            let req = DeleteTopicsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_delete_topics(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::CreatePartitions => {
            let req = CreatePartitionsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_create_partitions(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DeleteRecords => {
            let req = DeleteRecordsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_delete_records(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeConfigs => {
            let req = DescribeConfigsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_describe_configs(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::AlterConfigs => {
            let req = AlterConfigsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_alter_configs(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::IncrementalAlterConfigs => {
            let req = IncrementalAlterConfigsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_incremental_alter_configs(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeCluster => {
            let req = DescribeClusterRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_describe_cluster(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeLogDirs => {
            let req = DescribeLogDirsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_describe_log_dirs(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeQuorum => {
            let req = DescribeQuorumRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_describe_quorum(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeTopicPartitions => {
            let req = DescribeTopicPartitionsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_describe_topic_partitions(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::ElectLeaders => {
            let req = ElectLeadersRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_elect_leaders(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::AlterPartitionReassignments => {
            let req = AlterPartitionReassignmentsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_alter_partition_reassignments(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::ListPartitionReassignments => {
            let req = ListPartitionReassignmentsRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_list_partition_reassignments(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeClientQuotas => {
            let req = DescribeClientQuotasRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_describe_client_quotas(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::AlterClientQuotas => {
            let req = AlterClientQuotasRequest::decode(&mut cursor, api_version)?;
            let resp = admin::handle_alter_client_quotas(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::CreateAcls => {
            let req = CreateAclsRequest::decode(&mut cursor, api_version)?;
            let resp = security::handle_create_acls(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeAcls => {
            let req = DescribeAclsRequest::decode(&mut cursor, api_version)?;
            let resp = security::handle_describe_acls(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DeleteAcls => {
            let req = DeleteAclsRequest::decode(&mut cursor, api_version)?;
            let resp = security::handle_delete_acls(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::DescribeUserScramCredentials => {
            let req = DescribeUserScramCredentialsRequest::decode(&mut cursor, api_version)?;
            let resp = security::handle_describe_user_scram_credentials(broker, &ctx, req);
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        ApiKey::AlterUserScramCredentials => {
            let req = AlterUserScramCredentialsRequest::decode(&mut cursor, api_version)?;
            let resp = security::handle_alter_user_scram_credentials(broker, &ctx, req).await;
            Ok(DispatchResult::Reply(encode_response(
                api_key,
                api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        other => anyhow::bail!("unimplemented Kafka ApiKey {:?}", other),
    };

    match api_key {
        ApiKey::Fetch => {
            let fetch_bytes = match &res {
                Ok(DispatchResult::FetchPlan(plan)) => plan.file_bytes as u64,
                _ => 0,
            };
            conn_metrics.record_fetch(res.is_ok(), started.elapsed().as_secs_f64(), fetch_bytes);
        }
        other => {
            conn_metrics.record_other(other, res.is_ok(), started.elapsed().as_secs_f64());
        }
    }

    res
}

fn handle_sasl_handshake(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    ctx: &RequestContext,
    req: SaslHandshakeRequest,
) -> anyhow::Result<DispatchResult> {
    let enabled: Vec<StrBytes> = broker
        .config
        .sasl_mechanisms
        .iter()
        .map(|m| StrBytes::from_static_str(m.as_str()))
        .collect();

    let requested = SaslMechanism::parse(req.mechanism.as_str());
    match requested {
        Ok(mech) if broker.config.sasl_mechanisms.contains(&mech) => {
            conn.sasl_session = Some(SaslServerSession::new(mech));
            conn.sasl_bare_mode = ctx.api_version == 0;
            let resp = SaslHandshakeResponse::default()
                .with_error_code(0)
                .with_mechanisms(enabled);
            Ok(DispatchResult::Reply(encode_response(
                ApiKey::SaslHandshake,
                ctx.api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        _ => {
            let resp = SaslHandshakeResponse::default()
                .with_error_code(ResponseError::UnsupportedSaslMechanism.code())
                .with_mechanisms(enabled);
            Ok(DispatchResult::CloseWithReply(encode_response(
                ApiKey::SaslHandshake,
                ctx.api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
    }
}

fn handle_sasl_authenticate(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    ctx: &RequestContext,
    req: SaslAuthenticateRequest,
) -> anyhow::Result<DispatchResult> {
    let Some(session) = conn.sasl_session.as_mut() else {
        let resp = SaslAuthenticateResponse::default()
            .with_error_code(ResponseError::IllegalSaslState.code())
            .with_error_message(Some(StrBytes::from_static_str(
                "SaslAuthenticate received before SaslHandshake",
            )));
        return Ok(DispatchResult::CloseWithReply(encode_response(
            ApiKey::SaslAuthenticate,
            ctx.api_version,
            ctx.correlation_id,
            &resp,
        )?));
    };

    let creds = broker.credential_lookup();
    match session.step(&req.auth_bytes, &creds) {
        Ok(SaslStepOutput::Continue(challenge)) => {
            let resp = SaslAuthenticateResponse::default()
                .with_error_code(0)
                .with_auth_bytes(Bytes::from(challenge))
                .with_session_lifetime_ms(0);
            Ok(DispatchResult::Reply(encode_response(
                ApiKey::SaslAuthenticate,
                ctx.api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        Ok(SaslStepOutput::Complete {
            principal,
            final_response,
        }) => {
            conn.principal = Arc::new(principal);
            conn.authenticated = true;
            conn.sasl_session = None;
            let resp = SaslAuthenticateResponse::default()
                .with_error_code(0)
                .with_auth_bytes(Bytes::from(final_response))
                .with_session_lifetime_ms(0);
            Ok(DispatchResult::Reply(encode_response(
                ApiKey::SaslAuthenticate,
                ctx.api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
        Err(e) => {
            let resp = SaslAuthenticateResponse::default()
                .with_error_code(ResponseError::SaslAuthenticationFailed.code())
                .with_error_message(Some(StrBytes::from_string(e.to_string())));
            Ok(DispatchResult::CloseWithReply(encode_response(
                ApiKey::SaslAuthenticate,
                ctx.api_version,
                ctx.correlation_id,
                &resp,
            )?))
        }
    }
}

fn handle_bare_sasl_frame(
    broker: &Arc<BrokerState>,
    conn: &mut ConnectionState,
    raw: &[u8],
) -> anyhow::Result<DispatchResult> {
    let Some(session) = conn.sasl_session.as_mut() else {
        anyhow::bail!("bare SASL frame received without active SASL session");
    };
    let creds = broker.credential_lookup();
    match session.step(raw, &creds) {
        Ok(SaslStepOutput::Continue(challenge)) => {
            Ok(DispatchResult::Reply(frame_bytes(&challenge)?))
        }
        Ok(SaslStepOutput::Complete {
            principal,
            final_response,
        }) => {
            conn.principal = Arc::new(principal);
            conn.authenticated = true;
            conn.sasl_session = None;
            conn.sasl_bare_mode = false;
            Ok(DispatchResult::Reply(frame_bytes(&final_response)?))
        }
        Err(e) => anyhow::bail!("SASL authentication failed: {e}"),
    }
}
