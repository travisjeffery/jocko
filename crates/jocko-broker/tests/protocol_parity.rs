use bytes::{BufMut, Bytes, BytesMut};
use indexmap::IndexMap;
use jocko_broker::{Broker, BrokerConfig, send_kafka_rpc};
use jocko_security::{
    AclOperation, AclPermissionType, AuthorizerConfig, PatternType, ResourceType, SaslMechanism,
    SecurityProtocol, TlsConfig,
};
use jocko_storage::{EARLIEST_TIMESTAMP, LATEST_TIMESTAMP, encode_simple_batch, now_epoch_ms};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_offsets_to_txn_request::AddOffsetsToTxnRequest;
use kafka_protocol::messages::add_partitions_to_txn_request::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnTopic,
};
use kafka_protocol::messages::alter_client_quotas_request::{
    AlterClientQuotasRequest, EntityData, EntryData, OpData,
};
use kafka_protocol::messages::alter_user_scram_credentials_request::{
    AlterUserScramCredentialsRequest, ScramCredentialUpsertion,
};
use kafka_protocol::messages::consumer_group_describe_request::ConsumerGroupDescribeRequest;
use kafka_protocol::messages::consumer_group_heartbeat_request::ConsumerGroupHeartbeatRequest;
use kafka_protocol::messages::create_acls_request::{AclCreation, CreateAclsRequest};
use kafka_protocol::messages::create_partitions_request::{
    CreatePartitionsRequest, CreatePartitionsTopic,
};
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreateTopicsRequest};
use kafka_protocol::messages::delete_acls_request::{DeleteAclsFilter, DeleteAclsRequest};
use kafka_protocol::messages::delete_groups_request::DeleteGroupsRequest;
use kafka_protocol::messages::delete_records_request::{
    DeleteRecordsPartition, DeleteRecordsRequest, DeleteRecordsTopic,
};
use kafka_protocol::messages::delete_topics_request::{DeleteTopicState, DeleteTopicsRequest};
use kafka_protocol::messages::describe_acls_request::DescribeAclsRequest;
use kafka_protocol::messages::describe_client_quotas_request::DescribeClientQuotasRequest;
use kafka_protocol::messages::describe_cluster_request::DescribeClusterRequest;
use kafka_protocol::messages::describe_configs_request::{
    DescribeConfigsRequest, DescribeConfigsResource,
};
use kafka_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use kafka_protocol::messages::describe_log_dirs_request::DescribeLogDirsRequest;
use kafka_protocol::messages::describe_producers_request::{
    DescribeProducersRequest, TopicRequest as DescProdTopic,
};
use kafka_protocol::messages::describe_quorum_request::DescribeQuorumRequest;
use kafka_protocol::messages::describe_topic_partitions_request::{
    DescribeTopicPartitionsRequest, TopicRequest as DescTpTopic,
};
use kafka_protocol::messages::describe_transactions_request::DescribeTransactionsRequest;
use kafka_protocol::messages::describe_user_scram_credentials_request::DescribeUserScramCredentialsRequest;
use kafka_protocol::messages::end_txn_request::EndTxnRequest;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use kafka_protocol::messages::find_coordinator_request::FindCoordinatorRequest;
use kafka_protocol::messages::heartbeat_request::HeartbeatRequest;
use kafka_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource as IncAlterRes, AlterableConfig as IncAlterCfg,
    IncrementalAlterConfigsRequest,
};
use kafka_protocol::messages::init_producer_id_request::InitProducerIdRequest;
use kafka_protocol::messages::join_group_request::{JoinGroupRequest, JoinGroupRequestProtocol};
use kafka_protocol::messages::leave_group_request::{LeaveGroupRequest, MemberIdentity};
use kafka_protocol::messages::list_groups_request::ListGroupsRequest;
use kafka_protocol::messages::list_offsets_request::{
    ListOffsetsPartition, ListOffsetsRequest, ListOffsetsTopic,
};
use kafka_protocol::messages::list_transactions_request::ListTransactionsRequest;
use kafka_protocol::messages::metadata_request::{MetadataRequest, MetadataRequestTopic};
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::offset_delete_request::{
    OffsetDeleteRequest, OffsetDeleteRequestPartition, OffsetDeleteRequestTopic,
};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequest, OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use kafka_protocol::messages::sasl_authenticate_request::SaslAuthenticateRequest;
use kafka_protocol::messages::sasl_handshake_request::SaslHandshakeRequest;
use kafka_protocol::messages::sync_group_request::{SyncGroupRequest, SyncGroupRequestAssignment};
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequest, TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnResponse, AddPartitionsToTxnResponse, AlterClientQuotasResponse,
    AlterUserScramCredentialsResponse, ApiKey, ApiVersionsRequest, ApiVersionsResponse,
    ConsumerGroupDescribeResponse, ConsumerGroupHeartbeatResponse, CreateAclsResponse,
    CreatePartitionsResponse, CreateTopicsResponse, DeleteAclsResponse, DeleteGroupsResponse,
    DeleteRecordsResponse, DeleteTopicsResponse, DescribeAclsResponse,
    DescribeClientQuotasResponse, DescribeClusterResponse, DescribeConfigsResponse,
    DescribeGroupsResponse, DescribeLogDirsResponse, DescribeProducersResponse,
    DescribeQuorumResponse, DescribeTopicPartitionsResponse, DescribeTransactionsResponse,
    DescribeUserScramCredentialsResponse, EndTxnResponse, FetchResponse, FindCoordinatorResponse,
    GroupId, HeartbeatResponse, IncrementalAlterConfigsResponse, InitProducerIdResponse,
    JoinGroupResponse, LeaveGroupResponse, ListGroupsResponse, ListOffsetsResponse,
    ListTransactionsResponse, MetadataResponse, OffsetCommitResponse, OffsetDeleteResponse,
    OffsetFetchResponse, ProduceResponse, RequestHeader, ResponseHeader, SaslAuthenticateResponse,
    SaslHandshakeResponse, SyncGroupResponse, TopicName, TransactionalId, TxnOffsetCommitResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use std::collections::{BTreeMap, HashSet};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{Duration, sleep};

async fn start_test_broker(tmp: &TempDir) -> Broker {
    let cfg = BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: Some("127.0.0.1:0".into()),
        data_dir: tmp.path().to_path_buf(),
        bootstrap: true,
        group_initial_rebalance_delay_ms: 20,
        ..Default::default()
    };
    Broker::start(cfg).await.unwrap()
}

#[tokio::test]
async fn api_versions_metadata_produce_fetch_purgatory_and_kip227_sessions() {
    let tmp = TempDir::new().unwrap();
    let broker = start_test_broker(&tmp).await;
    let addr = broker.kafka_addr().to_string();

    // 1. ApiVersions v3
    let av: ApiVersionsResponse = send_kafka_rpc(
        &addr,
        ApiKey::ApiVersions,
        3,
        1,
        "test",
        &ApiVersionsRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(av.error_code, 0);
    assert!(av.api_keys.len() >= 45);

    // 2. KIP-511 unsupported ApiVersions v99 fallback
    {
        let mut s = TcpStream::connect(&addr).await.unwrap();
        let mut buf = BytesMut::new();
        buf.put_i16(ApiKey::ApiVersions as i16);
        buf.put_i16(99);
        buf.put_i32(777);
        buf.put_i16(0);
        s.write_all(&(buf.len() as i32).to_be_bytes())
            .await
            .unwrap();
        s.write_all(&buf).await.unwrap();
        let mut l = [0u8; 4];
        s.read_exact(&mut l).await.unwrap();
        let mut body = vec![0u8; i32::from_be_bytes(l) as usize];
        s.read_exact(&mut body).await.unwrap();
        let mut cur = Bytes::from(body);
        let hdr = ResponseHeader::decode(&mut cur, 0).unwrap();
        assert_eq!(hdr.correlation_id, 777);
        let resp = ApiVersionsResponse::decode(&mut cur, 0).unwrap();
        assert_eq!(resp.error_code, ResponseError::UnsupportedVersion.code());
        assert!(!resp.api_keys.is_empty());
    }

    // 3. Auto-create topic via Metadata
    let md: MetadataResponse = send_kafka_rpc(
        &addr,
        ApiKey::Metadata,
        12,
        2,
        "test",
        &MetadataRequest::default()
            .with_allow_auto_topic_creation(true)
            .with_topics(Some(vec![MetadataRequestTopic::default().with_name(Some(
                TopicName::from(StrBytes::from_static_str("auto-t")),
            ))])),
    )
    .await
    .unwrap();
    assert_eq!(md.topics.len(), 1);
    assert_eq!(md.topics[0].error_code, 0);
    let tid = md.topics[0].topic_id;
    assert!(!tid.is_nil());

    // 4. Fetch purgatory: spawn a blocking fetch at offset 0 with max_wait_ms=2000,
    // then produce 100ms later and assert fetch returns immediately with the record!
    let addr_clone = addr.clone();
    let fetch_task = tokio::spawn(async move {
        let req = FetchRequest::default()
            .with_replica_id((-1).into())
            .with_max_wait_ms(2_000)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_session_id(0)
            .with_session_epoch(0)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic_id(tid)
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        send_kafka_rpc::<_, FetchResponse>(&addr_clone, ApiKey::Fetch, 13, 10, "c", &req)
            .await
            .unwrap()
    });

    sleep(Duration::from_millis(80)).await;
    let batch = encode_simple_batch(
        &[(Some(b"k1"), Some(b"hello-purgatory"))],
        now_epoch_ms(),
        Compression::Zstd,
    )
    .unwrap();
    let prod: ProduceResponse = send_kafka_rpc(
        &addr,
        ApiKey::Produce,
        9,
        11,
        "p",
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("auto-t")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(prod.responses[0].partition_responses[0].error_code, 0);
    assert_eq!(prod.responses[0].partition_responses[0].base_offset, 0);

    let fresp = fetch_task.await.unwrap();
    assert_eq!(fresp.error_code, 0);
    assert!(fresp.session_id > 0);
    let mut rec_bytes = fresp.responses[0].partitions[0].records.clone().unwrap();
    let decoded = RecordBatchDecoder::decode_all(&mut rec_bytes).unwrap();
    assert_eq!(
        decoded[0].records[0].value.as_deref(),
        Some(b"hello-purgatory".as_slice())
    );

    // 5. Incremental fetch session (epoch=1) returns empty responses when caught up.
    let inc_resp: FetchResponse = send_kafka_rpc(
        &addr,
        ApiKey::Fetch,
        13,
        12,
        "c",
        &FetchRequest::default()
            .with_replica_id((-1).into())
            .with_max_wait_ms(10)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_session_id(fresp.session_id)
            .with_session_epoch(1)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic_id(tid)
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(1)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(inc_resp.error_code, 0);
    assert!(inc_resp.responses.is_empty());

    // 6. ListOffsets & DeleteRecords
    let lo: ListOffsetsResponse = send_kafka_rpc(
        &addr,
        ApiKey::ListOffsets,
        7,
        13,
        "c",
        &ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("auto-t")))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_timestamp(LATEST_TIMESTAMP),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(lo.topics[0].partitions[0].offset, 1);

    let dr: DeleteRecordsResponse = send_kafka_rpc(
        &addr,
        ApiKey::DeleteRecords,
        2,
        14,
        "admin",
        &DeleteRecordsRequest::default()
            .with_timeout_ms(5000)
            .with_topics(vec![
                DeleteRecordsTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("auto-t")))
                    .with_partitions(vec![
                        DeleteRecordsPartition::default()
                            .with_partition_index(0)
                            .with_offset(1),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(dr.topics[0].partitions[0].error_code, 0);
    assert_eq!(dr.topics[0].partitions[0].low_watermark, 1);

    let lo_earliest: ListOffsetsResponse = send_kafka_rpc(
        &addr,
        ApiKey::ListOffsets,
        7,
        15,
        "c",
        &ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("auto-t")))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(0)
                            .with_timestamp(EARLIEST_TIMESTAMP),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(lo_earliest.topics[0].partitions[0].offset, 1);

    // 7. Prometheus /metrics & /healthz HTTP endpoints
    let m_addr = broker.metrics_addr().unwrap();
    let mut http = TcpStream::connect(m_addr).await.unwrap();
    http.write_all(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut http_out = String::new();
    http.read_to_string(&mut http_out).await.unwrap();
    assert!(http_out.contains("200 OK"));
    assert!(http_out.contains("jocko_requests_total"));
    assert!(http_out.contains("jocko_produce_records_total 1"));

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn admin_apis_configs_quotas_quorum_and_groups() {
    let tmp = TempDir::new().unwrap();
    let broker = start_test_broker(&tmp).await;
    let addr = broker.kafka_addr().to_string();

    // Create topic
    let ct: CreateTopicsResponse = send_kafka_rpc(
        &addr,
        ApiKey::CreateTopics,
        7,
        1,
        "admin",
        &CreateTopicsRequest::default()
            .with_timeout_ms(5000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("payments")))
                    .with_num_partitions(2)
                    .with_replication_factor(1),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(ct.topics[0].error_code, 0);
    let tid = ct.topics[0].topic_id;

    // CreatePartitions 2 -> 4
    let cp: CreatePartitionsResponse = send_kafka_rpc(
        &addr,
        ApiKey::CreatePartitions,
        3,
        2,
        "admin",
        &CreatePartitionsRequest::default()
            .with_timeout_ms(5000)
            .with_topics(vec![
                CreatePartitionsTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("payments")))
                    .with_count(4),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(cp.results[0].error_code, 0);

    // DescribeTopicPartitions (KIP-966) — must return non-null ELR arrays for Kafka 4.0 AdminClient
    let dtp: DescribeTopicPartitionsResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeTopicPartitions,
        0,
        3,
        "admin",
        &DescribeTopicPartitionsRequest::default().with_topics(vec![
            DescTpTopic::default()
                .with_name(TopicName::from(StrBytes::from_static_str("payments"))),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(dtp.topics[0].partitions.len(), 4);
    for p in &dtp.topics[0].partitions {
        assert_eq!(p.eligible_leader_replicas, Some(Vec::new()));
        assert_eq!(p.last_known_elr, Some(Vec::new()));
    }

    // IncrementalAlterConfigs (including Jocko smart retention.disk.percent!)
    let iac: IncrementalAlterConfigsResponse = send_kafka_rpc(
        &addr,
        ApiKey::IncrementalAlterConfigs,
        1,
        4,
        "admin",
        &IncrementalAlterConfigsRequest::default().with_resources(vec![
            IncAlterRes::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("payments"))
                .with_configs(vec![
                    IncAlterCfg::default()
                        .with_name(StrBytes::from_static_str("cleanup.policy"))
                        .with_config_operation(0)
                        .with_value(Some(StrBytes::from_static_str("compact"))),
                    IncAlterCfg::default()
                        .with_name(StrBytes::from_static_str("retention.disk.percent"))
                        .with_config_operation(0)
                        .with_value(Some(StrBytes::from_static_str("85"))),
                ]),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(iac.responses[0].error_code, 0);

    let dc: DescribeConfigsResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeConfigs,
        4,
        5,
        "admin",
        &DescribeConfigsRequest::default().with_resources(vec![
            DescribeConfigsResource::default()
                .with_resource_type(2)
                .with_resource_name(StrBytes::from_static_str("payments")),
        ]),
    )
    .await
    .unwrap();
    let cfg_map: BTreeMap<String, String> = dc.results[0]
        .configs
        .iter()
        .map(|c| {
            (
                c.name.as_str().to_string(),
                c.value
                    .as_ref()
                    .map(|v| v.as_str().to_string())
                    .unwrap_or_default(),
            )
        })
        .collect();
    assert_eq!(cfg_map["cleanup.policy"], "compact");
    assert_eq!(cfg_map["retention.disk.percent"], "85");

    // DescribeCluster, DescribeLogDirs, DescribeQuorum
    let cl: DescribeClusterResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeCluster,
        1,
        6,
        "admin",
        &DescribeClusterRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(cl.brokers.len(), 1);
    assert_eq!(cl.controller_id.0, 1);

    let ld: DescribeLogDirsResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeLogDirs,
        4,
        7,
        "admin",
        &DescribeLogDirsRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(ld.results.len(), 1);

    let dq: DescribeQuorumResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeQuorum,
        1,
        8,
        "admin",
        &DescribeQuorumRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(dq.topics[0].partitions[0].leader_id.0, 1);
    assert_eq!(dq.topics[0].partitions[0].current_voters.len(), 1);

    // Client Quotas (AlterClientQuotas + DescribeClientQuotas)
    let acq: AlterClientQuotasResponse = send_kafka_rpc(
        &addr,
        ApiKey::AlterClientQuotas,
        1,
        9,
        "admin",
        &AlterClientQuotasRequest::default().with_entries(vec![
            EntryData::default()
                .with_entity(vec![
                    EntityData::default()
                        .with_entity_type(StrBytes::from_static_str("client-id"))
                        .with_entity_name(Some(StrBytes::from_static_str("throttled-client"))),
                ])
                .with_ops(vec![
                    OpData::default()
                        .with_key(StrBytes::from_static_str("producer_byte_rate"))
                        .with_value(100.0)
                        .with_remove(false),
                ]),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(acq.entries[0].error_code, 0);

    let dcq: DescribeClientQuotasResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeClientQuotas,
        1,
        10,
        "admin",
        &DescribeClientQuotasRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(dcq.entries.as_ref().unwrap().len(), 1);

    // Classic Consumer Group full flow + KIP-848 ConsumerGroupHeartbeat/Describe
    let fc: FindCoordinatorResponse = send_kafka_rpc(
        &addr,
        ApiKey::FindCoordinator,
        4,
        11,
        "c1",
        &FindCoordinatorRequest::default()
            .with_key_type(0)
            .with_coordinator_keys(vec![StrBytes::from_static_str("grp-classic")]),
    )
    .await
    .unwrap();
    assert_eq!(fc.coordinators[0].node_id.0, 1);

    let j0: JoinGroupResponse = send_kafka_rpc(
        &addr,
        ApiKey::JoinGroup,
        9,
        12,
        "c1",
        &JoinGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-classic")))
            .with_session_timeout_ms(10_000)
            .with_rebalance_timeout_ms(10_000)
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(b"m")),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(j0.error_code, ResponseError::MemberIdRequired.code());

    let j1: JoinGroupResponse = send_kafka_rpc(
        &addr,
        ApiKey::JoinGroup,
        9,
        13,
        "c1",
        &JoinGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-classic")))
            .with_member_id(j0.member_id.clone())
            .with_session_timeout_ms(10_000)
            .with_rebalance_timeout_ms(10_000)
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(b"m")),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(j1.error_code, 0);

    let sg: SyncGroupResponse = send_kafka_rpc(
        &addr,
        ApiKey::SyncGroup,
        5,
        14,
        "c1",
        &SyncGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-classic")))
            .with_generation_id(j1.generation_id)
            .with_member_id(j1.member_id.clone())
            .with_assignments(vec![
                SyncGroupRequestAssignment::default()
                    .with_member_id(j1.member_id.clone())
                    .with_assignment(Bytes::from_static(b"assign")),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(sg.error_code, 0);
    assert_eq!(sg.assignment, Bytes::from_static(b"assign"));

    let hb: HeartbeatResponse = send_kafka_rpc(
        &addr,
        ApiKey::Heartbeat,
        4,
        15,
        "c1",
        &HeartbeatRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-classic")))
            .with_generation_id(j1.generation_id)
            .with_member_id(j1.member_id.clone()),
    )
    .await
    .unwrap();
    assert_eq!(hb.error_code, 0);

    let oc: OffsetCommitResponse = send_kafka_rpc(
        &addr,
        ApiKey::OffsetCommit,
        8,
        16,
        "c1",
        &OffsetCommitRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-classic")))
            .with_generation_id_or_member_epoch(j1.generation_id)
            .with_member_id(j1.member_id.clone())
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("payments")))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(42),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(oc.topics[0].partitions[0].error_code, 0);

    let of: OffsetFetchResponse = send_kafka_rpc(
        &addr,
        ApiKey::OffsetFetch,
        8,
        17,
        "c1",
        &OffsetFetchRequest::default().with_groups(vec![
            OffsetFetchRequestGroup::default()
                .with_group_id(GroupId::from(StrBytes::from_static_str("grp-classic")))
                .with_topics(Some(vec![
                    OffsetFetchRequestTopics::default()
                        .with_name(TopicName::from(StrBytes::from_static_str("payments")))
                        .with_partition_indexes(vec![0]),
                ])),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(of.groups[0].topics[0].partitions[0].committed_offset, 42);

    // KIP-848 ConsumerGroupHeartbeat + ConsumerGroupDescribe
    let k848_hb: ConsumerGroupHeartbeatResponse = send_kafka_rpc(
        &addr,
        ApiKey::ConsumerGroupHeartbeat,
        0,
        18,
        "c848",
        &ConsumerGroupHeartbeatRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-kip848")))
            .with_member_epoch(0)
            .with_rebalance_timeout_ms(10_000)
            .with_subscribed_topic_names(Some(vec![TopicName::from(StrBytes::from_static_str(
                "payments",
            ))])),
    )
    .await
    .unwrap();
    assert_eq!(k848_hb.error_code, 0);
    assert_eq!(
        k848_hb.assignment.unwrap().topic_partitions[0]
            .partitions
            .len(),
        4
    );

    let k848_desc: ConsumerGroupDescribeResponse = send_kafka_rpc(
        &addr,
        ApiKey::ConsumerGroupDescribe,
        0,
        19,
        "admin",
        &ConsumerGroupDescribeRequest::default()
            .with_group_ids(vec![GroupId::from(StrBytes::from_static_str("grp-kip848"))]),
    )
    .await
    .unwrap();
    assert_eq!(k848_desc.groups[0].error_code, 0);
    assert_eq!(k848_desc.groups[0].group_state.as_str(), "Stable");

    // Commit offsets for the KIP-848 group and verify ListGroups does not duplicate it as classic,
    // and OffsetDelete rejects deletion while the KIP-848 group is non-empty.
    let oc_k848: OffsetCommitResponse = send_kafka_rpc(
        &addr,
        ApiKey::OffsetCommit,
        9,
        191,
        "k848-client",
        &OffsetCommitRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-kip848")))
            .with_generation_id_or_member_epoch(k848_hb.member_epoch)
            .with_member_id(k848_hb.member_id.unwrap_or_default())
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("payments")))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(7),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(oc_k848.topics[0].partitions[0].error_code, 0);

    let od_k848: OffsetDeleteResponse = send_kafka_rpc(
        &addr,
        ApiKey::OffsetDelete,
        0,
        192,
        "admin",
        &OffsetDeleteRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-kip848")))
            .with_topics(vec![
                OffsetDeleteRequestTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("payments")))
                    .with_partitions(vec![
                        OffsetDeleteRequestPartition::default().with_partition_index(0),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(od_k848.error_code, ResponseError::NonEmptyGroup.code());

    // ListGroups shows both classic and KIP-848 consumer groups without duplicating KIP-848 as classic
    let lg: ListGroupsResponse = send_kafka_rpc(
        &addr,
        ApiKey::ListGroups,
        5,
        20,
        "admin",
        &ListGroupsRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(lg.groups.len(), 2);
    let kip848_entries: Vec<_> = lg
        .groups
        .iter()
        .filter(|g| g.group_id.as_str() == "grp-kip848")
        .collect();
    assert_eq!(kip848_entries.len(), 1);
    assert_eq!(kip848_entries[0].group_type.as_str(), "consumer");

    let dg: DescribeGroupsResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeGroups,
        5,
        21,
        "admin",
        &DescribeGroupsRequest::default().with_groups(vec![GroupId::from(
            StrBytes::from_static_str("grp-classic"),
        )]),
    )
    .await
    .unwrap();
    assert_eq!(dg.groups[0].group_state.as_str(), "Stable");

    // LeaveGroup -> OffsetDelete -> DeleteGroups
    let lv: LeaveGroupResponse = send_kafka_rpc(
        &addr,
        ApiKey::LeaveGroup,
        5,
        22,
        "c1",
        &LeaveGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-classic")))
            .with_members(vec![MemberIdentity::default().with_member_id(j1.member_id)]),
    )
    .await
    .unwrap();
    assert_eq!(lv.error_code, 0);

    let od: OffsetDeleteResponse = send_kafka_rpc(
        &addr,
        ApiKey::OffsetDelete,
        0,
        23,
        "admin",
        &OffsetDeleteRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("grp-classic")))
            .with_topics(vec![
                OffsetDeleteRequestTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("payments")))
                    .with_partitions(vec![
                        OffsetDeleteRequestPartition::default().with_partition_index(0),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(od.error_code, 0);

    let del_g: DeleteGroupsResponse = send_kafka_rpc(
        &addr,
        ApiKey::DeleteGroups,
        2,
        24,
        "admin",
        &DeleteGroupsRequest::default().with_groups_names(vec![GroupId::from(
            StrBytes::from_static_str("grp-classic"),
        )]),
    )
    .await
    .unwrap();
    assert_eq!(del_g.results[0].error_code, 0);

    // DeleteTopics by topic_id UUID (v6)
    let dt: DeleteTopicsResponse = send_kafka_rpc(
        &addr,
        ApiKey::DeleteTopics,
        6,
        25,
        "admin",
        &DeleteTopicsRequest::default()
            .with_timeout_ms(5000)
            .with_topics(vec![DeleteTopicState::default().with_topic_id(tid)]),
    )
    .await
    .unwrap();
    assert_eq!(dt.responses[0].error_code, 0);

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn transactional_eos_commit_abort_and_introspection() {
    let tmp = TempDir::new().unwrap();
    let broker = start_test_broker(&tmp).await;
    let addr = broker.kafka_addr().to_string();

    let _: CreateTopicsResponse = send_kafka_rpc(
        &addr,
        ApiKey::CreateTopics,
        7,
        1,
        "admin",
        &CreateTopicsRequest::default()
            .with_timeout_ms(5000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("txn-topic")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
    )
    .await
    .unwrap();

    // InitProducerId with transactional_id
    let init: InitProducerIdResponse = send_kafka_rpc(
        &addr,
        ApiKey::InitProducerId,
        4,
        2,
        "txn-p",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "my-txn",
            ))))
            .with_transaction_timeout_ms(60_000)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1),
    )
    .await
    .unwrap();
    assert_eq!(init.error_code, 0);
    let pid = init.producer_id;
    let epoch = init.producer_epoch;

    // Begin txn 1: AddPartitionsToTxn + Produce + AddOffsetsToTxn + TxnOffsetCommit
    let add_p: AddPartitionsToTxnResponse = send_kafka_rpc(
        &addr,
        ApiKey::AddPartitionsToTxn,
        3,
        3,
        "txn-p",
        &AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                "my-txn",
            )))
            .with_v3_and_below_producer_id(pid)
            .with_v3_and_below_producer_epoch(epoch)
            .with_v3_and_below_topics(vec![
                AddPartitionsToTxnTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("txn-topic")))
                    .with_partitions(vec![0]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(
        add_p.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
        0
    );

    let make_txn_batch = |seq: i32, val: &'static [u8]| {
        let rec = Record {
            transactional: true,
            control: false,
            delete_horizon: false,
            partition_leader_epoch: 0,
            producer_id: pid.0,
            producer_epoch: epoch,
            timestamp_type: TimestampType::Creation,
            offset: 0,
            sequence: seq,
            timestamp: now_epoch_ms(),
            key: Some(Bytes::from_static(b"k")),
            value: Some(Bytes::from_static(val)),
            headers: IndexMap::new(),
        };
        let mut buf = BytesMut::new();
        RecordBatchEncoder::encode(
            &mut buf,
            std::iter::once(&rec),
            &RecordEncodeOptions {
                version: 2,
                compression: Compression::None,
            },
        )
        .unwrap();
        buf.freeze()
    };

    let p1: ProduceResponse = send_kafka_rpc(
        &addr,
        ApiKey::Produce,
        9,
        4,
        "txn-p",
        &ProduceRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "my-txn",
            ))))
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("txn-topic")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(make_txn_batch(0, b"committed-msg"))),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(p1.responses[0].partition_responses[0].error_code, 0);

    let ao: AddOffsetsToTxnResponse = send_kafka_rpc(
        &addr,
        ApiKey::AddOffsetsToTxn,
        3,
        5,
        "txn-p",
        &AddOffsetsToTxnRequest::default()
            .with_transactional_id(TransactionalId::from(StrBytes::from_static_str("my-txn")))
            .with_producer_id(pid)
            .with_producer_epoch(epoch)
            .with_group_id(GroupId::from(StrBytes::from_static_str("eos-grp"))),
    )
    .await
    .unwrap();
    assert_eq!(ao.error_code, 0);

    let toc: TxnOffsetCommitResponse = send_kafka_rpc(
        &addr,
        ApiKey::TxnOffsetCommit,
        3,
        6,
        "txn-p",
        &TxnOffsetCommitRequest::default()
            .with_transactional_id(TransactionalId::from(StrBytes::from_static_str("my-txn")))
            .with_group_id(GroupId::from(StrBytes::from_static_str("eos-grp")))
            .with_producer_id(pid)
            .with_producer_epoch(epoch)
            .with_topics(vec![
                TxnOffsetCommitRequestTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("txn-topic")))
                    .with_partitions(vec![
                        TxnOffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(99),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(toc.topics[0].partitions[0].error_code, 0);

    // OffsetFetch with require_stable=true returns UNSTABLE_OFFSET_COMMIT while txn is ongoing!
    let unstable: OffsetFetchResponse = send_kafka_rpc(
        &addr,
        ApiKey::OffsetFetch,
        7,
        7,
        "c",
        &OffsetFetchRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("eos-grp")))
            .with_require_stable(true),
    )
    .await
    .unwrap();
    assert_eq!(
        unstable.error_code,
        ResponseError::UnstableOffsetCommit.code()
    );

    // ListTransactions & DescribeTransactions & DescribeProducers
    let lt: ListTransactionsResponse = send_kafka_rpc(
        &addr,
        ApiKey::ListTransactions,
        1,
        8,
        "admin",
        &ListTransactionsRequest::default(),
    )
    .await
    .unwrap();
    assert_eq!(lt.transaction_states.len(), 1);
    assert_eq!(
        lt.transaction_states[0].transaction_state.as_str(),
        "Ongoing"
    );

    let dt: DescribeTransactionsResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeTransactions,
        0,
        9,
        "admin",
        &DescribeTransactionsRequest::default().with_transactional_ids(vec![
            TransactionalId::from(StrBytes::from_static_str("my-txn")),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(dt.transaction_states[0].producer_id, pid);

    let dp: DescribeProducersResponse = send_kafka_rpc(
        &addr,
        ApiKey::DescribeProducers,
        0,
        10,
        "admin",
        &DescribeProducersRequest::default().with_topics(vec![
            DescProdTopic::default()
                .with_name(TopicName::from(StrBytes::from_static_str("txn-topic")))
                .with_partition_indexes(vec![0]),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(dp.topics[0].partitions[0].active_producers.len(), 1);

    // Commit txn 1
    let end1: EndTxnResponse = send_kafka_rpc(
        &addr,
        ApiKey::EndTxn,
        3,
        11,
        "txn-p",
        &EndTxnRequest::default()
            .with_transactional_id(TransactionalId::from(StrBytes::from_static_str("my-txn")))
            .with_producer_id(pid)
            .with_producer_epoch(epoch)
            .with_committed(true),
    )
    .await
    .unwrap();
    assert_eq!(end1.error_code, 0);

    // OffsetFetch now returns committed offset 99!
    let stable: OffsetFetchResponse = send_kafka_rpc(
        &addr,
        ApiKey::OffsetFetch,
        7,
        12,
        "c",
        &OffsetFetchRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("eos-grp")))
            .with_topics(None)
            .with_require_stable(true),
    )
    .await
    .unwrap();
    assert_eq!(stable.error_code, 0);
    assert_eq!(stable.topics[0].partitions[0].committed_offset, 99);

    // Txn 2: Produce and ABORT -> verify read_committed returns aborted_transactions!
    let _: AddPartitionsToTxnResponse = send_kafka_rpc(
        &addr,
        ApiKey::AddPartitionsToTxn,
        3,
        13,
        "txn-p",
        &AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                "my-txn",
            )))
            .with_v3_and_below_producer_id(pid)
            .with_v3_and_below_producer_epoch(epoch)
            .with_v3_and_below_topics(vec![
                AddPartitionsToTxnTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("txn-topic")))
                    .with_partitions(vec![0]),
            ]),
    )
    .await
    .unwrap();

    let _: ProduceResponse = send_kafka_rpc(
        &addr,
        ApiKey::Produce,
        9,
        14,
        "txn-p",
        &ProduceRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "my-txn",
            ))))
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("txn-topic")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(make_txn_batch(1, b"aborted-msg"))),
                    ]),
            ]),
    )
    .await
    .unwrap();

    let end2: EndTxnResponse = send_kafka_rpc(
        &addr,
        ApiKey::EndTxn,
        3,
        15,
        "txn-p",
        &EndTxnRequest::default()
            .with_transactional_id(TransactionalId::from(StrBytes::from_static_str("my-txn")))
            .with_producer_id(pid)
            .with_producer_epoch(epoch)
            .with_committed(false),
    )
    .await
    .unwrap();
    assert_eq!(end2.error_code, 0);

    let fetch_rc: FetchResponse = send_kafka_rpc(
        &addr,
        ApiKey::Fetch,
        11,
        16,
        "c",
        &FetchRequest::default()
            .with_replica_id((-1).into())
            .with_isolation_level(1)
            .with_max_wait_ms(50)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_session_id(0)
            .with_session_epoch(-1)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName::from(StrBytes::from_static_str("txn-topic")))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]),
    )
    .await
    .unwrap();
    let aborted = fetch_rc.responses[0].partitions[0]
        .aborted_transactions
        .as_ref()
        .unwrap();
    assert_eq!(aborted.len(), 1);
    assert_eq!(aborted[0].producer_id, pid);

    broker.shutdown().await.unwrap();
}

async fn send_on_stream<Req, Resp>(
    stream: &mut TcpStream,
    api_key: ApiKey,
    api_version: i16,
    corr_id: i32,
    req: &Req,
) -> Resp
where
    Req: Encodable + HeaderVersion,
    Resp: Decodable + HeaderVersion,
{
    let hdr = RequestHeader::default()
        .with_request_api_key(api_key as i16)
        .with_request_api_version(api_version)
        .with_correlation_id(corr_id)
        .with_client_id(Some(StrBytes::from_static_str("sec-test")));
    let mut body = BytesMut::new();
    hdr.encode(&mut body, Req::header_version(api_version))
        .unwrap();
    req.encode(&mut body, api_version).unwrap();
    stream
        .write_all(&(body.len() as i32).to_be_bytes())
        .await
        .unwrap();
    stream.write_all(&body).await.unwrap();
    let mut l = [0u8; 4];
    stream.read_exact(&mut l).await.unwrap();
    let mut resp_buf = vec![0u8; i32::from_be_bytes(l) as usize];
    stream.read_exact(&mut resp_buf).await.unwrap();
    let mut cur = Bytes::from(resp_buf);
    let _rh = ResponseHeader::decode(&mut cur, Resp::header_version(api_version)).unwrap();
    Resp::decode(&mut cur, api_version).unwrap()
}

#[tokio::test]
async fn security_sasl_plain_scram_admin_and_acl_enforcement() {
    let tmp = TempDir::new().unwrap();
    let mut sasl_users = BTreeMap::new();
    sasl_users.insert("admin".into(), "adminpw".into());
    sasl_users.insert("alice".into(), "alicepw".into());

    let mut supers = HashSet::new();
    supers.insert("User:admin".into());

    let cfg = BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().to_path_buf(),
        bootstrap: true,
        security_protocol: SecurityProtocol::SaslPlaintext,
        sasl_mechanisms: vec![SaslMechanism::Plain, SaslMechanism::ScramSha256],
        sasl_users,
        authorizer: AuthorizerConfig {
            enabled: true,
            super_users: supers,
            allow_everyone_if_no_acl_found: false,
        },
        ..Default::default()
    };
    let broker = Broker::start(cfg).await.unwrap();
    let addr = broker.kafka_addr().to_string();

    // 1. Authenticate as admin via SASL/PLAIN, create topic + ACL + SCRAM user
    let mut admin_conn = TcpStream::connect(&addr).await.unwrap();
    let hs: SaslHandshakeResponse = send_on_stream(
        &mut admin_conn,
        ApiKey::SaslHandshake,
        1,
        1,
        &SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")),
    )
    .await;
    assert_eq!(hs.error_code, 0);

    let auth: SaslAuthenticateResponse = send_on_stream(
        &mut admin_conn,
        ApiKey::SaslAuthenticate,
        2,
        2,
        &SaslAuthenticateRequest::default()
            .with_auth_bytes(Bytes::from_static(b"\0admin\0adminpw")),
    )
    .await;
    assert_eq!(auth.error_code, 0);

    // Create topic "secure-topic"
    let ct: CreateTopicsResponse = send_on_stream(
        &mut admin_conn,
        ApiKey::CreateTopics,
        7,
        3,
        &CreateTopicsRequest::default()
            .with_timeout_ms(5000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("secure-topic")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
    )
    .await;
    assert_eq!(ct.topics[0].error_code, 0);

    // AlterUserScramCredentials + DescribeUserScramCredentials
    let alt_scram: AlterUserScramCredentialsResponse = send_on_stream(
        &mut admin_conn,
        ApiKey::AlterUserScramCredentials,
        0,
        4,
        &AlterUserScramCredentialsRequest::default().with_upsertions(vec![
            ScramCredentialUpsertion::default()
                .with_name(StrBytes::from_static_str("bob"))
                .with_mechanism(1)
                .with_iterations(4096)
                .with_salt(Bytes::from_static(b"0123456789abcdef"))
                .with_salted_password(Bytes::from_static(&[7u8; 32])),
        ]),
    )
    .await;
    assert_eq!(alt_scram.results[0].error_code, 0);

    let desc_scram: DescribeUserScramCredentialsResponse = send_on_stream(
        &mut admin_conn,
        ApiKey::DescribeUserScramCredentials,
        0,
        5,
        &DescribeUserScramCredentialsRequest::default(),
    )
    .await;
    assert_eq!(desc_scram.results.len(), 1);
    assert_eq!(desc_scram.results[0].user.as_str(), "bob");

    // 2. Authenticate as alice (NO ACL yet) -> Produce MUST be denied!
    let mut alice_conn = TcpStream::connect(&addr).await.unwrap();
    let _: SaslHandshakeResponse = send_on_stream(
        &mut alice_conn,
        ApiKey::SaslHandshake,
        1,
        1,
        &SaslHandshakeRequest::default().with_mechanism(StrBytes::from_static_str("PLAIN")),
    )
    .await;
    let _: SaslAuthenticateResponse = send_on_stream(
        &mut alice_conn,
        ApiKey::SaslAuthenticate,
        2,
        2,
        &SaslAuthenticateRequest::default()
            .with_auth_bytes(Bytes::from_static(b"\0alice\0alicepw")),
    )
    .await;

    let batch = encode_simple_batch(
        &[(Some(b"k"), Some(b"v"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    let denied: ProduceResponse = send_on_stream(
        &mut alice_conn,
        ApiKey::Produce,
        9,
        3,
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("secure-topic")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch.clone())),
                    ]),
            ]),
    )
    .await;
    assert_eq!(
        denied.responses[0].partition_responses[0].error_code,
        ResponseError::TopicAuthorizationFailed.code()
    );

    // 3. Admin grants Write ACL to User:alice -> Produce now SUCCEEDS!
    let ca: CreateAclsResponse = send_on_stream(
        &mut admin_conn,
        ApiKey::CreateAcls,
        3,
        6,
        &CreateAclsRequest::default().with_creations(vec![
            AclCreation::default()
                .with_resource_type(ResourceType::Topic as i8)
                .with_resource_name(StrBytes::from_static_str("secure-"))
                .with_resource_pattern_type(PatternType::Prefixed as i8)
                .with_principal(StrBytes::from_static_str("User:alice"))
                .with_host(StrBytes::from_static_str("*"))
                .with_operation(AclOperation::Write as i8)
                .with_permission_type(AclPermissionType::Allow as i8),
        ]),
    )
    .await;
    assert_eq!(ca.results[0].error_code, 0);

    let allowed: ProduceResponse = send_on_stream(
        &mut alice_conn,
        ApiKey::Produce,
        9,
        4,
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("secure-topic")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ]),
    )
    .await;
    assert_eq!(allowed.responses[0].partition_responses[0].error_code, 0);

    // DescribeAcls + DeleteAcls roundtrip
    let da: DescribeAclsResponse = send_on_stream(
        &mut admin_conn,
        ApiKey::DescribeAcls,
        3,
        7,
        &DescribeAclsRequest::default()
            .with_resource_type_filter(ResourceType::Any as i8)
            .with_pattern_type_filter(PatternType::Any as i8)
            .with_operation(AclOperation::Any as i8)
            .with_permission_type(AclPermissionType::Any as i8),
    )
    .await;
    assert_eq!(da.resources.len(), 1);

    let del_a: DeleteAclsResponse = send_on_stream(
        &mut admin_conn,
        ApiKey::DeleteAcls,
        3,
        8,
        &DeleteAclsRequest::default().with_filters(vec![
            DeleteAclsFilter::default()
                .with_resource_type_filter(ResourceType::Topic as i8)
                .with_pattern_type_filter(PatternType::Any as i8)
                .with_principal_filter(Some(StrBytes::from_static_str("User:alice")))
                .with_operation(AclOperation::Any as i8)
                .with_permission_type(AclPermissionType::Any as i8),
        ]),
    )
    .await;
    assert_eq!(del_a.filter_results[0].matching_acls.len(), 1);

    broker.shutdown().await.unwrap();
}

#[tokio::test]
async fn tls_listener_serves_kafka_api_versions() {
    let tmp = TempDir::new().unwrap();
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let cert_path = tmp.path().join("server.crt");
    let key_path = tmp.path().join("server.key");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

    let cfg = BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().join("data"),
        bootstrap: true,
        security_protocol: SecurityProtocol::Ssl,
        tls: Some(TlsConfig {
            cert_path: cert_path.clone(),
            key_path,
            client_ca_path: None,
            require_client_auth: false,
        }),
        ..Default::default()
    };
    let broker = Broker::start(cfg).await.unwrap();

    // Connect with tokio-rustls client trusting our self-signed server cert.
    let mut roots = tokio_rustls::rustls::RootCertStore::empty();
    let mut reader = std::io::BufReader::new(std::fs::File::open(&cert_path).unwrap());
    for c in rustls_pemfile::certs(&mut reader) {
        roots.add(c.unwrap()).unwrap();
    }
    let client_cfg = tokio_rustls::rustls::ClientConfig::builder()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(std::sync::Arc::new(client_cfg));
    let tcp = TcpStream::connect(broker.kafka_addr()).await.unwrap();
    let mut tls = connector
        .connect("localhost".try_into().unwrap(), tcp)
        .await
        .unwrap();

    let hdr = RequestHeader::default()
        .with_request_api_key(ApiKey::ApiVersions as i16)
        .with_request_api_version(3)
        .with_correlation_id(42)
        .with_client_id(Some(StrBytes::from_static_str("tls-client")));
    let mut body = BytesMut::new();
    hdr.encode(&mut body, ApiVersionsRequest::header_version(3))
        .unwrap();
    ApiVersionsRequest::default().encode(&mut body, 3).unwrap();
    tls.write_all(&(body.len() as i32).to_be_bytes())
        .await
        .unwrap();
    tls.write_all(&body).await.unwrap();
    tls.flush().await.unwrap();

    let mut l = [0u8; 4];
    tls.read_exact(&mut l).await.unwrap();
    let mut rbuf = vec![0u8; i32::from_be_bytes(l) as usize];
    tls.read_exact(&mut rbuf).await.unwrap();
    let mut cur = Bytes::from(rbuf);
    let rh = ResponseHeader::decode(&mut cur, 0).unwrap();
    assert_eq!(rh.correlation_id, 42);
    let resp = ApiVersionsResponse::decode(&mut cur, 3).unwrap();
    assert_eq!(resp.error_code, 0);
    assert!(resp.api_keys.len() >= 45);

    broker.shutdown().await.unwrap();
}
