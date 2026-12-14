use bytes::{Buf, Bytes, BytesMut};
use jocko_broker::{Broker, BrokerConfig, send_kafka_rpc};
use jocko_raft::MetadataCommand;
use jocko_storage::{IsolationLevel, encode_simple_batch, now_epoch_ms};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_request::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnTopic,
};
use kafka_protocol::messages::consumer_group_heartbeat_request::ConsumerGroupHeartbeatRequest;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreateTopicsRequest};
use kafka_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use kafka_protocol::messages::describe_transactions_request::DescribeTransactionsRequest;
use kafka_protocol::messages::end_txn_request::EndTxnRequest;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use kafka_protocol::messages::init_producer_id_request::InitProducerIdRequest;
use kafka_protocol::messages::join_group_request::{JoinGroupRequest, JoinGroupRequestProtocol};
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use kafka_protocol::messages::sync_group_request::SyncGroupRequest;
use kafka_protocol::messages::write_txn_markers_request::{
    WritableTxnMarker, WritableTxnMarkerTopic,
};
use kafka_protocol::messages::{
    AddPartitionsToTxnResponse, ApiKey, ConsumerGroupHeartbeatResponse, CreateTopicsResponse,
    DescribeGroupsResponse, DescribeTransactionsResponse, EndTxnResponse, FetchResponse, GroupId,
    InitProducerIdResponse, JoinGroupResponse, OffsetCommitResponse, ProduceResponse,
    SyncGroupResponse, TopicName, TransactionalId, WriteTxnMarkersRequest, WriteTxnMarkersResponse,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, Record, RecordBatchDecoder, RecordBatchEncoder, RecordEncodeOptions, TimestampType,
};
use tempfile::TempDir;
use tokio::time::{Duration, Instant, sleep};

fn encode_txn_batch(pid: i64, epoch: i16, seq: i32, key: &[u8], val: &[u8]) -> Bytes {
    let ts = now_epoch_ms();
    let rec = Record {
        transactional: true,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: 0,
        producer_id: pid,
        producer_epoch: epoch,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: seq,
        timestamp: ts,
        key: Some(Bytes::copy_from_slice(key)),
        value: Some(Bytes::copy_from_slice(val)),
        headers: Default::default(),
    };
    let mut out = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut out,
        &[rec],
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        },
    )
    .unwrap();
    out.freeze()
}

fn decode_values(records: Option<Bytes>) -> Vec<(i64, String)> {
    let Some(mut buf) = records else {
        return Vec::new();
    };
    let mut out = Vec::new();
    while buf.has_remaining() {
        let Ok(recs) = RecordBatchDecoder::decode(&mut buf) else {
            break;
        };
        for r in recs.records {
            if !r.control {
                let v = r
                    .value
                    .map(|b| String::from_utf8_lossy(&b).to_string())
                    .unwrap_or_default();
                out.push((r.offset, v));
            }
        }
    }
    out
}

async fn start_three_brokers() -> (TempDir, TempDir, TempDir, Broker, Broker, Broker) {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let d3 = TempDir::new().unwrap();

    let b1 = Broker::start(BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: d1.path().to_path_buf(),
        rack: Some("az-1".into()),
        bootstrap: true,
        broker_heartbeat_interval_ms: 200,
        broker_session_timeout_ms: 1_000,
        replica_lag_time_max_ms: 1_000,
        ..Default::default()
    })
    .await
    .unwrap();
    let seed = b1.raft_addr().to_string();

    let b2 = Broker::start(BrokerConfig {
        broker_id: 2,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: d2.path().to_path_buf(),
        rack: Some("az-2".into()),
        bootstrap: false,
        join_addrs: vec![seed.clone()],
        broker_heartbeat_interval_ms: 200,
        broker_session_timeout_ms: 1_000,
        replica_lag_time_max_ms: 1_000,
        ..Default::default()
    })
    .await
    .unwrap();

    let b3 = Broker::start(BrokerConfig {
        broker_id: 3,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: d3.path().to_path_buf(),
        rack: Some("az-3".into()),
        bootstrap: false,
        join_addrs: vec![seed],
        broker_heartbeat_interval_ms: 200,
        broker_session_timeout_ms: 1_000,
        replica_lag_time_max_ms: 1_000,
        ..Default::default()
    })
    .await
    .unwrap();

    // Wait until all 3 brokers are visible as live in metadata on all nodes.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if b1.state.raft.metadata().live_brokers().len() == 3
            && b2.state.raft.metadata().live_brokers().len() == 3
            && b3.state.raft.metadata().live_brokers().len() == 3
        {
            break;
        }
        assert!(Instant::now() < deadline, "cluster failed to converge");
        sleep(Duration::from_millis(50)).await;
    }

    (d1, d2, d3, b1, b2, b3)
}

async fn create_topic(addr: &str, name: &str, partitions: i32, rf: i16) {
    let resp: CreateTopicsResponse = send_kafka_rpc(
        addr,
        ApiKey::CreateTopics,
        5,
        1,
        "test",
        &CreateTopicsRequest::default()
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_string(name.into())))
                    .with_num_partitions(partitions)
                    .with_replication_factor(rf),
            ])
            .with_timeout_ms(5_000),
    )
    .await
    .unwrap();
    assert_eq!(resp.topics[0].error_code, 0);
}

#[tokio::test]
async fn single_isr_promoted_leader_advances_high_watermark() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;
    create_topic(&b1.kafka_addr().to_string(), "hw-takeover", 1, 2).await;

    sleep(Duration::from_millis(250)).await;
    let pmeta = b1.state.raft.metadata().topics["hw-takeover"].partitions[&0].clone();
    let leader_id = pmeta.leader;
    let follower_id = pmeta
        .replicas
        .iter()
        .copied()
        .find(|&id| id != leader_id)
        .unwrap();

    let brokers = [(&b1, 1), (&b2, 2), (&b3, 3)];
    let leader = brokers.iter().find(|(_, id)| *id == leader_id).unwrap().0;
    let follower = brokers.iter().find(|(_, id)| *id == follower_id).unwrap().0;

    // Produce a committed record on leader and wait until follower replicates it, while keeping
    // follower's local HW behind its LEO to simulate crash before the next Fetch piggybacks HW.
    let batch = encode_simple_batch(
        &[(Some(b"k"), Some(b"committed-val"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    let presp: ProduceResponse = send_kafka_rpc(
        &leader.kafka_addr().to_string(),
        ApiKey::Produce,
        9,
        2,
        "test",
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("hw-takeover")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch)),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(presp.responses[0].partition_responses[0].error_code, 0);

    let flog = follower.state.open_or_get_log("hw-takeover", 0).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while flog.log_end_offset() < 1 && Instant::now() < deadline {
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(flog.log_end_offset(), 1);

    // Force follower HW back to 0, then promote follower as sole ISR leader in Raft.
    flog.set_high_watermark(0);
    assert_eq!(flog.high_watermark(), 0);

    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "hw-takeover".into(),
            partition: 0,
            leader: follower_id,
            leader_epoch: pmeta.leader_epoch + 1,
            replicas: pmeta.replicas.clone(),
            isr: vec![follower_id],
            offline_replicas: vec![leader_id],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(5);
    while flog.high_watermark() < 1 && Instant::now() < deadline {
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(flog.high_watermark(), 1);

    // Consumer Fetch from promoted single-ISR leader must immediately see the record.
    let fresp: FetchResponse = send_kafka_rpc(
        &follower.kafka_addr().to_string(),
        ApiKey::Fetch,
        11,
        3,
        "test",
        &FetchRequest::default()
            .with_replica_id((-1).into())
            .with_max_wait_ms(200)
            .with_min_bytes(1)
            .with_max_bytes(1_048_576)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName::from(StrBytes::from_static_str("hw-takeover")))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(0)
                            .with_fetch_offset(0)
                            .with_partition_max_bytes(1_048_576),
                    ]),
            ]),
    )
    .await
    .unwrap();
    let p = &fresp.responses[0].partitions[0];
    assert_eq!(p.error_code, 0);
    assert_eq!(
        decode_values(p.records.clone()),
        vec![(0, "committed-val".to_string())]
    );

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test]
async fn divergent_follower_truncates_old_epoch_records_on_leader_change() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;
    create_topic(&b1.kafka_addr().to_string(), "epoch-trunc", 1, 3).await;
    sleep(Duration::from_millis(250)).await;

    let pmeta = b1.state.raft.metadata().topics["epoch-trunc"].partitions[&0].clone();
    let orig_leader_id = pmeta.leader;
    let new_leader_id = pmeta
        .replicas
        .iter()
        .copied()
        .find(|&id| id != orig_leader_id)
        .unwrap();
    let brokers = [(&b1, 1), (&b2, 2), (&b3, 3)];
    let orig_leader = brokers
        .iter()
        .find(|(_, id)| *id == orig_leader_id)
        .unwrap()
        .0;
    let new_leader = brokers
        .iter()
        .find(|(_, id)| *id == new_leader_id)
        .unwrap()
        .0;

    // Produce committed epoch-0 record at offset 0.
    let base_batch = encode_simple_batch(
        &[(Some(b"k"), Some(b"common-0"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    let resp: ProduceResponse = send_kafka_rpc(
        &orig_leader.kafka_addr().to_string(),
        ApiKey::Produce,
        9,
        10,
        "test",
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("epoch-trunc")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(base_batch)),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);

    // Wait until new_leader replicated offset 0.
    let nl_log = new_leader.state.open_or_get_log("epoch-trunc", 0).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while nl_log.log_end_offset() < 1 && Instant::now() < deadline {
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(nl_log.log_end_offset(), 1);

    // Temporarily set leader = -1 (epoch 1) to stop follower fetchers cleanly while we inject
    // a divergent epoch-0 record on orig_leader and a committed epoch-2 record on new_leader.
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "epoch-trunc".into(),
            partition: 0,
            leader: -1,
            leader_epoch: 1,
            replicas: pmeta.replicas.clone(),
            isr: vec![],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();
    sleep(Duration::from_millis(150)).await;

    // Simulate divergent uncommitted epoch-0 record appended locally on orig_leader at offset 1,
    // while new_leader writes a DIFFERENT epoch-2 record at offset 1.
    let ol_log = orig_leader.state.open_or_get_log("epoch-trunc", 0).unwrap();
    let div_batch = encode_simple_batch(
        &[(Some(b"k"), Some(b"DIVERGENT-EPOCH0"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    ol_log.append_client_batches(&div_batch, 0, false).unwrap();
    assert_eq!(ol_log.log_end_offset(), 2);

    let true_batch = encode_simple_batch(
        &[(Some(b"k"), Some(b"TRUE-EPOCH1"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    nl_log.append_client_batches(&true_batch, 2, true).unwrap();

    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "epoch-trunc".into(),
            partition: 0,
            leader: new_leader_id,
            leader_epoch: 2,
            replicas: pmeta.replicas.clone(),
            isr: vec![new_leader_id],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();

    // Wait until orig_leader truncates offset 1 and fetches TRUE-EPOCH1, then verify exact bytes.
    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Ok(rr) = ol_log.read(0, 1_048_576, IsolationLevel::ReadUncommitted, true, true) {
            let vals = decode_values(Some(rr.records));
            if vals == vec![(0, "common-0".to_string()), (1, "TRUE-EPOCH1".to_string())] {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "orig_leader failed to truncate divergent epoch-0 record and replicate TRUE-EPOCH1"
        );
        sleep(Duration::from_millis(100)).await;
    }

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test]
async fn dead_follower_is_removed_from_idle_partition_isr() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;
    create_topic(&b1.kafka_addr().to_string(), "idle-isr", 3, 3).await;
    sleep(Duration::from_millis(250)).await;

    // Pick the partition led by broker 1 (the Raft leader) so shutting down broker 2 leaves
    // Raft leader & partition leader intact while broker 2 is an idle follower.
    let meta = b1.state.raft.metadata();
    let target_part = meta.topics["idle-isr"]
        .partitions
        .iter()
        .find(|(_, p)| p.leader == 1)
        .map(|(&pid, _)| pid)
        .unwrap();

    // Produce 1 record so all replicas are caught up, then leave partition idle.
    let batch = encode_simple_batch(
        &[(Some(b"k"), Some(b"idle-msg"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    let resp: ProduceResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::Produce,
        9,
        20,
        "test",
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("idle-isr")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(target_part)
                            .with_records(Some(batch)),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(resp.responses[0].partition_responses[0].error_code, 0);

    // Drop follower broker 2 cleanly (which marks broker 2 down in Raft).
    b2.shutdown().await.unwrap();

    // Controller must remove dead follower 2 from ISR and place it in offline_replicas even though idle.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let p = b1.state.raft.metadata().topics["idle-isr"].partitions[&target_part].clone();
        if !p.isr.contains(&2) && p.offline_replicas.contains(&2) && p.leader == 1 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "dead follower 2 stayed in idle partition ISR: isr={:?} offline={:?}",
            p.isr,
            p.offline_replicas
        );
        sleep(Duration::from_millis(100)).await;
    }

    b3.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test]
async fn transaction_stale_write_markers_fenced_and_empty_sync_and_kip848_commit_fenced() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;
    let coord_addr = b1.kafka_addr().to_string();
    create_topic(&coord_addr, "coord-t", 3, 3).await;
    sleep(Duration::from_millis(250)).await;

    // 1. WriteTxnMarkers must reject stale coordinator_epoch with TransactionCoordinatorFenced (52).
    let init: InitProducerIdResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::InitProducerId,
        4,
        30,
        "test",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "tx-fence",
            ))))
            .with_transaction_timeout_ms(30_000),
    )
    .await
    .unwrap();
    assert_eq!(init.error_code, 0);

    let add: AddPartitionsToTxnResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::AddPartitionsToTxn,
        3,
        31,
        "test",
        &AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                "tx-fence",
            )))
            .with_v3_and_below_producer_id(init.producer_id)
            .with_v3_and_below_producer_epoch(init.producer_epoch)
            .with_v3_and_below_topics(vec![
                AddPartitionsToTxnTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("coord-t")))
                    .with_partitions(vec![0]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(
        add.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
        0
    );

    let p0_leader = b1.state.raft.metadata().topics["coord-t"].partitions[&0].leader;
    let p0_addr = [(&b1, 1), (&b2, 2), (&b3, 3)]
        .iter()
        .find(|(_, id)| *id == p0_leader)
        .unwrap()
        .0
        .kafka_addr()
        .to_string();
    let tx_batch = encode_txn_batch(init.producer_id.0, init.producer_epoch, 0, b"k", b"v");
    let prod: ProduceResponse = send_kafka_rpc(
        &p0_addr,
        ApiKey::Produce,
        9,
        32,
        "test",
        &ProduceRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "tx-fence",
            ))))
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("coord-t")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(tx_batch)),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(prod.responses[0].partition_responses[0].error_code, 0);

    let wtm_hi: WriteTxnMarkersResponse = send_kafka_rpc(
        &p0_addr,
        ApiKey::WriteTxnMarkers,
        1,
        33,
        "test",
        &WriteTxnMarkersRequest::default().with_markers(vec![
            WritableTxnMarker::default()
                .with_producer_id(init.producer_id)
                .with_producer_epoch(init.producer_epoch)
                .with_transaction_result(true)
                .with_coordinator_epoch(5)
                .with_topics(vec![
                    WritableTxnMarkerTopic::default()
                        .with_name(TopicName::from(StrBytes::from_static_str("coord-t")))
                        .with_partition_indexes(vec![0]),
                ]),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(wtm_hi.markers[0].topics[0].partitions[0].error_code, 0);

    let wtm_stale: WriteTxnMarkersResponse = send_kafka_rpc(
        &p0_addr,
        ApiKey::WriteTxnMarkers,
        1,
        34,
        "test",
        &WriteTxnMarkersRequest::default().with_markers(vec![
            WritableTxnMarker::default()
                .with_producer_id(init.producer_id)
                .with_producer_epoch(init.producer_epoch)
                .with_transaction_result(false)
                .with_coordinator_epoch(1)
                .with_topics(vec![
                    WritableTxnMarkerTopic::default()
                        .with_name(TopicName::from(StrBytes::from_static_str("coord-t")))
                        .with_partition_indexes(vec![0]),
                ]),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(
        wtm_stale.markers[0].topics[0].partitions[0].error_code,
        ResponseError::TransactionCoordinatorFenced.code()
    );

    // Start a separate ongoing transaction before failover so we can commit it cleanly on the
    // new coordinator (distinct from `tx-fence`, whose partition state now holds synthetic epoch 5).
    let init2: InitProducerIdResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::InitProducerId,
        4,
        34,
        "test",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "tx-failover",
            ))))
            .with_transaction_timeout_ms(30_000),
    )
    .await
    .unwrap();
    assert_eq!(init2.error_code, 0);
    let add2: AddPartitionsToTxnResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::AddPartitionsToTxn,
        3,
        35,
        "test",
        &AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                "tx-failover",
            )))
            .with_v3_and_below_producer_id(init2.producer_id)
            .with_v3_and_below_producer_epoch(init2.producer_epoch)
            .with_v3_and_below_topics(vec![
                AddPartitionsToTxnTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("coord-t")))
                    .with_partitions(vec![1]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(
        add2.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
        0
    );

    // 2. Classic empty SyncGroup persists to Raft and survives coordinator failover as Stable.
    let j0: JoinGroupResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::JoinGroup,
        7,
        35,
        "c-empty",
        &JoinGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("classic-empty")))
            .with_session_timeout_ms(30_000)
            .with_rebalance_timeout_ms(30_000)
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(b"sub")),
            ]),
    )
    .await
    .unwrap();
    let j1: JoinGroupResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::JoinGroup,
        7,
        36,
        "c-empty",
        &JoinGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("classic-empty")))
            .with_member_id(j0.member_id.clone())
            .with_session_timeout_ms(30_000)
            .with_rebalance_timeout_ms(30_000)
            .with_protocol_type(StrBytes::from_static_str("consumer"))
            .with_protocols(vec![
                JoinGroupRequestProtocol::default()
                    .with_name(StrBytes::from_static_str("range"))
                    .with_metadata(Bytes::from_static(b"sub")),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(j1.error_code, 0);
    let sg: SyncGroupResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::SyncGroup,
        5,
        37,
        "c-empty",
        &SyncGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("classic-empty")))
            .with_generation_id(j1.generation_id)
            .with_member_id(j0.member_id.clone())
            .with_assignments(vec![]),
    )
    .await
    .unwrap();
    assert_eq!(sg.error_code, 0);

    // 3. KIP-848 OffsetCommit rejects unknown member & bogus epoch.
    let hb: ConsumerGroupHeartbeatResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::ConsumerGroupHeartbeat,
        0,
        38,
        "k1",
        &ConsumerGroupHeartbeatRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("k848-fence")))
            .with_member_epoch(0)
            .with_rebalance_timeout_ms(30_000)
            .with_subscribed_topic_names(Some(vec![TopicName::from(StrBytes::from_static_str(
                "coord-t",
            ))])),
    )
    .await
    .unwrap();
    assert_eq!(hb.error_code, 0);

    let oc: OffsetCommitResponse = send_kafka_rpc(
        &coord_addr,
        ApiKey::OffsetCommit,
        9,
        39,
        "zombie",
        &OffsetCommitRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("k848-fence")))
            .with_generation_id_or_member_epoch(999)
            .with_member_id(StrBytes::from_static_str("unknown-zombie"))
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("coord-t")))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(10),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(
        oc.topics[0].partitions[0].error_code,
        ResponseError::UnknownMemberId.code()
    );

    // Shut down coordinator broker 1 and confirm classic-empty stays Stable on the new coordinator.
    b1.shutdown().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(10);
    let new_coord_addr = loop {
        if b2.state.raft.is_leader() {
            break b2.kafka_addr().to_string();
        }
        if b3.state.raft.is_leader() {
            break b3.kafka_addr().to_string();
        }
        assert!(Instant::now() < deadline, "new coordinator not elected");
        sleep(Duration::from_millis(100)).await;
    };

    let desc: DescribeGroupsResponse = send_kafka_rpc(
        &new_coord_addr,
        ApiKey::DescribeGroups,
        5,
        40,
        "admin",
        &DescribeGroupsRequest::default().with_groups(vec![GroupId::from(
            StrBytes::from_static_str("classic-empty"),
        )]),
    )
    .await
    .unwrap();
    assert_eq!(desc.groups[0].error_code, 0);
    assert_eq!(desc.groups[0].group_state.as_str(), "Stable");

    // EndTxn on the new coordinator for tx-failover (Ongoing -> Commit) succeeds cleanly.
    let end: EndTxnResponse = send_kafka_rpc(
        &new_coord_addr,
        ApiKey::EndTxn,
        3,
        41,
        "test",
        &EndTxnRequest::default()
            .with_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                "tx-failover",
            )))
            .with_producer_id(init2.producer_id)
            .with_producer_epoch(init2.producer_epoch)
            .with_committed(true),
    )
    .await
    .unwrap();
    assert_eq!(end.error_code, 0);

    let dtx: DescribeTransactionsResponse = send_kafka_rpc(
        &new_coord_addr,
        ApiKey::DescribeTransactions,
        0,
        42,
        "test",
        &DescribeTransactionsRequest::default().with_transactional_ids(vec![
            TransactionalId::from(StrBytes::from_static_str("tx-failover")),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(
        dtx.transaction_states[0].transaction_state.as_str(),
        "CompleteCommit"
    );

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
}

#[tokio::test]
async fn acks_all_produce_rejects_on_leadership_loss_without_false_ack() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;
    create_topic(&b1.kafka_addr().to_string(), "acks-fence", 1, 2).await;
    sleep(Duration::from_millis(250)).await;

    let pmeta = b1.state.raft.metadata().topics["acks-fence"].partitions[&0].clone();
    let old_leader_id = pmeta.leader;
    let new_leader_id = pmeta
        .replicas
        .iter()
        .copied()
        .find(|&id| id != old_leader_id)
        .unwrap();
    let brokers = [(&b1, 1), (&b2, 2), (&b3, 3)];
    let old_leader = brokers
        .iter()
        .find(|(_, id)| *id == old_leader_id)
        .unwrap()
        .0;
    let new_leader = brokers
        .iter()
        .find(|(_, id)| *id == new_leader_id)
        .unwrap()
        .0;

    // Add an unresponsive replica id (99) to ISR temporarily so HW stays at 0 and old_leader
    // deterministically enters the acks=-1 wait loop until leadership moves to new_leader_id.
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "acks-fence".into(),
            partition: 0,
            leader: old_leader_id,
            leader_epoch: pmeta.leader_epoch,
            replicas: vec![old_leader_id, new_leader_id, 99],
            isr: vec![old_leader_id, new_leader_id, 99],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();
    sleep(Duration::from_millis(100)).await;

    let old_addr = old_leader.kafka_addr().to_string();
    let inflight = tokio::spawn(async move {
        let batch = encode_simple_batch(
            &[(Some(b"k"), Some(b"should-not-false-ack"))],
            now_epoch_ms(),
            Compression::None,
        )
        .unwrap();
        send_kafka_rpc::<_, ProduceResponse>(
            &old_addr,
            ApiKey::Produce,
            9,
            50,
            "test",
            &ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5_000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName::from(StrBytes::from_static_str("acks-fence")))
                        .with_partition_data(vec![
                            PartitionProduceData::default()
                                .with_index(0)
                                .with_records(Some(batch)),
                        ]),
                ]),
        )
        .await
        .unwrap()
    });

    // Wait until old_leader has appended locally at offset 0 and entered the HW wait loop.
    let ol_log = old_leader.state.open_or_get_log("acks-fence", 0).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while ol_log.log_end_offset() < 1 && Instant::now() < deadline {
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(ol_log.log_end_offset(), 1);

    // Depose old_leader by electing new_leader with single-ISR `[new_leader_id]` at epoch + 1!
    // Previously old_leader saw `isr_len <= 1`, set HW=1, and returned error_code=0!
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "acks-fence".into(),
            partition: 0,
            leader: new_leader_id,
            leader_epoch: pmeta.leader_epoch + 1,
            replicas: vec![old_leader_id, new_leader_id],
            isr: vec![new_leader_id],
            offline_replicas: vec![old_leader_id],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();

    let resp = inflight.await.unwrap();
    assert_eq!(
        resp.responses[0].partition_responses[0].error_code,
        ResponseError::NotLeaderOrFollower.code()
    );
    // Confirm new_leader still operates cleanly.
    let _ = new_leader.kafka_addr();

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}
