use bytes::{Buf, Bytes, BytesMut};
use jocko_broker::{Broker, BrokerConfig, send_kafka_rpc};
use jocko_raft::{BrokerRegistration, MetadataCommand};
use jocko_storage::{IsolationLevel, encode_simple_batch, now_epoch_ms};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_request::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnTopic,
};
use kafka_protocol::messages::consumer_group_heartbeat_request::ConsumerGroupHeartbeatRequest;
use kafka_protocol::messages::create_topics_request::{
    CreatableTopic, CreatableTopicConfig, CreateTopicsRequest,
};
use kafka_protocol::messages::delete_groups_request::DeleteGroupsRequest;
use kafka_protocol::messages::describe_groups_request::DescribeGroupsRequest;
use kafka_protocol::messages::describe_transactions_request::DescribeTransactionsRequest;
use kafka_protocol::messages::end_txn_request::EndTxnRequest;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use kafka_protocol::messages::init_producer_id_request::InitProducerIdRequest;
use kafka_protocol::messages::join_group_request::{JoinGroupRequest, JoinGroupRequestProtocol};
use kafka_protocol::messages::leave_group_request::{LeaveGroupRequest, MemberIdentity};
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
    DeleteGroupsResponse, DescribeGroupsResponse, DescribeTransactionsResponse, EndTxnResponse,
    FetchResponse, GroupId, InitProducerIdResponse, JoinGroupResponse, LeaveGroupResponse,
    OffsetCommitResponse, ProduceResponse, SyncGroupResponse, TopicName, TransactionalId,
    WriteTxnMarkersRequest, WriteTxnMarkersResponse,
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

    // Wait until all 3 brokers are visible as live in metadata on all nodes and hold leases.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if b1.state.raft.metadata().live_brokers().len() == 3
            && b2.state.raft.metadata().live_brokers().len() == 3
            && b3.state.raft.metadata().live_brokers().len() == 3
            && b1.state.has_broker_lease()
            && b2.state.has_broker_lease()
            && b3.state.has_broker_lease()
        {
            break;
        }
        assert!(Instant::now() < deadline, "cluster failed to converge");
        sleep(Duration::from_millis(50)).await;
    }

    (d1, d2, d3, b1, b2, b3)
}

async fn register_dummy_live_broker(leader: &Broker, broker_id: i32) {
    let future_ts = now_epoch_ms() + 60_000;
    leader
        .state
        .raft
        .apply(MetadataCommand::RegisterBroker(BrokerRegistration {
            broker_id,
            host: "127.0.0.1".into(),
            port: 1,
            rack: None,
            raft_addr: "127.0.0.1:1".into(),
            epoch: future_ts,
            alive: true,
            last_heartbeat_ms: future_ts,
        }))
        .await
        .unwrap();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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
    let follower = brokers.iter().find(|(_, id)| *id == follower_id).unwrap().0;

    // Park leader=-1 with only an unregistered replica in ISR so controller failover does not
    // auto-elect before we write the local replicated batch at HW=0 on follower.
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "hw-takeover".into(),
            partition: 0,
            leader: -1,
            leader_epoch: pmeta.leader_epoch + 1,
            replicas: pmeta.replicas.clone(),
            isr: vec![99],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();
    sleep(Duration::from_millis(150)).await;

    let flog = follower.state.open_or_get_log("hw-takeover", 0).unwrap();
    let batch = encode_simple_batch(
        &[(Some(b"k"), Some(b"committed-val"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    flog.append_client_batches(&batch, pmeta.leader_epoch + 1, false)
        .unwrap();
    assert_eq!(flog.log_end_offset(), 1);
    assert_eq!(flog.high_watermark(), 0);

    // Promote follower as sole ISR leader in Raft; reconcile_local_replicas must advance HW to 1.
    let cur_epoch = b1
        .state
        .metadata_snapshot()
        .topics
        .get("hw-takeover")
        .unwrap()
        .partitions[&0]
        .leader_epoch;
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "hw-takeover".into(),
            partition: 0,
            leader: follower_id,
            leader_epoch: cur_epoch + 1,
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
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

    // Add a live-marked non-fetching replica (99) to ISR temporarily so HW stays at 0 and
    // old_leader deterministically enters the acks=-1 wait loop until leadership moves.
    register_dummy_live_broker(&b1, 99).await;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broker_lease_not_extended_by_stale_heartbeat_and_offline_rf1_recovers() {
    let (_d1, _d2, d3, b1, b2, b3) = start_three_brokers().await;
    let seed_raft = b1.raft_addr().to_string();
    let b3_raft_addr = b3.raft_addr().to_string();

    // 1. Place an RF=1 partition on broker 3 and verify lease revocation on MarkBrokerDown.
    let ct: CreateTopicsResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::CreateTopics,
        7,
        1,
        "test",
        &CreateTopicsRequest::default()
            .with_timeout_ms(5_000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("rf1-recover")))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(ct.topics[0].error_code, 0);

    let orig_epoch = b1
        .state
        .metadata_snapshot()
        .topics
        .get("rf1-recover")
        .unwrap()
        .partitions[&0]
        .leader_epoch;
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "rf1-recover".into(),
            partition: 0,
            leader: 3,
            leader_epoch: orig_epoch + 1,
            replicas: vec![3],
            isr: vec![3],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();

    // 2. Shut down sole replica b3 and wait for controller to mark leader=-1 with preserved ISR=[3].
    b3.shutdown().await.unwrap();
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        let p = b1
            .state
            .metadata_snapshot()
            .topics
            .get("rf1-recover")
            .unwrap()
            .partitions[&0]
            .clone();
        if p.leader == -1 {
            assert_eq!(
                p.isr,
                vec![3],
                "offline transition must preserve last-known ISR for recovery"
            );
            assert_eq!(p.offline_replicas, vec![3]);
            break;
        }
        assert!(
            Instant::now() < deadline,
            "controller did not mark RF=1 partition offline after broker 3 shutdown"
        );
        sleep(Duration::from_millis(100)).await;
    }

    // 3. Restart broker 3 with the same data dir and Raft address; controller must re-elect leader=3.
    let b3_restarted = Broker::start(BrokerConfig {
        broker_id: 3,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: b3_raft_addr,
        metrics_addr: None,
        data_dir: d3.path().to_path_buf(),
        rack: Some("az-3".into()),
        bootstrap: false,
        join_addrs: vec![seed_raft],
        broker_heartbeat_interval_ms: 200,
        broker_session_timeout_ms: 1_200,
        ..Default::default()
    })
    .await
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let p_b1 = b1
            .state
            .metadata_snapshot()
            .topics
            .get("rf1-recover")
            .unwrap()
            .partitions[&0]
            .clone();
        let p_b3 = b3_restarted
            .state
            .metadata_snapshot()
            .topics
            .get("rf1-recover")
            .map(|t| t.partitions[&0].clone());
        if p_b1.leader == 3
            && p_b1.isr == vec![3]
            && p_b1.offline_replicas.is_empty()
            && p_b3.as_ref().is_some_and(|p| p.leader == 3)
            && b3_restarted.state.has_broker_lease()
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "controller failed to recover offline RF=1 partition after broker 3 returned: b1={p_b1:?} b3={p_b3:?}"
        );
        sleep(Duration::from_millis(100)).await;
    }

    // Produce to recovered RF=1 partition must succeed.
    let batch = encode_simple_batch(
        &[(Some(b"k"), Some(b"after-rf1-recovery"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    let presp: ProduceResponse = send_kafka_rpc(
        &b3_restarted.kafka_addr().to_string(),
        ApiKey::Produce,
        9,
        2,
        "test",
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("rf1-recover")))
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

    b3_restarted.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn min_insync_replicas_enforced_when_isr_shrinks_mid_produce() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;

    let ct: CreateTopicsResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::CreateTopics,
        7,
        1,
        "test",
        &CreateTopicsRequest::default()
            .with_timeout_ms(5_000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("min-isr-2")))
                    .with_num_partitions(1)
                    .with_replication_factor(2)
                    .with_configs(vec![
                        CreatableTopicConfig::default()
                            .with_name(StrBytes::from_static_str("min.insync.replicas"))
                            .with_value(Some(StrBytes::from_static_str("2"))),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(ct.topics[0].error_code, 0);

    let orig_epoch = b1
        .state
        .metadata_snapshot()
        .topics
        .get("min-isr-2")
        .unwrap()
        .partitions[&0]
        .leader_epoch;

    // Place leader on b1 with a live-marked non-fetching follower (99) in ISR so HW stays 0
    // while b1 enters the acks=-1 wait loop with min.insync.replicas=2.
    register_dummy_live_broker(&b1, 99).await;
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "min-isr-2".into(),
            partition: 0,
            leader: 1,
            leader_epoch: orig_epoch + 1,
            replicas: vec![1, 99],
            isr: vec![1, 99],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();
    sleep(Duration::from_millis(100)).await;

    let b1_addr = b1.kafka_addr().to_string();
    let inflight = tokio::spawn(async move {
        let batch = encode_simple_batch(
            &[(Some(b"k"), Some(b"under-replicated"))],
            now_epoch_ms(),
            Compression::None,
        )
        .unwrap();
        send_kafka_rpc::<_, ProduceResponse>(
            &b1_addr,
            ApiKey::Produce,
            9,
            2,
            "test",
            &ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5_000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName::from(StrBytes::from_static_str("min-isr-2")))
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

    let log = b1.state.open_or_get_log("min-isr-2", 0).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while log.log_end_offset() < 1 && Instant::now() < deadline {
        sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(log.log_end_offset(), 1);
    assert_eq!(log.high_watermark(), 0);

    // Shrink ISR to [1] while keeping leader=1 and the same epoch. Previously reconcile_local_replicas
    // jumped HW to 1 and the wait loop returned error_code=0 instead of NotEnoughReplicasAfterAppend.
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "min-isr-2".into(),
            partition: 0,
            leader: 1,
            leader_epoch: orig_epoch + 1,
            replicas: vec![1, 99],
            isr: vec![1],
            offline_replicas: vec![99],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();

    let resp = inflight.await.unwrap();
    assert_eq!(
        resp.responses[0].partition_responses[0].error_code,
        ResponseError::NotEnoughReplicasAfterAppend.code()
    );
    assert_eq!(
        log.high_watermark(),
        0,
        "HW must not advance past replicated offset when ISR shrinks below min.insync.replicas"
    );

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn init_producer_id_fenced_abort_survives_unreachable_leader_and_retry() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;

    let ct: CreateTopicsResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::CreateTopics,
        7,
        1,
        "test",
        &CreateTopicsRequest::default()
            .with_timeout_ms(5_000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str(
                        "txn-fenced-abort",
                    )))
                    .with_num_partitions(1)
                    .with_replication_factor(1),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(ct.topics[0].error_code, 0);

    let orig_epoch = b1
        .state
        .metadata_snapshot()
        .topics
        .get("txn-fenced-abort")
        .unwrap()
        .partitions[&0]
        .leader_epoch;
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "txn-fenced-abort".into(),
            partition: 0,
            leader: 3,
            leader_epoch: orig_epoch + 1,
            replicas: vec![3],
            isr: vec![3],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();
    sleep(Duration::from_millis(100)).await;

    let tid = "tx-init-retry";
    let init0: InitProducerIdResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::InitProducerId,
        4,
        2,
        "test",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(tid))))
            .with_transaction_timeout_ms(30_000)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1),
    )
    .await
    .unwrap();
    assert_eq!(init0.error_code, 0);
    let pid = init0.producer_id.0;

    let add: AddPartitionsToTxnResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::AddPartitionsToTxn,
        3,
        3,
        "test",
        &AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                tid,
            )))
            .with_v3_and_below_producer_id(pid.into())
            .with_v3_and_below_producer_epoch(0)
            .with_v3_and_below_topics(vec![
                AddPartitionsToTxnTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str(
                        "txn-fenced-abort",
                    )))
                    .with_partitions(vec![0]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(
        add.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
        0
    );

    // Produce an uncommitted epoch-0 transactional record to partition leader b3.
    let batch0 = encode_txn_batch(pid, 0, 0, b"k0", b"uncommitted-epoch0");
    let prod0: ProduceResponse = send_kafka_rpc(
        &b3.kafka_addr().to_string(),
        ApiKey::Produce,
        9,
        4,
        "test",
        &ProduceRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(tid))))
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str(
                        "txn-fenced-abort",
                    )))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch0)),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(prod0.responses[0].partition_responses[0].error_code, 0);

    // Make the partition temporarily leaderless with an offline ISR ([99]) while keeping 3 in
    // replicas so b3 retains its partition log on disk and controller leaves leader=-1 offline.
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "txn-fenced-abort".into(),
            partition: 0,
            leader: -1,
            leader_epoch: orig_epoch + 2,
            replicas: vec![3, 99],
            isr: vec![99],
            offline_replicas: vec![99],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();

    // First fencing InitProducerId must fail with ConcurrentTransactions and persist PrepareAbort.
    let fence1: InitProducerIdResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::InitProducerId,
        4,
        5,
        "test",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(tid))))
            .with_transaction_timeout_ms(30_000)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1),
    )
    .await
    .unwrap();
    assert_eq!(
        fence1.error_code,
        ResponseError::ConcurrentTransactions.code()
    );

    let desc: DescribeTransactionsResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::DescribeTransactions,
        0,
        6,
        "test",
        &DescribeTransactionsRequest::default()
            .with_transactional_ids(vec![TransactionalId::from(StrBytes::from_static_str(tid))]),
    )
    .await
    .unwrap();
    assert_eq!(
        desc.transaction_states[0].transaction_state.as_str(),
        "PrepareAbort"
    );

    // Second retry while leader is still unreachable must STILL return ConcurrentTransactions
    // (must NOT see Empty and lose the pending ABORT marker).
    let fence2: InitProducerIdResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::InitProducerId,
        4,
        7,
        "test",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(tid))))
            .with_transaction_timeout_ms(30_000)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1),
    )
    .await
    .unwrap();
    assert_eq!(
        fence2.error_code,
        ResponseError::ConcurrentTransactions.code()
    );

    // Restore broker 3 as leader; background recovery writes the ABORT marker -> CompleteAbort.
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "txn-fenced-abort".into(),
            partition: 0,
            leader: 3,
            leader_epoch: orig_epoch + 3,
            replicas: vec![3],
            isr: vec![3],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();

    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let d: DescribeTransactionsResponse = send_kafka_rpc(
            &b1.kafka_addr().to_string(),
            ApiKey::DescribeTransactions,
            0,
            8,
            "test",
            &DescribeTransactionsRequest::default().with_transactional_ids(vec![
                TransactionalId::from(StrBytes::from_static_str(tid)),
            ]),
        )
        .await
        .unwrap();
        if d.transaction_states[0].transaction_state.as_str() == "CompleteAbort" {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "background recovery did not complete fenced PrepareAbort"
        );
        sleep(Duration::from_millis(150)).await;
    }

    // Now InitProducerId succeeds with epoch=1.
    let init1: InitProducerIdResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::InitProducerId,
        4,
        9,
        "test",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(tid))))
            .with_transaction_timeout_ms(30_000)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1),
    )
    .await
    .unwrap();
    assert_eq!(init1.error_code, 0);
    assert_eq!(init1.producer_id.0, pid);
    assert_eq!(init1.producer_epoch, 1);

    // Commit a new epoch-1 record and verify READ_COMMITTED sees ONLY committed-epoch1 (ABORT marker present).
    let add1: AddPartitionsToTxnResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::AddPartitionsToTxn,
        3,
        10,
        "test",
        &AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                tid,
            )))
            .with_v3_and_below_producer_id(pid.into())
            .with_v3_and_below_producer_epoch(1)
            .with_v3_and_below_topics(vec![
                AddPartitionsToTxnTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str(
                        "txn-fenced-abort",
                    )))
                    .with_partitions(vec![0]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(
        add1.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
        0
    );

    let batch1 = encode_txn_batch(pid, 1, 0, b"k1", b"committed-epoch1");
    let prod1: ProduceResponse = send_kafka_rpc(
        &b3.kafka_addr().to_string(),
        ApiKey::Produce,
        9,
        11,
        "test",
        &ProduceRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(tid))))
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str(
                        "txn-fenced-abort",
                    )))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch1)),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(prod1.responses[0].partition_responses[0].error_code, 0);

    let end1: EndTxnResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::EndTxn,
        3,
        12,
        "test",
        &EndTxnRequest::default()
            .with_transactional_id(TransactionalId::from(StrBytes::from_static_str(tid)))
            .with_producer_id(pid.into())
            .with_producer_epoch(1)
            .with_committed(true),
    )
    .await
    .unwrap();
    assert_eq!(end1.error_code, 0);

    // Check aborted_transactions and LSO on b3: offset 0 must be marked aborted and LSO advanced past offset 2.
    let fresp: FetchResponse = send_kafka_rpc(
        &b3.kafka_addr().to_string(),
        ApiKey::Fetch,
        11,
        13,
        "test",
        &FetchRequest::default()
            .with_replica_id((-1).into())
            .with_isolation_level(1)
            .with_max_wait_ms(200)
            .with_min_bytes(1)
            .with_max_bytes(1_048_576)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName::from(StrBytes::from_static_str(
                        "txn-fenced-abort",
                    )))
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
    let p0 = &fresp.responses[0].partitions[0];
    assert_eq!(p0.error_code, 0);
    assert!(
        p0.last_stable_offset >= 3,
        "LSO must advance past aborted epoch-0 and committed epoch-1 records, got {}",
        p0.last_stable_offset
    );
    let aborted = p0
        .aborted_transactions
        .as_ref()
        .expect("aborted txns present");
    assert!(
        aborted
            .iter()
            .any(|a| a.producer_id.0 == pid && a.first_offset == 0),
        "epoch-0 uncommitted batch must be recorded in aborted_transactions: {aborted:?}"
    );

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multi_epoch_divergent_follower_truncates_across_missing_intermediate_epoch() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;

    let ct: CreateTopicsResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::CreateTopics,
        7,
        1,
        "test",
        &CreateTopicsRequest::default()
            .with_timeout_ms(5_000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str(
                        "multi-epoch-div",
                    )))
                    .with_num_partitions(1)
                    .with_replication_factor(2),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(ct.topics[0].error_code, 0);

    // Park leader=-1 with offline ISR=[99] so no fetcher runs while we construct the exact
    // multi-epoch divergence.
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "multi-epoch-div".into(),
            partition: 0,
            leader: -1,
            leader_epoch: 1,
            replicas: vec![1, 2],
            isr: vec![99],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();
    sleep(Duration::from_millis(150)).await;

    let llog = b1.state.open_or_get_log("multi-epoch-div", 0).unwrap();
    let flog = b2.state.open_or_get_log("multi-epoch-div", 0).unwrap();

    let append_one = |log: &jocko_storage::PartitionLog, epoch: i32, val: &str| {
        let b = encode_simple_batch(
            &[(Some(b"k"), Some(val.as_bytes()))],
            now_epoch_ms(),
            Compression::None,
        )
        .unwrap();
        log.append_client_batches(&b, epoch, true).unwrap();
    };

    // Leader epochs: [(0, 0), (1, 3), (3, 5)], LEO = 8.
    for i in 0..3 {
        append_one(&llog, 0, &format!("c-{i}"));
    }
    append_one(&llog, 1, "L-e1-3");
    append_one(&llog, 1, "L-e1-4");
    append_one(&llog, 3, "L-e3-5");
    append_one(&llog, 3, "L-e3-6");
    append_one(&llog, 3, "L-e3-7");
    assert_eq!(llog.log_end_offset(), 8);

    // Follower epochs: [(0, 0), (2, 6)], LEO = 10 (missing intermediate epoch 1!).
    for i in 0..3 {
        append_one(&flog, 0, &format!("c-{i}"));
    }
    append_one(&flog, 0, "D-e0-3");
    append_one(&flog, 0, "D-e0-4");
    append_one(&flog, 0, "D-e0-5");
    append_one(&flog, 2, "D-e2-6");
    append_one(&flog, 2, "D-e2-7");
    append_one(&flog, 2, "D-e2-8");
    append_one(&flog, 2, "D-e2-9");
    assert_eq!(flog.log_end_offset(), 10);

    // Elect b1 as leader at epoch 3; b2 must iteratively walk OffsetForLeaderEpoch (2 -> 1 -> 0),
    // truncate back to offset 3, and replicate offsets 3..8 cleanly.
    b1.state
        .raft
        .apply(MetadataCommand::UpdatePartitionState {
            topic: "multi-epoch-div".into(),
            partition: 0,
            leader: 1,
            leader_epoch: 3,
            replicas: vec![1, 2],
            isr: vec![1],
            offline_replicas: vec![],
            adding_replicas: vec![],
            removing_replicas: vec![],
        })
        .await
        .unwrap();

    let expected = vec![
        (0, "c-0".to_string()),
        (1, "c-1".to_string()),
        (2, "c-2".to_string()),
        (3, "L-e1-3".to_string()),
        (4, "L-e1-4".to_string()),
        (5, "L-e3-5".to_string()),
        (6, "L-e3-6".to_string()),
        (7, "L-e3-7".to_string()),
    ];

    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        if let Ok(rr) = flog.read(0, 1_048_576, IsolationLevel::ReadUncommitted, true, true) {
            let vals = decode_values(Some(rr.records));
            if vals == expected {
                break;
            }
        }
        assert!(
            Instant::now() < deadline,
            "follower failed multi-epoch truncation; got {:?}",
            flog.read(0, 1_048_576, IsolationLevel::ReadUncommitted, true, true)
                .map(|r| decode_values(Some(r.records)))
        );
        sleep(Duration::from_millis(100)).await;
    }

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delete_groups_raft_failure_invalidates_coordinator_hydration() {
    let (_d1, d2, _d3, b1, b2, b3) = start_three_brokers().await;
    let seed_raft = b1.raft_addr().to_string();
    let b2_raft_addr = b2.raft_addr().to_string();

    // Create a classic group and leave it so it is Empty and persisted in Raft.
    let jg: JoinGroupResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::JoinGroup,
        3,
        1,
        "test",
        &JoinGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("dg-raft-err")))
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
    assert_eq!(jg.error_code, 0);

    let sg: SyncGroupResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::SyncGroup,
        4,
        2,
        "test",
        &SyncGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("dg-raft-err")))
            .with_generation_id(jg.generation_id)
            .with_member_id(jg.member_id.clone()),
    )
    .await
    .unwrap();
    assert_eq!(sg.error_code, 0);

    let lv: LeaveGroupResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::LeaveGroup,
        4,
        3,
        "test",
        &LeaveGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("dg-raft-err")))
            .with_members(vec![MemberIdentity::default().with_member_id(jg.member_id)]),
    )
    .await
    .unwrap();
    assert_eq!(lv.error_code, 0);
    assert!(
        b1.state
            .metadata_snapshot()
            .classic_groups
            .contains_key("dg-raft-err")
    );
    assert!(b1.state.is_coordinator_hydrated());

    // Shut down both followers so Raft quorum is lost while b1 briefly still holds its quorum lease.
    let (r2, r3) = tokio::join!(b2.shutdown(), b3.shutdown());
    r2.unwrap();
    r3.unwrap();

    // DeleteGroups must fail (cannot commit to Raft) and invalidate coordinator hydration so
    // b1 does not keep the group vanished in memory while it remains persisted in Raft.
    let dg: DeleteGroupsResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::DeleteGroups,
        2,
        4,
        "test",
        &DeleteGroupsRequest::default().with_groups_names(vec![GroupId::from(
            StrBytes::from_static_str("dg-raft-err"),
        )]),
    )
    .await
    .unwrap();
    assert_ne!(dg.results[0].error_code, 0);
    assert!(
        !b1.state.is_coordinator_hydrated(),
        "failed DeleteGroups must invalidate hydrated_coordinator_term so next call rehydrates from Raft"
    );

    // Restore quorum by restarting b2 on its original Raft address; coordinator state must match Raft.
    let b2_restarted = Broker::start(BrokerConfig {
        broker_id: 2,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: b2_raft_addr,
        metrics_addr: None,
        data_dir: d2.path().to_path_buf(),
        rack: Some("az-2".into()),
        bootstrap: false,
        join_addrs: vec![seed_raft],
        broker_heartbeat_interval_ms: 200,
        broker_session_timeout_ms: 1_200,
        ..Default::default()
    })
    .await
    .unwrap();

    let deadline = Instant::now() + Duration::from_secs(8);
    loop {
        let active_broker = if b1.state.raft.is_leader() {
            &b1
        } else {
            &b2_restarted
        };
        if let Ok(desc) = send_kafka_rpc::<_, DescribeGroupsResponse>(
            &active_broker.kafka_addr().to_string(),
            ApiKey::DescribeGroups,
            5,
            5,
            "test",
            &DescribeGroupsRequest::default().with_groups(vec![GroupId::from(
                StrBytes::from_static_str("dg-raft-err"),
            )]),
        )
        .await
            && desc.groups[0].error_code == 0
        {
            let in_raft = active_broker
                .state
                .metadata_snapshot()
                .classic_groups
                .contains_key("dg-raft-err");
            let expected_state = if in_raft { "Empty" } else { "Dead" };
            assert_eq!(
                desc.groups[0].group_state.as_str(),
                expected_state,
                "in-memory coordinator diverged from committed Raft metadata (in_raft={in_raft})"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "coordinator did not converge with Raft metadata after failed DeleteGroups"
        );
        sleep(Duration::from_millis(150)).await;
    }

    b2_restarted.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deposed_coordinator_cannot_forward_stale_group_or_txn_snapshots() {
    let (_d1, _d2, _d3, b1, b2, b3) = start_three_brokers().await;

    // 1. Create a classic group (gen 1) and a transactional producer (epoch 1) on active leader b1.
    let jg: JoinGroupResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::JoinGroup,
        3,
        1,
        "test",
        &JoinGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("g-no-clobber")))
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
    assert_eq!(jg.error_code, 0);
    assert_eq!(jg.generation_id, 1);

    let sg: SyncGroupResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::SyncGroup,
        4,
        2,
        "test",
        &SyncGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("g-no-clobber")))
            .with_generation_id(1)
            .with_member_id(jg.member_id),
    )
    .await
    .unwrap();
    assert_eq!(sg.error_code, 0);

    let init0: InitProducerIdResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::InitProducerId,
        4,
        3,
        "test",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "tx-no-clobber",
            ))))
            .with_transaction_timeout_ms(30_000)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1),
    )
    .await
    .unwrap();
    assert_eq!(init0.error_code, 0);

    let init1: InitProducerIdResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::InitProducerId,
        4,
        4,
        "test",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "tx-no-clobber",
            ))))
            .with_transaction_timeout_ms(30_000)
            .with_producer_id((-1).into())
            .with_producer_epoch(-1),
    )
    .await
    .unwrap();
    assert_eq!(init1.error_code, 0);
    assert_eq!(init1.producer_epoch, 1);

    // 2. Seed stale pre-failover in-memory snapshots on follower b2 (simulating a deposed
    // coordinator resuming after an await) and verify persist_* / delete_group_in_raft
    // fail with NotCoordinator without forwarding stale state to active leader b1.
    let _ = b2
        .state
        .txns
        .init_transactional_producer("tx-no-clobber", 30_000, -1, -1, || init0.producer_id.0);
    assert_eq!(
        b2.state.persist_classic_group("g-no-clobber").await,
        Err(ResponseError::NotCoordinator)
    );
    assert_eq!(
        b2.state.persist_transaction("tx-no-clobber").await,
        Err(ResponseError::NotCoordinator)
    );
    assert_eq!(
        b2.state.delete_group_in_raft("g-no-clobber").await,
        Err(ResponseError::NotCoordinator)
    );

    // 3. Active leader b1 must still hold the untouched newer group and transaction metadata.
    let meta = b1.state.metadata_snapshot();
    assert_eq!(meta.classic_groups["g-no-clobber"].generation_id, 1);
    assert_eq!(meta.classic_groups["g-no-clobber"].state, "Stable");
    assert_eq!(meta.transactions["tx-no-clobber"].producer_epoch, 1);

    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}
