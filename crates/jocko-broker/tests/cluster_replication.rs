use jocko_broker::{Broker, BrokerConfig, send_kafka_rpc};
use jocko_storage::{encode_simple_batch, now_epoch_ms};
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreateTopicsRequest};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use kafka_protocol::messages::metadata_request::{MetadataRequest, MetadataRequestTopic};
use kafka_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use kafka_protocol::messages::{
    ApiKey, CreateTopicsResponse, FetchResponse, MetadataResponse, ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use tempfile::TempDir;
use tokio::time::{Duration, sleep};

#[tokio::test]
async fn three_broker_cluster_replication_acks_all_and_leader_failover() {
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
        broker_heartbeat_interval_ms: 250,
        broker_session_timeout_ms: 1_000,
        ..Default::default()
    })
    .await
    .unwrap();
    let seed_raft = b1.raft_addr().to_string();

    let b2 = Broker::start(BrokerConfig {
        broker_id: 2,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: d2.path().to_path_buf(),
        rack: Some("az-2".into()),
        bootstrap: false,
        join_addrs: vec![seed_raft.clone()],
        broker_heartbeat_interval_ms: 250,
        broker_session_timeout_ms: 1_000,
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
        join_addrs: vec![seed_raft],
        broker_heartbeat_interval_ms: 250,
        broker_session_timeout_ms: 1_000,
        ..Default::default()
    })
    .await
    .unwrap();

    // Wait until all 3 brokers are visible in cluster metadata.
    for _ in 0..40 {
        if b1.state.metadata_snapshot().live_brokers().len() == 3
            && b2.state.metadata_snapshot().live_brokers().len() == 3
            && b3.state.metadata_snapshot().live_brokers().len() == 3
        {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(b1.state.metadata_snapshot().live_brokers().len(), 3);

    // Create RF=3 topic via FOLLOWER broker b3 (verifies KIP-590 controller forwarding!).
    let ct: CreateTopicsResponse = send_kafka_rpc(
        &b3.kafka_addr().to_string(),
        ApiKey::CreateTopics,
        7,
        1,
        "cluster-test",
        &CreateTopicsRequest::default()
            .with_timeout_ms(5000)
            .with_topics(vec![
                CreatableTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("replicated-t")))
                    .with_num_partitions(3)
                    .with_replication_factor(3),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(ct.topics[0].error_code, 0);

    // Wait for metadata convergence across all 3 brokers.
    for _ in 0..40 {
        if b1
            .state
            .metadata_snapshot()
            .topics
            .contains_key("replicated-t")
            && b2
                .state
                .metadata_snapshot()
                .topics
                .contains_key("replicated-t")
            && b3
                .state
                .metadata_snapshot()
                .topics
                .contains_key("replicated-t")
        {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }

    // Locate leader of partition 0.
    let md: MetadataResponse = send_kafka_rpc(
        &b1.kafka_addr().to_string(),
        ApiKey::Metadata,
        12,
        2,
        "cluster-test",
        &MetadataRequest::default().with_topics(Some(vec![
            MetadataRequestTopic::default().with_name(Some(TopicName::from(
                StrBytes::from_static_str("replicated-t"),
            ))),
        ])),
    )
    .await
    .unwrap();
    let p0 = md.topics[0]
        .partitions
        .iter()
        .find(|p| p.partition_index == 0)
        .unwrap();
    assert_eq!(p0.replica_nodes.len(), 3);
    assert_eq!(p0.isr_nodes.len(), 3);
    let leader_id = p0.leader_id.0;

    let addr_for = |id: i32| match id {
        1 => b1.kafka_addr().to_string(),
        2 => b2.kafka_addr().to_string(),
        3 => b3.kafka_addr().to_string(),
        _ => unreachable!(),
    };

    // Produce 3 batches with acks = -1 (all) to partition 0's leader!
    // This ONLY succeeds after followers fetch and advance HW!
    for i in 0..3 {
        let msg = format!("replicated-msg-{i}");
        let batch = encode_simple_batch(
            &[(Some(b"k"), Some(msg.as_bytes()))],
            now_epoch_ms(),
            Compression::None,
        )
        .unwrap();
        let prod: ProduceResponse = send_kafka_rpc(
            &addr_for(leader_id),
            ApiKey::Produce,
            9,
            10 + i,
            "p",
            &ProduceRequest::default()
                .with_acks(-1)
                .with_timeout_ms(5_000)
                .with_topic_data(vec![
                    TopicProduceData::default()
                        .with_name(TopicName::from(StrBytes::from_static_str("replicated-t")))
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
        assert_eq!(
            prod.responses[0].partition_responses[0].base_offset,
            i as i64
        );
    }

    // Verify all 3 replicas have replicated all 3 records on disk.
    for _ in 0..40 {
        let l1 = b1
            .state
            .open_or_get_log("replicated-t", 0)
            .unwrap()
            .log_end_offset();
        let l2 = b2
            .state
            .open_or_get_log("replicated-t", 0)
            .unwrap()
            .log_end_offset();
        let l3 = b3
            .state
            .open_or_get_log("replicated-t", 0)
            .unwrap()
            .log_end_offset();
        if l1 == 3 && l2 == 3 && l3 == 3 {
            break;
        }
        sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        b1.state
            .open_or_get_log("replicated-t", 0)
            .unwrap()
            .log_end_offset(),
        3
    );
    assert_eq!(
        b2.state
            .open_or_get_log("replicated-t", 0)
            .unwrap()
            .log_end_offset(),
        3
    );
    assert_eq!(
        b3.state
            .open_or_get_log("replicated-t", 0)
            .unwrap()
            .log_end_offset(),
        3
    );

    // Failover test: shut down partition 0's current leader!
    let mut survivors: Vec<(i32, Broker)> = Vec::new();
    for (id, brk) in [(1, b1), (2, b2), (3, b3)] {
        if id == leader_id {
            brk.shutdown().await.unwrap();
        } else {
            survivors.push((id, brk));
        }
    }

    // Wait for controller to elect a new leader with leader_epoch >= 1.
    let mut new_leader = -1;
    let mut new_epoch = 0;
    for _ in 0..60 {
        let meta = survivors[0].1.state.metadata_snapshot();
        if let Some(p) = meta
            .topics
            .get("replicated-t")
            .and_then(|t| t.partitions.get(&0))
            && p.leader != leader_id
            && p.leader > 0
        {
            new_leader = p.leader;
            new_epoch = p.leader_epoch;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        new_leader > 0 && new_leader != leader_id,
        "expected failover to surviving replica"
    );
    assert!(new_epoch >= 1);

    let new_leader_addr = survivors
        .iter()
        .find(|(id, _)| *id == new_leader)
        .unwrap()
        .1
        .kafka_addr()
        .to_string();

    // Produce a 4th message to the NEW leader and verify all 4 messages are readable!
    let batch4 = encode_simple_batch(
        &[(Some(b"k"), Some(b"after-failover"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    let prod4: ProduceResponse = send_kafka_rpc(
        &new_leader_addr,
        ApiKey::Produce,
        9,
        20,
        "p",
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("replicated-t")))
                    .with_partition_data(vec![
                        PartitionProduceData::default()
                            .with_index(0)
                            .with_records(Some(batch4)),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(prod4.responses[0].partition_responses[0].error_code, 0);
    assert_eq!(prod4.responses[0].partition_responses[0].base_offset, 3);

    let fetch_all: FetchResponse = send_kafka_rpc(
        &new_leader_addr,
        ApiKey::Fetch,
        11,
        21,
        "c",
        &FetchRequest::default()
            .with_replica_id((-1).into())
            .with_max_wait_ms(100)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_session_id(0)
            .with_session_epoch(-1)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName::from(StrBytes::from_static_str("replicated-t")))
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
    let mut raw = fetch_all.responses[0].partitions[0]
        .records
        .clone()
        .unwrap();
    let recs: Vec<_> = RecordBatchDecoder::decode_all(&mut raw)
        .unwrap()
        .into_iter()
        .flat_map(|s| s.records)
        .collect();
    assert_eq!(recs.len(), 4);
    assert_eq!(
        recs[0].value.as_deref(),
        Some(b"replicated-msg-0".as_slice())
    );
    assert_eq!(recs[3].value.as_deref(), Some(b"after-failover".as_slice()));

    for (_, brk) in survivors {
        brk.shutdown().await.unwrap();
    }
}
