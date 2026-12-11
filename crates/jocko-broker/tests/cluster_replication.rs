use bytes::Bytes;
use jocko_broker::{Broker, BrokerConfig, send_kafka_rpc};
use jocko_security::{SaslMechanism, SecurityProtocol, TlsConfig};
use jocko_storage::{encode_simple_batch, now_epoch_ms};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_request::{
    AddPartitionsToTxnRequest, AddPartitionsToTxnTopic,
};
use kafka_protocol::messages::alter_partition_reassignments_request::{
    AlterPartitionReassignmentsRequest, ReassignablePartition, ReassignableTopic,
};
use kafka_protocol::messages::consumer_group_heartbeat_request::ConsumerGroupHeartbeatRequest;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreateTopicsRequest};
use kafka_protocol::messages::describe_producers_request::{
    DescribeProducersRequest, TopicRequest as DescribeProducersTopic,
};
use kafka_protocol::messages::end_txn_request::EndTxnRequest;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchRequest, FetchTopic};
use kafka_protocol::messages::heartbeat_request::HeartbeatRequest;
use kafka_protocol::messages::init_producer_id_request::InitProducerIdRequest;
use kafka_protocol::messages::join_group_request::{JoinGroupRequest, JoinGroupRequestProtocol};
use kafka_protocol::messages::list_groups_request::ListGroupsRequest;
use kafka_protocol::messages::list_partition_reassignments_request::ListPartitionReassignmentsRequest;
use kafka_protocol::messages::metadata_request::{MetadataRequest, MetadataRequestTopic};
use kafka_protocol::messages::offset_commit_request::{
    OffsetCommitRequest, OffsetCommitRequestPartition, OffsetCommitRequestTopic,
};
use kafka_protocol::messages::produce_request::{
    PartitionProduceData, ProduceRequest, TopicProduceData,
};
use kafka_protocol::messages::sync_group_request::{SyncGroupRequest, SyncGroupRequestAssignment};
use kafka_protocol::messages::{
    AddPartitionsToTxnResponse, AlterPartitionReassignmentsResponse, ApiKey,
    ConsumerGroupHeartbeatResponse, CreateTopicsResponse, DescribeProducersResponse,
    EndTxnResponse, FetchResponse, GroupId, HeartbeatResponse, InitProducerIdResponse,
    JoinGroupResponse, ListGroupsResponse, ListPartitionReassignmentsResponse, MetadataResponse,
    OffsetCommitResponse, ProduceResponse, SyncGroupResponse, TopicName, TransactionalId,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use rdkafka::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord};
use std::collections::BTreeMap;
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

    // Regression: DescribeProducers must work on follower replicas as well as the leader.
    let follower_id = [1, 2, 3].into_iter().find(|&id| id != leader_id).unwrap();
    let dp_follower: DescribeProducersResponse = send_kafka_rpc(
        &addr_for(follower_id),
        ApiKey::DescribeProducers,
        0,
        20,
        "admin",
        &DescribeProducersRequest::default().with_topics(vec![
            DescribeProducersTopic::default()
                .with_name(TopicName::from(StrBytes::from_static_str("replicated-t")))
                .with_partition_indexes(vec![0]),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(dp_follower.topics[0].partitions[0].error_code, 0);

    // Regression: ListGroups on a multi-broker cluster only reports groups from the coordinator
    // broker so AdminClient.listGroups() sees no duplicates across brokers.
    let coord_id = b1.state.coordinator_broker().broker_id;
    let non_coord_id = [1, 2, 3].into_iter().find(|&id| id != coord_id).unwrap();
    let oc: OffsetCommitResponse = send_kafka_rpc(
        &addr_for(coord_id),
        ApiKey::OffsetCommit,
        9,
        21,
        "admin",
        &OffsetCommitRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("cluster-grp")))
            .with_generation_id_or_member_epoch(-1)
            .with_topics(vec![
                OffsetCommitRequestTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("replicated-t")))
                    .with_partitions(vec![
                        OffsetCommitRequestPartition::default()
                            .with_partition_index(0)
                            .with_committed_offset(2),
                    ]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(oc.topics[0].partitions[0].error_code, 0);

    let lg_coord: ListGroupsResponse = send_kafka_rpc(
        &addr_for(coord_id),
        ApiKey::ListGroups,
        5,
        22,
        "admin",
        &ListGroupsRequest::default(),
    )
    .await
    .unwrap();
    assert!(
        lg_coord
            .groups
            .iter()
            .any(|g| g.group_id.as_str() == "cluster-grp")
    );
    let lg_follower: ListGroupsResponse = send_kafka_rpc(
        &addr_for(non_coord_id),
        ApiKey::ListGroups,
        5,
        23,
        "admin",
        &ListGroupsRequest::default(),
    )
    .await
    .unwrap();
    assert!(
        lg_follower.groups.is_empty(),
        "non-coordinator broker should return empty ListGroups, got {:?}",
        lg_follower.groups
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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_broker_sasl_ssl_replication_and_acks_all() {
    let tmp = TempDir::new().unwrap();
    let mut ca_params = rcgen::CertificateParams::new(Vec::new()).unwrap();
    ca_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "JockoTestCA");
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![
        rcgen::KeyUsagePurpose::KeyCertSign,
        rcgen::KeyUsagePurpose::CrlSign,
    ];
    let ca_key = rcgen::KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
    let ca_path = tmp.path().join("ca.crt");
    std::fs::write(&ca_path, ca_cert.pem()).unwrap();

    let mut server_params =
        rcgen::CertificateParams::new(vec!["127.0.0.1".into(), "localhost".into()]).unwrap();
    server_params
        .distinguished_name
        .push(rcgen::DnType::CommonName, "JockoBroker");
    server_params.extended_key_usages = vec![
        rcgen::ExtendedKeyUsagePurpose::ServerAuth,
        rcgen::ExtendedKeyUsagePurpose::ClientAuth,
    ];
    let server_key = rcgen::KeyPair::generate().unwrap();
    let server_cert = server_params.signed_by(&server_key, &ca_issuer).unwrap();
    let cert_path = tmp.path().join("server.crt");
    let key_path = tmp.path().join("server.key");
    std::fs::write(&cert_path, server_cert.pem()).unwrap();
    std::fs::write(&key_path, server_key.serialize_pem()).unwrap();

    let tls = TlsConfig {
        cert_path,
        key_path,
        client_ca_path: Some(ca_path.clone()),
        require_client_auth: false,
    };
    let sasl_users = BTreeMap::from([
        ("kafka".into(), "kafka-secret".into()),
        ("client".into(), "client-secret".into()),
    ]);

    let b1 = Broker::start(BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().join("b1"),
        bootstrap: true,
        security_protocol: SecurityProtocol::SaslSsl,
        tls: Some(tls.clone()),
        inter_broker_sasl_user: Some("kafka".into()),
        inter_broker_sasl_mechanism: Some(SaslMechanism::Plain),
        sasl_mechanisms: vec![SaslMechanism::Plain, SaslMechanism::ScramSha256],
        sasl_users: sasl_users.clone(),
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
        data_dir: tmp.path().join("b2"),
        bootstrap: false,
        join_addrs: vec![seed_raft.clone()],
        security_protocol: SecurityProtocol::SaslSsl,
        tls: Some(tls.clone()),
        inter_broker_sasl_user: Some("kafka".into()),
        inter_broker_sasl_mechanism: Some(SaslMechanism::Plain),
        sasl_mechanisms: vec![SaslMechanism::Plain, SaslMechanism::ScramSha256],
        sasl_users: sasl_users.clone(),
        ..Default::default()
    })
    .await
    .unwrap();

    let b3 = Broker::start(BrokerConfig {
        broker_id: 3,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().join("b3"),
        bootstrap: false,
        join_addrs: vec![seed_raft],
        security_protocol: SecurityProtocol::SaslSsl,
        tls: Some(tls),
        inter_broker_sasl_user: Some("kafka".into()),
        inter_broker_sasl_mechanism: Some(SaslMechanism::Plain),
        sasl_mechanisms: vec![SaslMechanism::Plain, SaslMechanism::ScramSha256],
        sasl_users,
        ..Default::default()
    })
    .await
    .unwrap();

    // Wait for all 3 brokers to join cluster metadata.
    for _ in 0..40 {
        if b1.state.metadata_snapshot().live_brokers().len() == 3 {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(b1.state.metadata_snapshot().live_brokers().len(), 3);

    // Create RF=3 topic with min.insync.replicas=2.
    b1.state
        .create_topic(
            "sasl-ssl-repl",
            1,
            3,
            BTreeMap::new(),
            BTreeMap::from([("min.insync.replicas".into(), "2".into())]),
            false,
            false,
        )
        .await
        .unwrap();

    let bootstrap = format!(
        "{},{},{}",
        b1.kafka_addr(),
        b2.kafka_addr(),
        b3.kafka_addr()
    );
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanisms", "PLAIN")
        .set("sasl.username", "client")
        .set("sasl.password", "client-secret")
        .set("ssl.ca.location", ca_path.to_str().unwrap())
        .set("enable.ssl.certificate.verification", "true")
        .set("acks", "all")
        .set("message.timeout.ms", "10000")
        .create()
        .unwrap();

    for i in 0..5 {
        let payload = format!("secure-msg-{i}");
        let res = producer
            .send(
                FutureRecord::to("sasl-ssl-repl").key("k").payload(&payload),
                Duration::from_secs(10),
            )
            .await
            .expect("SASL_SSL acks=all produce must replicate across followers");
        assert_eq!(res.offset, i);
    }

    // Verify all 3 replicas replicated all 5 records over SASL_SSL.
    for _ in 0..40 {
        let leos = [
            b1.state
                .open_or_get_log("sasl-ssl-repl", 0)
                .unwrap()
                .log_end_offset(),
            b2.state
                .open_or_get_log("sasl-ssl-repl", 0)
                .unwrap()
                .log_end_offset(),
            b3.state
                .open_or_get_log("sasl-ssl-repl", 0)
                .unwrap()
                .log_end_offset(),
        ];
        if leos == [5, 5, 5] {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(
        b1.state
            .open_or_get_log("sasl-ssl-repl", 0)
            .unwrap()
            .log_end_offset(),
        5
    );
    assert_eq!(
        b2.state
            .open_or_get_log("sasl-ssl-repl", 0)
            .unwrap()
            .log_end_offset(),
        5
    );
    assert_eq!(
        b3.state
            .open_or_get_log("sasl-ssl-repl", 0)
            .unwrap()
            .log_end_offset(),
        5
    );

    let consumer: BaseConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", "sasl-ssl-verify")
        .set("auto.offset.reset", "earliest")
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanisms", "PLAIN")
        .set("sasl.username", "client")
        .set("sasl.password", "client-secret")
        .set("ssl.ca.location", ca_path.to_str().unwrap())
        .create()
        .unwrap();
    consumer.subscribe(&["sasl-ssl-repl"]).unwrap();
    let mut received = Vec::new();
    for _ in 0..50 {
        if let Some(Ok(msg)) = consumer.poll(Duration::from_millis(200)) {
            received.push(String::from_utf8_lossy(msg.payload().unwrap()).to_string());
            if received.len() == 5 {
                break;
            }
        }
    }
    assert_eq!(
        received,
        vec![
            "secure-msg-0",
            "secure-msg-1",
            "secure-msg-2",
            "secure-msg-3",
            "secure-msg-4"
        ]
    );

    drop(consumer);
    drop(producer);
    b3.shutdown().await.unwrap();
    b2.shutdown().await.unwrap();
    b1.shutdown().await.unwrap();
}

#[tokio::test]
async fn two_phase_reassignment_and_coordinator_failover_preserves_groups_and_txns() {
    let d1 = TempDir::new().unwrap();
    let d2 = TempDir::new().unwrap();
    let d3 = TempDir::new().unwrap();

    let b1 = Broker::start(BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: d1.path().to_path_buf(),
        bootstrap: true,
        broker_heartbeat_interval_ms: 250,
        broker_session_timeout_ms: 1_500,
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
        bootstrap: false,
        join_addrs: vec![seed.clone()],
        broker_heartbeat_interval_ms: 250,
        broker_session_timeout_ms: 1_500,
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
        bootstrap: false,
        join_addrs: vec![seed],
        broker_heartbeat_interval_ms: 250,
        broker_session_timeout_ms: 1_500,
        ..Default::default()
    })
    .await
    .unwrap();

    for _ in 0..40 {
        if b1.state.metadata_snapshot().live_brokers().len() == 3 {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(b1.state.metadata_snapshot().live_brokers().len(), 3);

    let addrs = BTreeMap::from([
        (1, b1.kafka_addr().to_string()),
        (2, b2.kafka_addr().to_string()),
        (3, b3.kafka_addr().to_string()),
    ]);

    // 1. Two-phase partition reassignment: start on broker 1 only, produce data, reassign to [2, 3].
    b1.state
        .create_topic(
            "reassign-t",
            1,
            1,
            BTreeMap::from([(0, vec![1])]),
            BTreeMap::new(),
            false,
            false,
        )
        .await
        .unwrap();

    let batch = encode_simple_batch(
        &[(Some(b"k1"), Some(b"v1")), (Some(b"k2"), Some(b"v2"))],
        now_epoch_ms(),
        Compression::None,
    )
    .unwrap();
    let prod: ProduceResponse = send_kafka_rpc(
        &addrs[&1],
        ApiKey::Produce,
        9,
        1,
        "p",
        &ProduceRequest::default()
            .with_acks(-1)
            .with_timeout_ms(5_000)
            .with_topic_data(vec![
                TopicProduceData::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("reassign-t")))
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

    let alter: AlterPartitionReassignmentsResponse = send_kafka_rpc(
        &addrs[&1],
        ApiKey::AlterPartitionReassignments,
        0,
        2,
        "admin",
        &AlterPartitionReassignmentsRequest::default().with_topics(vec![
            ReassignableTopic::default()
                .with_name(TopicName::from(StrBytes::from_static_str("reassign-t")))
                .with_partitions(vec![
                    ReassignablePartition::default()
                        .with_partition_index(0)
                        .with_replicas(Some(vec![2.into(), 3.into()])),
                ]),
        ]),
    )
    .await
    .unwrap();
    assert_eq!(alter.responses[0].partitions[0].error_code, 0);

    // Wait for two-phase reassignment to replicate to [2, 3] and finalize (clearing adding/removing).
    let mut completed = false;
    for _ in 0..50 {
        let lr: ListPartitionReassignmentsResponse = send_kafka_rpc(
            &addrs[&1],
            ApiKey::ListPartitionReassignments,
            0,
            3,
            "admin",
            &ListPartitionReassignmentsRequest::default(),
        )
        .await
        .unwrap();
        let pmeta = b2.state.metadata_snapshot().topics["reassign-t"].partitions[&0].clone();
        if lr.topics.is_empty() && pmeta.replicas == vec![2, 3] && pmeta.isr.len() == 2 {
            completed = true;
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(completed, "two-phase reassignment did not complete cleanly");
    assert_eq!(
        b2.state
            .open_or_get_log("reassign-t", 0)
            .unwrap()
            .log_end_offset(),
        2
    );
    assert_eq!(
        b3.state
            .open_or_get_log("reassign-t", 0)
            .unwrap()
            .log_end_offset(),
        2
    );

    // 2. Coordinator failover: create a classic group, a KIP-848 group, and an ongoing transaction
    //    on the current coordinator broker, then shut it down and verify seamless continuity.
    let coord_id = b1.state.coordinator_broker().broker_id;
    let non_coord_id = [1, 2, 3].into_iter().find(|&id| id != coord_id).unwrap();

    // Non-coordinator must return NotCoordinator on Heartbeat.
    let wrong_hb: HeartbeatResponse = send_kafka_rpc(
        &addrs[&non_coord_id],
        ApiKey::Heartbeat,
        4,
        10,
        "c",
        &HeartbeatRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("classic-failover")))
            .with_generation_id(1)
            .with_member_id(StrBytes::from_static_str("m")),
    )
    .await
    .unwrap();
    assert_eq!(wrong_hb.error_code, ResponseError::NotCoordinator.code());

    // Classic group Join + Sync on coordinator.
    let j0: JoinGroupResponse = send_kafka_rpc(
        &addrs[&coord_id],
        ApiKey::JoinGroup,
        7,
        11,
        "c-classic",
        &JoinGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("classic-failover")))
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
    assert_eq!(j0.error_code, ResponseError::MemberIdRequired.code());
    let classic_mid = j0.member_id.as_str().to_string();

    let j1: JoinGroupResponse = send_kafka_rpc(
        &addrs[&coord_id],
        ApiKey::JoinGroup,
        7,
        12,
        "c-classic",
        &JoinGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("classic-failover")))
            .with_member_id(StrBytes::from_string(classic_mid.clone()))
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
        &addrs[&coord_id],
        ApiKey::SyncGroup,
        5,
        13,
        "c-classic",
        &SyncGroupRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("classic-failover")))
            .with_generation_id(j1.generation_id)
            .with_member_id(StrBytes::from_string(classic_mid.clone()))
            .with_assignments(vec![
                SyncGroupRequestAssignment::default()
                    .with_member_id(StrBytes::from_string(classic_mid.clone()))
                    .with_assignment(Bytes::from_static(b"part0")),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(sg.error_code, 0);

    // KIP-848 group join on coordinator.
    let k848_join: ConsumerGroupHeartbeatResponse = send_kafka_rpc(
        &addrs[&coord_id],
        ApiKey::ConsumerGroupHeartbeat,
        0,
        14,
        "c-848",
        &ConsumerGroupHeartbeatRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("kip848-failover")))
            .with_member_epoch(0)
            .with_rebalance_timeout_ms(30_000)
            .with_subscribed_topic_names(Some(vec![TopicName::from(StrBytes::from_static_str(
                "reassign-t",
            ))])),
    )
    .await
    .unwrap();
    assert_eq!(k848_join.error_code, 0);
    let k848_mid = k848_join.member_id.unwrap().as_str().to_string();
    let k848_epoch = k848_join.member_epoch;

    // Transactional producer ongoing txn on coordinator.
    let init_txn: InitProducerIdResponse = send_kafka_rpc(
        &addrs[&coord_id],
        ApiKey::InitProducerId,
        4,
        15,
        "tx-prod",
        &InitProducerIdRequest::default()
            .with_transactional_id(Some(TransactionalId::from(StrBytes::from_static_str(
                "txn-failover",
            ))))
            .with_transaction_timeout_ms(30_000),
    )
    .await
    .unwrap();
    assert_eq!(init_txn.error_code, 0);
    let add_parts: AddPartitionsToTxnResponse = send_kafka_rpc(
        &addrs[&coord_id],
        ApiKey::AddPartitionsToTxn,
        3,
        16,
        "tx-prod",
        &AddPartitionsToTxnRequest::default()
            .with_v3_and_below_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                "txn-failover",
            )))
            .with_v3_and_below_producer_id(init_txn.producer_id)
            .with_v3_and_below_producer_epoch(init_txn.producer_epoch)
            .with_v3_and_below_topics(vec![
                AddPartitionsToTxnTopic::default()
                    .with_name(TopicName::from(StrBytes::from_static_str("reassign-t")))
                    .with_partitions(vec![0]),
            ]),
    )
    .await
    .unwrap();
    assert_eq!(
        add_parts.results_by_topic_v3_and_below[0].results_by_partition[0].partition_error_code,
        0
    );

    // Shut down the coordinator broker and wait for a surviving broker to win Raft leadership.
    let mut survivors = Vec::new();
    for (id, brk) in [(1, b1), (2, b2), (3, b3)] {
        if id == coord_id {
            brk.shutdown().await.unwrap();
        } else {
            survivors.push((id, brk));
        }
    }

    let mut new_coord_id = -1;
    for _ in 0..60 {
        for (id, brk) in &survivors {
            if brk.state.raft.is_leader() {
                new_coord_id = *id;
                break;
            }
        }
        if new_coord_id > 0 {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }
    assert!(
        new_coord_id > 0 && new_coord_id != coord_id,
        "expected a surviving broker to take over coordinator leadership"
    );

    // Classic Heartbeat on NEW coordinator succeeds with ZERO rebalance / ZERO UnknownMemberId!
    let hb_after: HeartbeatResponse = send_kafka_rpc(
        &addrs[&new_coord_id],
        ApiKey::Heartbeat,
        4,
        20,
        "c-classic",
        &HeartbeatRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("classic-failover")))
            .with_generation_id(j1.generation_id)
            .with_member_id(StrBytes::from_string(classic_mid)),
    )
    .await
    .unwrap();
    assert_eq!(hb_after.error_code, 0);

    // KIP-848 ConsumerGroupHeartbeat on NEW coordinator succeeds with ZERO rebalance!
    let k848_after: ConsumerGroupHeartbeatResponse = send_kafka_rpc(
        &addrs[&new_coord_id],
        ApiKey::ConsumerGroupHeartbeat,
        0,
        21,
        "c-848",
        &ConsumerGroupHeartbeatRequest::default()
            .with_group_id(GroupId::from(StrBytes::from_static_str("kip848-failover")))
            .with_member_id(StrBytes::from_string(k848_mid))
            .with_member_epoch(k848_epoch)
            .with_rebalance_timeout_ms(30_000),
    )
    .await
    .unwrap();
    assert_eq!(k848_after.error_code, 0);
    assert_eq!(k848_after.member_epoch, k848_epoch);

    // Ongoing transaction EndTxn(COMMIT) on NEW coordinator succeeds seamlessly!
    let end_after: EndTxnResponse = send_kafka_rpc(
        &addrs[&new_coord_id],
        ApiKey::EndTxn,
        3,
        22,
        "tx-prod",
        &EndTxnRequest::default()
            .with_transactional_id(TransactionalId::from(StrBytes::from_static_str(
                "txn-failover",
            )))
            .with_producer_id(init_txn.producer_id)
            .with_producer_epoch(init_txn.producer_epoch)
            .with_committed(true),
    )
    .await
    .unwrap();
    assert_eq!(end_after.error_code, 0);

    for (_, brk) in survivors {
        brk.shutdown().await.unwrap();
    }
}
