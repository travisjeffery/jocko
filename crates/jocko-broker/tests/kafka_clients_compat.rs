use jocko_broker::{Broker, BrokerConfig};
use jocko_security::{SaslMechanism, SecurityProtocol, TlsConfig};
use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::message::Message;
use rdkafka::producer::{FutureProducer, FutureRecord, Producer};
use rskafka::client::ClientBuilder;
use rskafka::client::partition::{Compression as RsCompression, OffsetAt, UnknownTopicHandling};
use rskafka::record::Record as RsRecord;
use std::collections::BTreeMap;
use tempfile::TempDir;
use tokio::time::{Duration, timeout};

async fn start_broker(tmp: &TempDir) -> Broker {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .try_init();
    Broker::start(BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().to_path_buf(),
        bootstrap: true,
        group_initial_rebalance_delay_ms: 20,
        ..Default::default()
    })
    .await
    .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rskafka_client_full_compatibility() {
    let tmp = TempDir::new().unwrap();
    let broker = start_broker(&tmp).await;
    let bootstrap = broker.kafka_addr().to_string();

    let client = ClientBuilder::new(vec![bootstrap]).build().await.unwrap();
    let controller = client.controller_client().unwrap();
    controller
        .create_topic("rskafka-topic", 2, 1, 5_000)
        .await
        .unwrap();

    let pclient = client
        .partition_client("rskafka-topic", 0, UnknownTopicHandling::Error)
        .await
        .unwrap();

    let codecs = [
        RsCompression::NoCompression,
        RsCompression::Gzip,
        RsCompression::Snappy,
        RsCompression::Lz4,
        RsCompression::Zstd,
    ];
    for (i, codec) in codecs.into_iter().enumerate() {
        let offsets = pclient
            .produce(
                vec![RsRecord {
                    key: Some(format!("k-{i}").into_bytes()),
                    value: Some(format!("v-{i}").into_bytes()),
                    headers: BTreeMap::new(),
                    timestamp: rskafka::chrono::TimeZone::timestamp_millis_opt(
                        &rskafka::chrono::Utc,
                        1_700_000_000_000,
                    )
                    .unwrap(),
                }],
                codec,
            )
            .await
            .unwrap();
        assert_eq!(offsets, vec![i as i64]);
    }

    assert_eq!(pclient.get_offset(OffsetAt::Earliest).await.unwrap(), 0);
    assert_eq!(pclient.get_offset(OffsetAt::Latest).await.unwrap(), 5);

    let (records, hw) = pclient.fetch_records(0, 1..1_000_000, 1_000).await.unwrap();
    assert_eq!(hw, 5);
    assert_eq!(records.len(), 5);
    for (i, rec) in records.iter().enumerate() {
        assert_eq!(rec.offset, i as i64);
        assert_eq!(
            rec.record.value.as_deref(),
            Some(format!("v-{i}").as_bytes())
        );
    }

    broker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rdkafka_admin_producer_consumer_group_and_compression() {
    let tmp = TempDir::new().unwrap();
    let broker = start_broker(&tmp).await;
    let bootstrap = broker.kafka_addr().to_string();

    // 1. AdminClient: CreateTopics, CreatePartitions
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .unwrap();
    let opts = AdminOptions::new().operation_timeout(Some(Duration::from_secs(5)));

    let res = admin
        .create_topics(
            &[NewTopic::new("rdk-events", 2, TopicReplication::Fixed(1))],
            &opts,
        )
        .await
        .unwrap();
    assert!(res[0].is_ok());

    let p_res = admin
        .create_partitions(&[NewPartitions::new("rdk-events", 3)], &opts)
        .await
        .unwrap();
    assert!(p_res[0].is_ok());

    // 2. Idempotent FutureProducer with Zstd compression
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("enable.idempotence", "true")
        .set("compression.type", "zstd")
        .set("acks", "all")
        .set("message.timeout.ms", "5000")
        .create()
        .unwrap();

    for i in 0..30 {
        let key = format!("key-{i}");
        let val = format!("payload-{i}");
        let delivery = producer
            .send(
                FutureRecord::to("rdk-events").key(&key).payload(&val),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
        assert!(delivery.offset >= 0);
    }

    // 3. StreamConsumer in a consumer group: consume all 30 messages and commit offsets!
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", "rdk-group-1")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .set("session.timeout.ms", "6000")
        .create()
        .unwrap();
    consumer.subscribe(&["rdk-events"]).unwrap();

    let mut received = BTreeMap::new();
    for _ in 0..30 {
        let msg = timeout(Duration::from_secs(10), consumer.recv())
            .await
            .expect("recv timed out")
            .unwrap();
        let k = String::from_utf8(msg.key().unwrap().to_vec()).unwrap();
        let v = String::from_utf8(msg.payload().unwrap().to_vec()).unwrap();
        received.insert(k, v);
        consumer.commit_message(&msg, CommitMode::Sync).unwrap();
    }
    assert_eq!(received.len(), 30);
    assert_eq!(received["key-0"], "payload-0");
    assert_eq!(received["key-29"], "payload-29");
    drop(consumer);

    // 4. DeleteTopics via AdminClient
    let del = admin.delete_topics(&["rdk-events"], &opts).await.unwrap();
    assert!(del[0].is_ok());

    broker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rdkafka_transactions_eos_read_committed_commit_and_abort() {
    let tmp = TempDir::new().unwrap();
    let broker = start_broker(&tmp).await;
    let bootstrap = broker.kafka_addr().to_string();

    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .unwrap();
    admin
        .create_topics(
            &[NewTopic::new("eos-orders", 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .unwrap();

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("transactional.id", "rdk-eos-producer")
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .set("transaction.timeout.ms", "15000")
        .create()
        .unwrap();
    producer.init_transactions(Duration::from_secs(5)).unwrap();

    // Txn 1: COMMIT
    producer.begin_transaction().unwrap();
    producer
        .send(
            FutureRecord::to("eos-orders")
                .partition(0)
                .key("k1")
                .payload("tx1-committed"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    producer.commit_transaction(Duration::from_secs(5)).unwrap();

    // Txn 2: ABORT (must be hidden from read_committed consumer!)
    producer.begin_transaction().unwrap();
    producer
        .send(
            FutureRecord::to("eos-orders")
                .partition(0)
                .key("k2")
                .payload("tx2-aborted"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    producer.abort_transaction(Duration::from_secs(5)).unwrap();

    // Txn 3: COMMIT
    producer.begin_transaction().unwrap();
    producer
        .send(
            FutureRecord::to("eos-orders")
                .partition(0)
                .key("k3")
                .payload("tx3-committed"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    producer.commit_transaction(Duration::from_secs(5)).unwrap();

    // Consumer with isolation.level=read_committed must see ONLY tx1-committed and tx3-committed!
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", "eos-reader")
        .set("auto.offset.reset", "earliest")
        .set("isolation.level", "read_committed")
        .create()
        .unwrap();
    consumer.subscribe(&["eos-orders"]).unwrap();

    let mut vals = Vec::new();
    for _ in 0..2 {
        let msg = timeout(Duration::from_secs(10), consumer.recv())
            .await
            .expect("read_committed recv timed out")
            .unwrap();
        vals.push(String::from_utf8(msg.payload().unwrap().to_vec()).unwrap());
    }
    assert_eq!(vals, vec!["tx1-committed", "tx3-committed"]);

    drop(consumer);
    drop(producer);
    broker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rdkafka_sasl_scram_sha256_and_tls_compatibility() {
    let tmp = TempDir::new().unwrap();
    let cert =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()]).unwrap();
    let cert_path = tmp.path().join("server.crt");
    let key_path = tmp.path().join("server.key");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();

    let mut users = BTreeMap::new();
    users.insert("jocko-user".into(), "super-secret-pw".into());

    let broker = Broker::start(BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        advertised_addr: None,
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().join("data"),
        bootstrap: true,
        security_protocol: SecurityProtocol::SaslSsl,
        tls: Some(TlsConfig {
            cert_path: cert_path.clone(),
            key_path,
            client_ca_path: None,
            require_client_auth: false,
        }),
        sasl_mechanisms: vec![SaslMechanism::ScramSha256],
        sasl_users: users,
        ..Default::default()
    })
    .await
    .unwrap();

    let bootstrap = format!("localhost:{}", broker.kafka_addr().port());
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("security.protocol", "SASL_SSL")
        .set("sasl.mechanisms", "SCRAM-SHA-256")
        .set("sasl.username", "jocko-user")
        .set("sasl.password", "super-secret-pw")
        .set("ssl.ca.location", cert_path.to_str().unwrap())
        .set("enable.ssl.certificate.verification", "true")
        .set("message.timeout.ms", "5000")
        .create()
        .unwrap();

    let delivery = producer
        .send(
            FutureRecord::to("secure-scram-topic")
                .key("k")
                .payload("hello-sasl-ssl"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(delivery.offset, 0);

    drop(producer);
    broker.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rdkafka_consumer_group_restart_resumes_committed_offsets_across_broker_restart() {
    let tmp = TempDir::new().unwrap();
    let broker1 = Broker::start(BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().to_path_buf(),
        bootstrap: true,
        group_initial_rebalance_delay_ms: 20,
        ..Default::default()
    })
    .await
    .unwrap();
    let addr1 = broker1.kafka_addr().to_string();

    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &addr1)
        .set("enable.idempotence", "true")
        .set("acks", "all")
        .create()
        .unwrap();
    for i in 0..5 {
        producer
            .send(
                FutureRecord::to("durable-topic")
                    .partition(0)
                    .key(&format!("k{i}"))
                    .payload(&format!("msg-{i}")),
                Duration::from_secs(5),
            )
            .await
            .unwrap();
    }

    // Consume first 3 messages and commit offset 3.
    let c1: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &addr1)
        .set("group.id", "durable-group")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    c1.subscribe(&["durable-topic"]).unwrap();
    for i in 0..3 {
        let msg = timeout(Duration::from_secs(10), c1.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.offset(), i);
        c1.commit_message(&msg, CommitMode::Sync).unwrap();
    }
    drop(c1);
    drop(producer);
    broker1.shutdown().await.unwrap();

    // Restart broker on the EXACT same data directory!
    let broker2 = Broker::start(BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().to_path_buf(),
        bootstrap: false,
        group_initial_rebalance_delay_ms: 20,
        ..Default::default()
    })
    .await
    .unwrap();
    let addr2 = broker2.kafka_addr().to_string();

    // New consumer in same group MUST resume at offset 3 and read ONLY msg-3 and msg-4!
    let c2: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &addr2)
        .set("group.id", "durable-group")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .unwrap();
    c2.subscribe(&["durable-topic"]).unwrap();
    let mut resumed = Vec::new();
    for _ in 0..2 {
        let msg = timeout(Duration::from_secs(10), c2.recv())
            .await
            .unwrap()
            .unwrap();
        resumed.push((
            msg.offset(),
            String::from_utf8(msg.payload().unwrap().to_vec()).unwrap(),
        ));
    }
    assert_eq!(
        resumed,
        vec![(3, "msg-3".to_string()), (4, "msg-4".to_string())]
    );

    drop(c2);
    broker2.shutdown().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rdkafka_sasl_plain_compatibility() {
    let tmp = TempDir::new().unwrap();
    let mut users = BTreeMap::new();
    users.insert("plain-user".into(), "plain-pass".into());

    let broker = Broker::start(BrokerConfig {
        broker_id: 1,
        broker_addr: "127.0.0.1:0".into(),
        raft_addr: "127.0.0.1:0".into(),
        metrics_addr: None,
        data_dir: tmp.path().to_path_buf(),
        bootstrap: true,
        security_protocol: SecurityProtocol::SaslPlaintext,
        sasl_mechanisms: vec![SaslMechanism::Plain],
        sasl_users: users,
        ..Default::default()
    })
    .await
    .unwrap();

    let bootstrap = broker.kafka_addr().to_string();
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("security.protocol", "SASL_PLAINTEXT")
        .set("sasl.mechanisms", "PLAIN")
        .set("sasl.username", "plain-user")
        .set("sasl.password", "plain-pass")
        .set("message.timeout.ms", "5000")
        .create()
        .unwrap();
    let delivery = producer
        .send(
            FutureRecord::to("plain-topic")
                .key("k")
                .payload("hello-plain"),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
    assert_eq!(delivery.offset, 0);

    drop(producer);
    broker.shutdown().await.unwrap();
}
