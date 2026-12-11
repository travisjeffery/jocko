use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use jocko_broker::{Broker, BrokerConfig, send_kafka_rpc};
use jocko_security::{
    AclOperation, AclPermissionType, PatternType, ResourceType, SecurityProtocol, TlsConfig,
};
use jocko_storage::{EARLIEST_TIMESTAMP, LATEST_TIMESTAMP, encode_simple_batch, now_epoch_ms};
use kafka_protocol::error::ParseResponseErrorCode;
use kafka_protocol::messages::create_acls_request::AclCreation;
use kafka_protocol::messages::create_partitions_request::CreatePartitionsTopic;
use kafka_protocol::messages::create_topics_request::{CreatableTopic, CreatableTopicConfig};
use kafka_protocol::messages::delete_acls_request::DeleteAclsFilter;
use kafka_protocol::messages::describe_configs_request::DescribeConfigsResource;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::incremental_alter_configs_request::{
    AlterConfigsResource as IncAlterResource, AlterableConfig as IncAlterableConfig,
};
use kafka_protocol::messages::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use kafka_protocol::messages::metadata_request::MetadataRequestTopic;
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::{
    ApiKey, CreateAclsRequest, CreateAclsResponse, CreatePartitionsRequest,
    CreatePartitionsResponse, CreateTopicsRequest, CreateTopicsResponse, DeleteAclsRequest,
    DeleteAclsResponse, DeleteGroupsRequest, DeleteGroupsResponse, DeleteTopicsRequest,
    DeleteTopicsResponse, DescribeAclsRequest, DescribeAclsResponse, DescribeClusterRequest,
    DescribeClusterResponse, DescribeConfigsRequest, DescribeConfigsResponse,
    DescribeGroupsRequest, DescribeGroupsResponse, DescribeQuorumRequest, DescribeQuorumResponse,
    FetchRequest, FetchResponse, GroupId, IncrementalAlterConfigsRequest,
    IncrementalAlterConfigsResponse, ListGroupsRequest, ListGroupsResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, OffsetFetchRequest,
    OffsetFetchResponse, ProduceRequest, ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{Compression, RecordBatchDecoder};
use std::io::{self, BufRead};
use std::path::PathBuf;

#[derive(Parser)]
#[command(
    name = "jocko",
    version,
    about = "Kafka-compatible distributed commit log broker in Rust (no ZooKeeper, single binary)"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a Jocko broker node
    Broker(Box<BrokerArgs>),
    /// Manage Kafka topics
    Topic {
        #[command(subcommand)]
        action: TopicCmd,
    },
    /// Produce records to a topic
    Produce(ProduceArgs),
    /// Consume records from a topic
    Consume(ConsumeArgs),
    /// Manage consumer groups
    Group {
        #[command(subcommand)]
        action: GroupCmd,
    },
    /// Inspect or alter topic and broker configurations
    Config {
        #[command(subcommand)]
        action: ConfigCmd,
    },
    /// Manage Kafka ACL bindings
    Acl {
        #[command(subcommand)]
        action: AclCmd,
    },
    /// Inspect cluster topology and Raft controller quorum
    Cluster {
        #[command(subcommand)]
        action: ClusterCmd,
    },
}

#[derive(Args)]
struct BrokerArgs {
    /// Optional path to TOML configuration file
    #[arg(long, env = "JOCKO_CONFIG")]
    config: Option<PathBuf>,
    /// Broker ID (must be unique per node in a cluster)
    #[arg(long, env = "JOCKO_BROKER_ID")]
    id: Option<i32>,
    /// Address to bind the Kafka wire-protocol listener on
    #[arg(long, env = "JOCKO_BROKER_ADDR")]
    broker_addr: Option<String>,
    /// Address advertised to Kafka clients (defaults to broker-addr)
    #[arg(long, env = "JOCKO_ADVERTISED_ADDR")]
    advertised_addr: Option<String>,
    /// Address to bind the embedded Raft consensus RPC listener on
    #[arg(long, env = "JOCKO_RAFT_ADDR")]
    raft_addr: Option<String>,
    /// Advertised Raft RPC address for multi-node clusters
    #[arg(long, env = "JOCKO_ADVERTISED_RAFT_ADDR")]
    advertised_raft_addr: Option<String>,
    /// HTTP Prometheus /metrics and /healthz address (pass empty string to disable)
    #[arg(long, env = "JOCKO_METRICS_ADDR")]
    metrics_addr: Option<String>,
    /// Data directory for commit logs and Raft state
    #[arg(long, env = "JOCKO_DATA_DIR")]
    data_dir: Option<PathBuf>,
    /// Optional rack identifier for rack-aware replica placement
    #[arg(long, env = "JOCKO_RACK")]
    rack: Option<String>,
    /// Optional explicit cluster ID
    #[arg(long, env = "JOCKO_CLUSTER_ID")]
    cluster_id: Option<String>,
    /// Bootstrap a new single-node or initial Raft quorum
    #[arg(long)]
    bootstrap: bool,
    /// Peer Raft address to join an existing cluster (repeatable)
    #[arg(long = "join")]
    join_addrs: Vec<String>,
    /// Static initial Raft voters as `id=host:port` (repeatable)
    #[arg(long = "voter")]
    voters: Vec<String>,
    /// Security protocol: PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL
    #[arg(long, env = "JOCKO_SECURITY_PROTOCOL")]
    security_protocol: Option<String>,
    /// TLS server certificate PEM file
    #[arg(long)]
    tls_cert: Option<PathBuf>,
    /// TLS server private key PEM file
    #[arg(long)]
    tls_key: Option<PathBuf>,
    /// Optional TLS client CA PEM file for mTLS
    #[arg(long)]
    tls_client_ca: Option<PathBuf>,
    /// Require verified client certificates when tls-client-ca is set
    #[arg(long)]
    tls_require_client_auth: bool,
    /// Static SASL user as `username:password` (repeatable)
    #[arg(long = "sasl-user")]
    sasl_users: Vec<String>,
    /// Enable Kafka ACL authorization
    #[arg(long)]
    enable_acls: bool,
    /// Super user principal bypassing ACL checks (e.g. `User:admin`, repeatable)
    #[arg(long = "super-user")]
    super_users: Vec<String>,
    /// Default partition count for auto-created topics
    #[arg(long)]
    default_partitions: Option<i32>,
    /// Default replication factor for auto-created topics
    #[arg(long)]
    default_replication_factor: Option<i16>,
    /// Disable automatic topic creation on Metadata requests
    #[arg(long)]
    no_auto_create_topics: bool,
    /// Smart disk-percentage retention threshold (1..=99)
    #[arg(long)]
    retention_disk_percent: Option<f64>,
    /// Log level (trace, debug, info, warn, error)
    #[arg(long, default_value = "info", env = "JOCKO_LOG_LEVEL")]
    log_level: String,
    /// Log format: text or json
    #[arg(long, default_value = "text", env = "JOCKO_LOG_FORMAT")]
    log_format: String,
}

#[derive(Subcommand)]
enum TopicCmd {
    /// Create a topic
    Create {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long)]
        topic: String,
        #[arg(long, default_value_t = 1)]
        partitions: i32,
        #[arg(long, default_value_t = 1)]
        replication_factor: i16,
        #[arg(long = "config")]
        configs: Vec<String>,
    },
    /// List all topics
    List {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
    },
    /// Describe one or all topics
    Describe {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long)]
        topic: Option<String>,
    },
    /// Delete a topic
    Delete {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long)]
        topic: String,
    },
    /// Increase partition count of an existing topic
    AlterPartitions {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long)]
        topic: String,
        #[arg(long)]
        count: i32,
    },
}

#[derive(Args)]
struct ProduceArgs {
    #[arg(long, default_value = "127.0.0.1:9092")]
    broker_addr: String,
    #[arg(long)]
    topic: String,
    #[arg(long, default_value_t = 0)]
    partition: i32,
    #[arg(long)]
    key: Option<String>,
    /// Single message value (if omitted, reads newline-delimited messages from stdin)
    #[arg(long)]
    value: Option<String>,
    /// Compression codec: none, gzip, snappy, lz4, zstd
    #[arg(long, default_value = "none")]
    compression: String,
}

#[derive(Args)]
struct ConsumeArgs {
    #[arg(long, default_value = "127.0.0.1:9092")]
    broker_addr: String,
    #[arg(long)]
    topic: String,
    #[arg(long, default_value_t = 0)]
    partition: i32,
    #[arg(long)]
    from_beginning: bool,
    #[arg(long)]
    offset: Option<i64>,
    #[arg(long)]
    max_messages: Option<usize>,
}

#[derive(Subcommand)]
enum GroupCmd {
    List {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
    },
    Describe {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long)]
        group: String,
    },
    Offsets {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long)]
        group: String,
    },
    Delete {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long)]
        group: String,
    },
}

#[derive(Subcommand)]
enum ConfigCmd {
    Describe {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long, default_value = "topic")]
        resource_type: String,
        #[arg(long)]
        name: String,
    },
    Alter {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long, default_value = "topic")]
        resource_type: String,
        #[arg(long)]
        name: String,
        #[arg(long = "set")]
        set_entries: Vec<String>,
        #[arg(long = "delete")]
        delete_keys: Vec<String>,
    },
}

#[derive(Subcommand)]
enum AclCmd {
    Create {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long)]
        resource_type: String,
        #[arg(long)]
        resource_name: String,
        #[arg(long, default_value = "literal")]
        pattern: String,
        #[arg(long)]
        principal: String,
        #[arg(long, default_value = "*")]
        host: String,
        #[arg(long)]
        operation: String,
        #[arg(long, default_value = "allow")]
        permission: String,
    },
    List {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
    },
    Delete {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
        #[arg(long, default_value = "any")]
        resource_type: String,
        #[arg(long)]
        resource_name: Option<String>,
        #[arg(long)]
        principal: Option<String>,
    },
}

#[derive(Subcommand)]
enum ClusterCmd {
    Describe {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
    },
    Quorum {
        #[arg(long, default_value = "127.0.0.1:9092")]
        broker_addr: String,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    match cli.command {
        Commands::Broker(args) => run_broker(*args).await,
        Commands::Topic { action } => run_topic(action).await,
        Commands::Produce(args) => run_produce(args).await,
        Commands::Consume(args) => run_consume(args).await,
        Commands::Group { action } => run_group(action).await,
        Commands::Config { action } => run_config(action).await,
        Commands::Acl { action } => run_acl(action).await,
        Commands::Cluster { action } => run_cluster(action).await,
    }
}

async fn run_broker(args: BrokerArgs) -> Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(&args.log_level));
    if args.log_format.eq_ignore_ascii_case("json") {
        tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .init();
    } else {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    }

    let mut cfg = if let Some(ref path) = args.config {
        BrokerConfig::load_toml(path).with_context(|| format!("load config {:?}", path))?
    } else {
        BrokerConfig::default()
    };

    if let Some(id) = args.id {
        cfg.broker_id = id;
    }
    if let Some(addr) = args.broker_addr {
        cfg.broker_addr = addr;
    }
    if let Some(adv) = args.advertised_addr {
        cfg.advertised_addr = Some(adv);
    }
    if let Some(raft) = args.raft_addr {
        cfg.raft_addr = raft;
    }
    if let Some(adv_raft) = args.advertised_raft_addr {
        cfg.advertised_raft_addr = Some(adv_raft);
    }
    if let Some(m) = args.metrics_addr {
        cfg.metrics_addr = if m.is_empty() { None } else { Some(m) };
    }
    if let Some(dir) = args.data_dir {
        cfg.data_dir = dir;
    }
    if let Some(rack) = args.rack {
        cfg.rack = Some(rack);
    }
    if let Some(cid) = args.cluster_id {
        cfg.cluster_id = Some(cid);
    }
    if !args.join_addrs.is_empty() {
        cfg.join_addrs = args.join_addrs;
        cfg.bootstrap = args.bootstrap;
    } else if args.bootstrap {
        cfg.bootstrap = true;
    }
    for v in &args.voters {
        let (id_s, addr) = v
            .split_once('=')
            .ok_or_else(|| anyhow::anyhow!("invalid --voter '{v}'; expected id=host:port"))?;
        let id: u64 = id_s.parse().context("parse voter node id")?;
        cfg.initial_voters.insert(id, addr.to_string());
    }
    if let Some(proto) = args.security_protocol {
        cfg.security_protocol = SecurityProtocol::parse(&proto)?;
    }
    if let (Some(cert), Some(key)) = (args.tls_cert, args.tls_key) {
        cfg.tls = Some(TlsConfig {
            cert_path: cert,
            key_path: key,
            client_ca_path: args.tls_client_ca,
            require_client_auth: args.tls_require_client_auth,
        });
    }
    for entry in &args.sasl_users {
        let (u, p) = entry
            .split_once(':')
            .ok_or_else(|| anyhow::anyhow!("invalid --sasl-user '{entry}'; expected user:pass"))?;
        cfg.sasl_users.insert(u.to_string(), p.to_string());
    }
    if args.enable_acls {
        cfg.authorizer.enabled = true;
    }
    for su in args.super_users {
        cfg.authorizer.super_users.insert(su);
    }
    if let Some(p) = args.default_partitions {
        cfg.default_num_partitions = p;
    }
    if let Some(rf) = args.default_replication_factor {
        cfg.default_replication_factor = rf;
    }
    if args.no_auto_create_topics {
        cfg.auto_create_topics_enable = false;
    }
    if let Some(pct) = args.retention_disk_percent {
        cfg.default_log_config.retention_disk_percent = Some(pct);
    }

    let broker = Broker::start(cfg).await?;
    tracing::info!(
        "jocko broker {} listening on {} (raft: {}, metrics: {:?})",
        broker.broker_id(),
        broker.kafka_addr(),
        broker.raft_addr(),
        broker.metrics_addr()
    );

    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate())?;
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
    }

    tracing::info!("shutting down jocko broker gracefully...");
    broker.shutdown().await?;
    Ok(())
}

async fn run_topic(cmd: TopicCmd) -> Result<()> {
    match cmd {
        TopicCmd::Create {
            broker_addr,
            topic,
            partitions,
            replication_factor,
            configs,
        } => {
            let mut cfg_entries = Vec::new();
            for kv in configs {
                let (k, v) = kv.split_once('=').ok_or_else(|| {
                    anyhow::anyhow!("invalid --config '{kv}'; expected key=value")
                })?;
                cfg_entries.push(
                    CreatableTopicConfig::default()
                        .with_name(StrBytes::from_string(k.to_string()))
                        .with_value(Some(StrBytes::from_string(v.to_string()))),
                );
            }
            let req = CreateTopicsRequest::default()
                .with_timeout_ms(10_000)
                .with_topics(vec![
                    CreatableTopic::default()
                        .with_name(TopicName::from(StrBytes::from_string(topic.clone())))
                        .with_num_partitions(partitions)
                        .with_replication_factor(replication_factor)
                        .with_configs(cfg_entries),
                ]);
            let resp: CreateTopicsResponse =
                send_kafka_rpc(&broker_addr, ApiKey::CreateTopics, 7, 1, "jocko-cli", &req).await?;
            for res in resp.topics {
                if let Some(err) = res.error_code.err() {
                    bail!(
                        "create topic '{}' failed: {err:?} ({:?})",
                        res.name.as_str(),
                        res.error_message
                    );
                }
                println!(
                    "created topic '{}' (id={}, partitions={}, rf={})",
                    res.name.as_str(),
                    res.topic_id,
                    res.num_partitions,
                    res.replication_factor
                );
            }
        }
        TopicCmd::List { broker_addr } => {
            let req = MetadataRequest::default().with_topics(None);
            let resp: MetadataResponse =
                send_kafka_rpc(&broker_addr, ApiKey::Metadata, 12, 1, "jocko-cli", &req).await?;
            for t in resp.topics {
                if let Some(name) = t.name {
                    println!("{}", name.as_str());
                }
            }
        }
        TopicCmd::Describe { broker_addr, topic } => {
            let req_topics = topic.map(|t| {
                vec![
                    MetadataRequestTopic::default()
                        .with_name(Some(TopicName::from(StrBytes::from_string(t)))),
                ]
            });
            let req = MetadataRequest::default()
                .with_topics(req_topics)
                .with_allow_auto_topic_creation(false);
            let resp: MetadataResponse =
                send_kafka_rpc(&broker_addr, ApiKey::Metadata, 12, 1, "jocko-cli", &req).await?;
            for t in resp.topics {
                let name = t.name.as_ref().map(|n| n.as_str()).unwrap_or("<unknown>");
                if let Some(err) = t.error_code.err() {
                    println!("Topic: {name}  Error: {err:?}");
                    continue;
                }
                println!(
                    "Topic: {name}  TopicId: {}  Partitions: {}",
                    t.topic_id,
                    t.partitions.len()
                );
                for p in t.partitions {
                    let reps: Vec<i32> = p.replica_nodes.iter().map(|b| b.0).collect();
                    let isr: Vec<i32> = p.isr_nodes.iter().map(|b| b.0).collect();
                    println!(
                        "  Partition: {}  Leader: {}  Epoch: {}  Replicas: {:?}  ISR: {:?}",
                        p.partition_index, p.leader_id.0, p.leader_epoch, reps, isr
                    );
                }
            }
        }
        TopicCmd::Delete { broker_addr, topic } => {
            let req = DeleteTopicsRequest::default()
                .with_timeout_ms(10_000)
                .with_topic_names(vec![TopicName::from(StrBytes::from_string(topic.clone()))]);
            let resp: DeleteTopicsResponse =
                send_kafka_rpc(&broker_addr, ApiKey::DeleteTopics, 5, 1, "jocko-cli", &req).await?;
            for r in resp.responses {
                if let Some(err) = r.error_code.err() {
                    bail!("delete topic '{}' failed: {err:?}", topic);
                }
                println!("deleted topic '{topic}'");
            }
        }
        TopicCmd::AlterPartitions {
            broker_addr,
            topic,
            count,
        } => {
            let req = CreatePartitionsRequest::default()
                .with_timeout_ms(10_000)
                .with_topics(vec![
                    CreatePartitionsTopic::default()
                        .with_name(TopicName::from(StrBytes::from_string(topic.clone())))
                        .with_count(count),
                ]);
            let resp: CreatePartitionsResponse = send_kafka_rpc(
                &broker_addr,
                ApiKey::CreatePartitions,
                3,
                1,
                "jocko-cli",
                &req,
            )
            .await?;
            for r in resp.results {
                if let Some(err) = r.error_code.err() {
                    bail!("alter partitions failed: {err:?} ({:?})", r.error_message);
                }
                println!("topic '{}' now has {count} partitions", r.name.as_str());
            }
        }
    }
    Ok(())
}

async fn run_produce(args: ProduceArgs) -> Result<()> {
    let codec = match args.compression.to_ascii_lowercase().as_str() {
        "none" | "uncompressed" => Compression::None,
        "gzip" => Compression::Gzip,
        "snappy" => Compression::Snappy,
        "lz4" => Compression::Lz4,
        "zstd" => Compression::Zstd,
        other => bail!("unsupported compression '{other}'"),
    };

    let values: Vec<String> = if let Some(v) = args.value {
        vec![v]
    } else {
        io::stdin().lock().lines().collect::<std::io::Result<_>>()?
    };

    let key_bytes = args.key.as_deref().map(str::as_bytes);
    let pairs: Vec<_> = values
        .iter()
        .map(|v| (key_bytes, Some(v.as_bytes())))
        .collect();
    if pairs.is_empty() {
        return Ok(());
    }

    let records = encode_simple_batch(&pairs, now_epoch_ms(), codec)?;
    let req = ProduceRequest::default()
        .with_acks(-1)
        .with_timeout_ms(10_000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName::from(StrBytes::from_string(args.topic.clone())))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(args.partition)
                        .with_records(Some(records)),
                ]),
        ]);
    let resp: ProduceResponse =
        send_kafka_rpc(&args.broker_addr, ApiKey::Produce, 9, 1, "jocko-cli", &req).await?;
    for t in resp.responses {
        for p in t.partition_responses {
            if let Some(err) = p.error_code.err() {
                bail!("produce failed: {err:?}");
            }
            println!(
                "produced {} record(s) to {}[{}] at base_offset={}",
                pairs.len(),
                t.name.as_str(),
                p.index,
                p.base_offset
            );
        }
    }
    Ok(())
}

async fn run_consume(args: ConsumeArgs) -> Result<()> {
    let mut next_offset = if let Some(off) = args.offset {
        off
    } else {
        let ts = if args.from_beginning {
            EARLIEST_TIMESTAMP
        } else {
            LATEST_TIMESTAMP
        };
        let lo_req = ListOffsetsRequest::default()
            .with_replica_id((-1).into())
            .with_isolation_level(0)
            .with_topics(vec![
                ListOffsetsTopic::default()
                    .with_name(TopicName::from(StrBytes::from_string(args.topic.clone())))
                    .with_partitions(vec![
                        ListOffsetsPartition::default()
                            .with_partition_index(args.partition)
                            .with_timestamp(ts),
                    ]),
            ]);
        let lo_resp: ListOffsetsResponse = send_kafka_rpc(
            &args.broker_addr,
            ApiKey::ListOffsets,
            7,
            1,
            "jocko-cli",
            &lo_req,
        )
        .await?;
        lo_resp
            .topics
            .first()
            .and_then(|t| t.partitions.first())
            .map(|p| p.offset.max(0))
            .unwrap_or(0)
    };

    let mut consumed = 0usize;
    let mut corr = 2i32;
    loop {
        let req = FetchRequest::default()
            .with_replica_id((-1).into())
            .with_max_wait_ms(500)
            .with_min_bytes(1)
            .with_max_bytes(1024 * 1024)
            .with_isolation_level(1)
            .with_session_id(0)
            .with_session_epoch(-1)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName::from(StrBytes::from_string(args.topic.clone())))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(args.partition)
                            .with_fetch_offset(next_offset)
                            .with_partition_max_bytes(1024 * 1024),
                    ]),
            ]);
        let resp: FetchResponse = send_kafka_rpc(
            &args.broker_addr,
            ApiKey::Fetch,
            11,
            corr,
            "jocko-cli",
            &req,
        )
        .await?;
        corr += 1;

        for t in resp.responses {
            for p in t.partitions {
                if let Some(err) = p.error_code.err() {
                    bail!("fetch error: {err:?}");
                }
                if let Some(mut raw) = p.records
                    && !raw.is_empty()
                {
                    let sets = RecordBatchDecoder::decode_all(&mut raw)?;
                    for set in sets {
                        for rec in set.records {
                            if rec.control {
                                next_offset = rec.offset + 1;
                                continue;
                            }
                            let val = rec
                                .value
                                .as_deref()
                                .map(|b| String::from_utf8_lossy(b).into_owned())
                                .unwrap_or_else(|| "<null>".into());
                            if let Some(k) = rec.key.as_deref() {
                                println!("[{}] {}: {val}", rec.offset, String::from_utf8_lossy(k));
                            } else {
                                println!("[{}] {val}", rec.offset);
                            }
                            next_offset = rec.offset + 1;
                            consumed += 1;
                            if let Some(limit) = args.max_messages
                                && consumed >= limit
                            {
                                return Ok(());
                            }
                        }
                    }
                }
            }
        }
    }
}

async fn run_group(cmd: GroupCmd) -> Result<()> {
    match cmd {
        GroupCmd::List { broker_addr } => {
            let req = ListGroupsRequest::default();
            let resp: ListGroupsResponse =
                send_kafka_rpc(&broker_addr, ApiKey::ListGroups, 5, 1, "jocko-cli", &req).await?;
            for g in resp.groups {
                println!(
                    "{}  type={}  protocol={}  state={}",
                    g.group_id.as_str(),
                    g.group_type.as_str(),
                    g.protocol_type.as_str(),
                    g.group_state.as_str()
                );
            }
        }
        GroupCmd::Describe { broker_addr, group } => {
            let req = DescribeGroupsRequest::default()
                .with_groups(vec![GroupId::from(StrBytes::from_string(group))]);
            let resp: DescribeGroupsResponse = send_kafka_rpc(
                &broker_addr,
                ApiKey::DescribeGroups,
                5,
                1,
                "jocko-cli",
                &req,
            )
            .await?;
            for g in resp.groups {
                println!(
                    "Group: {}  State: {}  Protocol: {}/{}  Members: {}",
                    g.group_id.as_str(),
                    g.group_state.as_str(),
                    g.protocol_type.as_str(),
                    g.protocol_data.as_str(),
                    g.members.len()
                );
                for m in g.members {
                    println!(
                        "  Member: {}  ClientId: {}  Host: {}",
                        m.member_id.as_str(),
                        m.client_id.as_str(),
                        m.client_host.as_str()
                    );
                }
            }
        }
        GroupCmd::Offsets { broker_addr, group } => {
            let req = OffsetFetchRequest::default()
                .with_group_id(GroupId::from(StrBytes::from_string(group)))
                .with_topics(None);
            let resp: OffsetFetchResponse =
                send_kafka_rpc(&broker_addr, ApiKey::OffsetFetch, 7, 1, "jocko-cli", &req).await?;
            for t in resp.topics {
                for p in t.partitions {
                    println!(
                        "{}[{}]  offset={}  epoch={}",
                        t.name.as_str(),
                        p.partition_index,
                        p.committed_offset,
                        p.committed_leader_epoch
                    );
                }
            }
        }
        GroupCmd::Delete { broker_addr, group } => {
            let req = DeleteGroupsRequest::default()
                .with_groups_names(vec![GroupId::from(StrBytes::from_string(group.clone()))]);
            let resp: DeleteGroupsResponse =
                send_kafka_rpc(&broker_addr, ApiKey::DeleteGroups, 2, 1, "jocko-cli", &req).await?;
            for r in resp.results {
                if let Some(err) = r.error_code.err() {
                    bail!("delete group '{group}' failed: {err:?}");
                }
                println!("deleted group '{group}'");
            }
        }
    }
    Ok(())
}

async fn run_config(cmd: ConfigCmd) -> Result<()> {
    let parse_rt = |s: &str| match s.to_ascii_lowercase().as_str() {
        "topic" => Ok(2i8),
        "broker" => Ok(4i8),
        other => bail!("unsupported resource type '{other}' (use topic or broker)"),
    };

    match cmd {
        ConfigCmd::Describe {
            broker_addr,
            resource_type,
            name,
        } => {
            let rt = parse_rt(&resource_type)?;
            let req = DescribeConfigsRequest::default().with_resources(vec![
                DescribeConfigsResource::default()
                    .with_resource_type(rt)
                    .with_resource_name(StrBytes::from_string(name)),
            ]);
            let resp: DescribeConfigsResponse = send_kafka_rpc(
                &broker_addr,
                ApiKey::DescribeConfigs,
                4,
                1,
                "jocko-cli",
                &req,
            )
            .await?;
            for r in resp.results {
                if let Some(err) = r.error_code.err() {
                    bail!("describe configs failed: {err:?}");
                }
                for c in r.configs {
                    println!(
                        "{} = {}",
                        c.name.as_str(),
                        c.value.as_ref().map(|v| v.as_str()).unwrap_or("<null>")
                    );
                }
            }
        }
        ConfigCmd::Alter {
            broker_addr,
            resource_type,
            name,
            set_entries,
            delete_keys,
        } => {
            let rt = parse_rt(&resource_type)?;
            let mut ops = Vec::new();
            for kv in set_entries {
                let (k, v) = kv
                    .split_once('=')
                    .ok_or_else(|| anyhow::anyhow!("invalid --set '{kv}'; expected key=value"))?;
                ops.push(
                    IncAlterableConfig::default()
                        .with_name(StrBytes::from_string(k.to_string()))
                        .with_config_operation(0)
                        .with_value(Some(StrBytes::from_string(v.to_string()))),
                );
            }
            for k in delete_keys {
                ops.push(
                    IncAlterableConfig::default()
                        .with_name(StrBytes::from_string(k))
                        .with_config_operation(1),
                );
            }
            let req = IncrementalAlterConfigsRequest::default().with_resources(vec![
                IncAlterResource::default()
                    .with_resource_type(rt)
                    .with_resource_name(StrBytes::from_string(name.clone()))
                    .with_configs(ops),
            ]);
            let resp: IncrementalAlterConfigsResponse = send_kafka_rpc(
                &broker_addr,
                ApiKey::IncrementalAlterConfigs,
                1,
                1,
                "jocko-cli",
                &req,
            )
            .await?;
            for r in resp.responses {
                if let Some(err) = r.error_code.err() {
                    bail!("alter configs failed: {err:?} ({:?})", r.error_message);
                }
                println!("updated config for {resource_type} '{name}'");
            }
        }
    }
    Ok(())
}

async fn run_acl(cmd: AclCmd) -> Result<()> {
    let parse_res = |s: &str| match s.to_ascii_lowercase().as_str() {
        "any" => Ok(ResourceType::Any as i8),
        "topic" => Ok(ResourceType::Topic as i8),
        "group" => Ok(ResourceType::Group as i8),
        "cluster" => Ok(ResourceType::Cluster as i8),
        "transactional-id" | "txn" => Ok(ResourceType::TransactionalId as i8),
        other => bail!("unknown resource type '{other}'"),
    };
    let parse_op = |s: &str| match s.to_ascii_lowercase().as_str() {
        "any" => Ok(AclOperation::Any as i8),
        "all" => Ok(AclOperation::All as i8),
        "read" => Ok(AclOperation::Read as i8),
        "write" => Ok(AclOperation::Write as i8),
        "create" => Ok(AclOperation::Create as i8),
        "delete" => Ok(AclOperation::Delete as i8),
        "alter" => Ok(AclOperation::Alter as i8),
        "describe" => Ok(AclOperation::Describe as i8),
        "describe-configs" => Ok(AclOperation::DescribeConfigs as i8),
        "alter-configs" => Ok(AclOperation::AlterConfigs as i8),
        other => bail!("unknown operation '{other}'"),
    };

    match cmd {
        AclCmd::Create {
            broker_addr,
            resource_type,
            resource_name,
            pattern,
            principal,
            host,
            operation,
            permission,
        } => {
            let pat = match pattern.to_ascii_lowercase().as_str() {
                "literal" => PatternType::Literal as i8,
                "prefixed" => PatternType::Prefixed as i8,
                other => bail!("unknown pattern '{other}'"),
            };
            let perm = match permission.to_ascii_lowercase().as_str() {
                "allow" => AclPermissionType::Allow as i8,
                "deny" => AclPermissionType::Deny as i8,
                other => bail!("unknown permission '{other}'"),
            };
            let req = CreateAclsRequest::default().with_creations(vec![
                AclCreation::default()
                    .with_resource_type(parse_res(&resource_type)?)
                    .with_resource_name(StrBytes::from_string(resource_name))
                    .with_resource_pattern_type(pat)
                    .with_principal(StrBytes::from_string(principal))
                    .with_host(StrBytes::from_string(host))
                    .with_operation(parse_op(&operation)?)
                    .with_permission_type(perm),
            ]);
            let resp: CreateAclsResponse =
                send_kafka_rpc(&broker_addr, ApiKey::CreateAcls, 3, 1, "jocko-cli", &req).await?;
            for r in resp.results {
                if let Some(err) = r.error_code.err() {
                    bail!("create ACL failed: {err:?}");
                }
                println!("created ACL");
            }
        }
        AclCmd::List { broker_addr } => {
            let req = DescribeAclsRequest::default()
                .with_resource_type_filter(ResourceType::Any as i8)
                .with_pattern_type_filter(PatternType::Any as i8)
                .with_operation(AclOperation::Any as i8)
                .with_permission_type(AclPermissionType::Any as i8);
            let resp: DescribeAclsResponse =
                send_kafka_rpc(&broker_addr, ApiKey::DescribeAcls, 3, 1, "jocko-cli", &req).await?;
            for res in resp.resources {
                for acl in res.acls {
                    println!(
                        "{:?}:{:?}:{}  principal={}  host={}  op={:?}  perm={:?}",
                        ResourceType::from_i8(res.resource_type),
                        PatternType::from_i8(res.pattern_type),
                        res.resource_name.as_str(),
                        acl.principal.as_str(),
                        acl.host.as_str(),
                        AclOperation::from_i8(acl.operation),
                        AclPermissionType::from_i8(acl.permission_type)
                    );
                }
            }
        }
        AclCmd::Delete {
            broker_addr,
            resource_type,
            resource_name,
            principal,
        } => {
            let req = DeleteAclsRequest::default().with_filters(vec![
                DeleteAclsFilter::default()
                    .with_resource_type_filter(parse_res(&resource_type)?)
                    .with_resource_name_filter(resource_name.map(StrBytes::from_string))
                    .with_pattern_type_filter(PatternType::Any as i8)
                    .with_principal_filter(principal.map(StrBytes::from_string))
                    .with_operation(AclOperation::Any as i8)
                    .with_permission_type(AclPermissionType::Any as i8),
            ]);
            let resp: DeleteAclsResponse =
                send_kafka_rpc(&broker_addr, ApiKey::DeleteAcls, 3, 1, "jocko-cli", &req).await?;
            let count: usize = resp
                .filter_results
                .iter()
                .map(|r| r.matching_acls.len())
                .sum();
            println!("deleted {count} ACL(s)");
        }
    }
    Ok(())
}

async fn run_cluster(cmd: ClusterCmd) -> Result<()> {
    match cmd {
        ClusterCmd::Describe { broker_addr } => {
            let req = DescribeClusterRequest::default();
            let resp: DescribeClusterResponse = send_kafka_rpc(
                &broker_addr,
                ApiKey::DescribeCluster,
                1,
                1,
                "jocko-cli",
                &req,
            )
            .await?;
            println!(
                "ClusterId: {}  ControllerId: {}  Brokers: {}",
                resp.cluster_id.as_str(),
                resp.controller_id.0,
                resp.brokers.len()
            );
            for b in resp.brokers {
                println!(
                    "  Broker {}: {}:{} (rack={})",
                    b.broker_id.0,
                    b.host.as_str(),
                    b.port,
                    b.rack.as_ref().map(|r| r.as_str()).unwrap_or("-")
                );
            }
        }
        ClusterCmd::Quorum { broker_addr } => {
            let req = DescribeQuorumRequest::default();
            let resp: DescribeQuorumResponse = send_kafka_rpc(
                &broker_addr,
                ApiKey::DescribeQuorum,
                1,
                1,
                "jocko-cli",
                &req,
            )
            .await?;
            for t in resp.topics {
                for p in t.partitions {
                    let voters: Vec<i32> =
                        p.current_voters.iter().map(|v| v.replica_id.0).collect();
                    println!(
                        "Quorum Leader: {}  Term/Epoch: {}  HighWatermark: {}  Voters: {:?}",
                        p.leader_id.0, p.leader_epoch, p.high_watermark, voters
                    );
                }
            }
        }
    }
    Ok(())
}
