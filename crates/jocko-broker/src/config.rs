use jocko_security::{AuthorizerConfig, SaslMechanism, SecurityProtocol, TlsConfig};
use jocko_storage::LogConfig;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Complete Jocko broker configuration (loadable from TOML, env, or CLI flags).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct BrokerConfig {
    pub broker_id: i32,
    pub broker_addr: String,
    /// Public address advertised to Kafka clients (defaults to resolved `broker_addr`).
    pub advertised_addr: Option<String>,
    pub raft_addr: String,
    pub advertised_raft_addr: Option<String>,
    /// Optional HTTP metrics & health endpoint (e.g. `0.0.0.0:9095`). `None` disables it.
    pub metrics_addr: Option<String>,
    pub data_dir: PathBuf,
    pub rack: Option<String>,
    pub cluster_id: Option<String>,
    /// Bootstrap a fresh Raft quorum on initial start.
    pub bootstrap: bool,
    /// Optional explicit initial voters (`node_id -> raft_addr`).
    pub initial_voters: BTreeMap<u64, String>,
    /// Optional peer Raft addresses to dynamically join on startup (`--join`).
    pub join_addrs: Vec<String>,

    // Security
    pub security_protocol: SecurityProtocol,
    pub tls: Option<TlsConfig>,
    pub sasl_mechanisms: Vec<SaslMechanism>,
    /// Static `username -> password` map for SASL PLAIN / SCRAM bootstrap.
    pub sasl_users: BTreeMap<String, String>,
    /// Explicit outbound replication identity; never impersonate a client or super-user.
    pub inter_broker_sasl_user: Option<String>,
    pub inter_broker_sasl_mechanism: Option<SaslMechanism>,
    pub authorizer: AuthorizerConfig,

    // Topic & storage defaults
    pub auto_create_topics_enable: bool,
    pub default_num_partitions: i32,
    pub default_replication_factor: i16,
    pub default_log_config: LogConfig,

    // Coordination, replication & background intervals
    pub group_initial_rebalance_delay_ms: u64,
    pub replica_lag_time_max_ms: u64,
    pub broker_heartbeat_interval_ms: u64,
    pub broker_session_timeout_ms: u64,
    pub log_retention_check_interval_ms: u64,
}

impl Default for BrokerConfig {
    fn default() -> Self {
        Self {
            broker_id: 1,
            broker_addr: "0.0.0.0:9092".to_string(),
            advertised_addr: None,
            raft_addr: "127.0.0.1:9093".to_string(),
            advertised_raft_addr: None,
            metrics_addr: Some("0.0.0.0:9095".to_string()),
            data_dir: PathBuf::from("/tmp/jocko"),
            rack: None,
            cluster_id: None,
            bootstrap: true,
            initial_voters: BTreeMap::new(),
            join_addrs: Vec::new(),
            security_protocol: SecurityProtocol::Plaintext,
            tls: None,
            sasl_mechanisms: vec![
                SaslMechanism::Plain,
                SaslMechanism::ScramSha256,
                SaslMechanism::ScramSha512,
            ],
            sasl_users: BTreeMap::new(),
            inter_broker_sasl_user: None,
            inter_broker_sasl_mechanism: None,
            authorizer: AuthorizerConfig::default(),
            auto_create_topics_enable: true,
            default_num_partitions: 1,
            default_replication_factor: 1,
            default_log_config: LogConfig::default(),
            group_initial_rebalance_delay_ms: 100,
            replica_lag_time_max_ms: 10_000,
            broker_heartbeat_interval_ms: 1_000,
            broker_session_timeout_ms: 10_000,
            log_retention_check_interval_ms: 30_000,
        }
    }
}

impl BrokerConfig {
    pub fn load_toml(path: &Path) -> anyhow::Result<Self> {
        let raw = std::fs::read_to_string(path)?;
        let cfg: Self = toml::from_str(&raw)?;
        Ok(cfg)
    }

    /// Export effective broker configs for `DescribeConfigs` (`RESOURCE_TYPE_BROKER = 4`).
    pub fn to_kafka_broker_entries(&self) -> BTreeMap<String, String> {
        let mut m = BTreeMap::new();
        m.insert("broker.id".into(), self.broker_id.to_string());
        m.insert(
            "auto.create.topics.enable".into(),
            self.auto_create_topics_enable.to_string(),
        );
        m.insert(
            "num.partitions".into(),
            self.default_num_partitions.to_string(),
        );
        m.insert(
            "default.replication.factor".into(),
            self.default_replication_factor.to_string(),
        );
        m.insert(
            "min.insync.replicas".into(),
            self.default_log_config.min_insync_replicas.to_string(),
        );
        m.insert(
            "log.cleanup.policy".into(),
            self.default_log_config.cleanup_policy.as_str().into(),
        );
        m.insert(
            "log.retention.ms".into(),
            self.default_log_config.retention_ms.to_string(),
        );
        m.insert(
            "log.retention.bytes".into(),
            self.default_log_config.retention_bytes.to_string(),
        );
        m.insert(
            "log.retention.disk.percent".into(),
            self.default_log_config
                .retention_disk_percent
                .map(|p| p.to_string())
                .unwrap_or_else(|| "-1".into()),
        );
        m.insert(
            "log.segment.bytes".into(),
            self.default_log_config.segment_bytes.to_string(),
        );
        m.insert(
            "message.max.bytes".into(),
            self.default_log_config.max_message_bytes.to_string(),
        );
        m.insert(
            "compression.type".into(),
            self.default_log_config.compression_type.as_str().into(),
        );
        m.insert(
            "group.initial.rebalance.delay.ms".into(),
            self.group_initial_rebalance_delay_ms.to_string(),
        );
        m.insert(
            "replica.lag.time.max.ms".into(),
            self.replica_lag_time_max_ms.to_string(),
        );
        m.insert(
            "unclean.leader.election.enable".into(),
            self.default_log_config
                .unclean_leader_election_enable
                .to_string(),
        );
        if let Some(ref rack) = self.rack {
            m.insert("broker.rack".into(), rack.clone());
        }
        m
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn example_toml_config_parses_cleanly() {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        let example_path = manifest_dir.join("../../config.example.toml");
        let cfg = BrokerConfig::load_toml(&example_path).expect("parse config.example.toml");
        assert_eq!(cfg.broker_id, 1);
        assert_eq!(cfg.broker_addr, "0.0.0.0:9092");
        assert_eq!(cfg.sasl_mechanisms.len(), 3);
        assert!(cfg.auto_create_topics_enable);
        assert!(!cfg.authorizer.enabled);
    }
}
