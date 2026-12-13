use crate::error::{Result, StorageError};
use kafka_protocol::records::Compression;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Log cleanup policy compatible with Apache Kafka (`delete`, `compact`, `compact,delete`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CleanupPolicy {
    #[default]
    Delete,
    Compact,
    CompactDelete,
}

impl CleanupPolicy {
    pub fn parse(s: &str) -> Result<Self> {
        let mut delete = false;
        let mut compact = false;
        for part in s.split(',').map(|p| p.trim().to_ascii_lowercase()) {
            match part.as_str() {
                "delete" => delete = true,
                "compact" => compact = true,
                "" => {}
                other => {
                    return Err(StorageError::InvalidConfig {
                        key: "cleanup.policy".into(),
                        reason: format!("unsupported policy '{other}'"),
                    });
                }
            }
        }
        match (compact, delete) {
            (false, true) => Ok(Self::Delete),
            (true, false) => Ok(Self::Compact),
            (true, true) => Ok(Self::CompactDelete),
            (false, false) => Err(StorageError::InvalidConfig {
                key: "cleanup.policy".into(),
                reason: "empty cleanup.policy".into(),
            }),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Delete => "delete",
            Self::Compact => "compact",
            Self::CompactDelete => "compact,delete",
        }
    }

    pub fn deletes(&self) -> bool {
        matches!(self, Self::Delete | Self::CompactDelete)
    }

    pub fn compacts(&self) -> bool {
        matches!(self, Self::Compact | Self::CompactDelete)
    }
}

/// Topic compression setting (`producer`, `uncompressed`, `gzip`, `snappy`, `lz4`, `zstd`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum CompressionConfig {
    #[default]
    Producer,
    Uncompressed,
    Gzip,
    Snappy,
    Lz4,
    Zstd,
}

impl CompressionConfig {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "producer" => Ok(Self::Producer),
            "uncompressed" | "none" => Ok(Self::Uncompressed),
            "gzip" => Ok(Self::Gzip),
            "snappy" => Ok(Self::Snappy),
            "lz4" => Ok(Self::Lz4),
            "zstd" => Ok(Self::Zstd),
            other => Err(StorageError::InvalidConfig {
                key: "compression.type".into(),
                reason: format!("unsupported compression '{other}'"),
            }),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Producer => "producer",
            Self::Uncompressed => "uncompressed",
            Self::Gzip => "gzip",
            Self::Snappy => "snappy",
            Self::Lz4 => "lz4",
            Self::Zstd => "zstd",
        }
    }

    pub fn to_override_codec(&self) -> Option<Compression> {
        match self {
            Self::Producer => None,
            Self::Uncompressed => Some(Compression::None),
            Self::Gzip => Some(Compression::Gzip),
            Self::Snappy => Some(Compression::Snappy),
            Self::Lz4 => Some(Compression::Lz4),
            Self::Zstd => Some(Compression::Zstd),
        }
    }

    #[inline]
    pub const fn to_u8(self) -> u8 {
        match self {
            Self::Producer => 0,
            Self::Uncompressed => 1,
            Self::Gzip => 2,
            Self::Snappy => 3,
            Self::Lz4 => 4,
            Self::Zstd => 5,
        }
    }

    #[inline]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            1 => Self::Uncompressed,
            2 => Self::Gzip,
            3 => Self::Snappy,
            4 => Self::Lz4,
            5 => Self::Zstd,
            _ => Self::Producer,
        }
    }
}

/// Timestamp semantics for records appended to the topic (`CreateTime` or `LogAppendTime`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum TimestampTypeConfig {
    #[default]
    CreateTime,
    LogAppendTime,
}

impl TimestampTypeConfig {
    pub fn parse(s: &str) -> Result<Self> {
        match s.trim() {
            "CreateTime" | "createtime" => Ok(Self::CreateTime),
            "LogAppendTime" | "logappendtime" => Ok(Self::LogAppendTime),
            other => Err(StorageError::InvalidConfig {
                key: "message.timestamp.type".into(),
                reason: format!("unsupported timestamp type '{other}'"),
            }),
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CreateTime => "CreateTime",
            Self::LogAppendTime => "LogAppendTime",
        }
    }
}

/// Per-topic / per-partition commit log configuration.
///
/// Mirrors Apache Kafka topic configurations plus Jocko's smart disk-percentage
/// retention (`retention.disk.percent`).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct LogConfig {
    pub cleanup_policy: CleanupPolicy,
    pub compression_type: CompressionConfig,
    pub message_timestamp_type: TimestampTypeConfig,
    /// Maximum size of a single log segment in bytes (`segment.bytes`).
    pub segment_bytes: u64,
    /// Maximum age of an active segment before rolling (`segment.ms`).
    pub segment_ms: i64,
    /// Minimum bytes between sparse offset index entries (`index.interval.bytes`).
    pub index_interval_bytes: u64,
    /// Maximum total retained bytes per partition (`retention.bytes`; -1 = unlimited).
    pub retention_bytes: i64,
    /// Maximum age of closed segments before deletion (`retention.ms`; -1 = unlimited).
    pub retention_ms: i64,
    /// Jocko smart retention: prune oldest closed segments when disk utilization exceeds
    /// this percentage (`retention.disk.percent`, 1.0..=99.0).
    pub retention_disk_percent: Option<f64>,
    /// Maximum allowed batch size in bytes (`max.message.bytes`).
    pub max_message_bytes: usize,
    /// How long tombstones (null values) are retained during compaction (`delete.retention.ms`).
    pub delete_retention_ms: i64,
    /// Minimum time a message remains uncompacted (`min.compaction.lag.ms`).
    pub min_compaction_lag_ms: i64,
    /// Minimum number of in-sync replicas required for `acks=all` (`min.insync.replicas`).
    pub min_insync_replicas: i32,
    /// Whether unclean (out-of-ISR) leader election is permitted (`unclean.leader.election.enable`).
    pub unclean_leader_election_enable: bool,
    /// Flush after this many messages (`flush.messages`).
    pub flush_messages: u64,
    /// Flush after this many milliseconds (`flush.ms`).
    pub flush_ms: i64,
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            cleanup_policy: CleanupPolicy::Delete,
            compression_type: CompressionConfig::Producer,
            message_timestamp_type: TimestampTypeConfig::CreateTime,
            segment_bytes: 1024 * 1024 * 1024, // 1 GiB
            segment_ms: 7 * 24 * 3600 * 1000,  // 7 days
            index_interval_bytes: 4096,
            retention_bytes: -1,
            retention_ms: 7 * 24 * 3600 * 1000, // 7 days
            retention_disk_percent: None,
            max_message_bytes: 1_048_588,
            delete_retention_ms: 24 * 3600 * 1000,
            min_compaction_lag_ms: 0,
            min_insync_replicas: 1,
            unclean_leader_election_enable: false,
            flush_messages: u64::MAX,
            flush_ms: i64::MAX,
        }
    }
}

impl LogConfig {
    /// Apply standard Apache Kafka topic config overrides onto a base config.
    pub fn apply_overrides(&self, overrides: &BTreeMap<String, String>) -> Result<Self> {
        let mut cfg = self.clone();
        for (k, v) in overrides {
            match k.as_str() {
                "cleanup.policy" => cfg.cleanup_policy = CleanupPolicy::parse(v)?,
                "compression.type" => cfg.compression_type = CompressionConfig::parse(v)?,
                "message.timestamp.type" => {
                    cfg.message_timestamp_type = TimestampTypeConfig::parse(v)?
                }
                "segment.bytes" => {
                    let n: u64 = v.parse().map_err(|_| StorageError::InvalidConfig {
                        key: k.clone(),
                        reason: format!("expected positive integer, got '{v}'"),
                    })?;
                    if n < 1024 {
                        return Err(StorageError::InvalidConfig {
                            key: k.clone(),
                            reason: "must be >= 1024".into(),
                        });
                    }
                    cfg.segment_bytes = n;
                }
                "segment.ms" => {
                    cfg.segment_ms = v.parse().map_err(|_| StorageError::InvalidConfig {
                        key: k.clone(),
                        reason: format!("expected integer, got '{v}'"),
                    })?;
                }
                "index.interval.bytes" => {
                    cfg.index_interval_bytes =
                        v.parse().map_err(|_| StorageError::InvalidConfig {
                            key: k.clone(),
                            reason: format!("expected non-negative integer, got '{v}'"),
                        })?;
                }
                "retention.bytes" => {
                    cfg.retention_bytes = v.parse().map_err(|_| StorageError::InvalidConfig {
                        key: k.clone(),
                        reason: format!("expected integer, got '{v}'"),
                    })?;
                }
                "retention.ms" => {
                    cfg.retention_ms = v.parse().map_err(|_| StorageError::InvalidConfig {
                        key: k.clone(),
                        reason: format!("expected integer, got '{v}'"),
                    })?;
                }
                "retention.disk.percent" => {
                    if v.is_empty() || v == "-1" || v.eq_ignore_ascii_case("none") {
                        cfg.retention_disk_percent = None;
                    } else {
                        let p: f64 = v.parse().map_err(|_| StorageError::InvalidConfig {
                            key: k.clone(),
                            reason: format!("expected percentage 1..=99, got '{v}'"),
                        })?;
                        if !(1.0..=99.0).contains(&p) {
                            return Err(StorageError::InvalidConfig {
                                key: k.clone(),
                                reason: "must be between 1.0 and 99.0".into(),
                            });
                        }
                        cfg.retention_disk_percent = Some(p);
                    }
                }
                "max.message.bytes" => {
                    cfg.max_message_bytes = v.parse().map_err(|_| StorageError::InvalidConfig {
                        key: k.clone(),
                        reason: format!("expected positive integer, got '{v}'"),
                    })?;
                }
                "delete.retention.ms" => {
                    cfg.delete_retention_ms =
                        v.parse().map_err(|_| StorageError::InvalidConfig {
                            key: k.clone(),
                            reason: format!("expected integer, got '{v}'"),
                        })?;
                }
                "min.compaction.lag.ms" => {
                    cfg.min_compaction_lag_ms =
                        v.parse().map_err(|_| StorageError::InvalidConfig {
                            key: k.clone(),
                            reason: format!("expected integer, got '{v}'"),
                        })?;
                }
                "min.insync.replicas" => {
                    let n: i32 = v.parse().map_err(|_| StorageError::InvalidConfig {
                        key: k.clone(),
                        reason: format!("expected positive integer, got '{v}'"),
                    })?;
                    if n < 1 {
                        return Err(StorageError::InvalidConfig {
                            key: k.clone(),
                            reason: "must be >= 1".into(),
                        });
                    }
                    cfg.min_insync_replicas = n;
                }
                "unclean.leader.election.enable" => {
                    cfg.unclean_leader_election_enable =
                        v.parse().map_err(|_| StorageError::InvalidConfig {
                            key: k.clone(),
                            reason: format!("expected bool, got '{v}'"),
                        })?;
                }
                "flush.messages" => {
                    cfg.flush_messages = v.parse().map_err(|_| StorageError::InvalidConfig {
                        key: k.clone(),
                        reason: format!("expected u64, got '{v}'"),
                    })?;
                }
                "flush.ms" => {
                    cfg.flush_ms = v.parse().map_err(|_| StorageError::InvalidConfig {
                        key: k.clone(),
                        reason: format!("expected i64, got '{v}'"),
                    })?;
                }
                // Accept other standard Kafka topic configs without rejecting clients
                "file.delete.delay.ms"
                | "follower.replication.throttled.replicas"
                | "leader.replication.throttled.replicas"
                | "max.compaction.lag.ms"
                | "message.downconversion.enable"
                | "message.format.version"
                | "message.timestamp.difference.max.ms"
                | "message.timestamp.before.max.ms"
                | "message.timestamp.after.max.ms"
                | "min.cleanable.dirty.ratio"
                | "preallocate"
                | "segment.index.bytes"
                | "segment.jitter.ms"
                | "local.retention.bytes"
                | "local.retention.ms"
                | "remote.storage.enable" => {}
                other => {
                    return Err(StorageError::InvalidConfig {
                        key: other.to_string(),
                        reason: "unknown topic config".into(),
                    });
                }
            }
        }
        Ok(cfg)
    }

    /// Export all effective topic config entries as string key/value pairs for `DescribeConfigs`.
    pub fn to_entries(&self) -> BTreeMap<String, String> {
        let mut m = BTreeMap::new();
        m.insert("cleanup.policy".into(), self.cleanup_policy.as_str().into());
        m.insert(
            "compression.type".into(),
            self.compression_type.as_str().into(),
        );
        m.insert(
            "message.timestamp.type".into(),
            self.message_timestamp_type.as_str().into(),
        );
        m.insert("segment.bytes".into(), self.segment_bytes.to_string());
        m.insert("segment.ms".into(), self.segment_ms.to_string());
        m.insert(
            "index.interval.bytes".into(),
            self.index_interval_bytes.to_string(),
        );
        m.insert("retention.bytes".into(), self.retention_bytes.to_string());
        m.insert("retention.ms".into(), self.retention_ms.to_string());
        if let Some(p) = self.retention_disk_percent {
            m.insert("retention.disk.percent".into(), p.to_string());
        } else {
            m.insert("retention.disk.percent".into(), "-1".into());
        }
        m.insert(
            "max.message.bytes".into(),
            self.max_message_bytes.to_string(),
        );
        m.insert(
            "delete.retention.ms".into(),
            self.delete_retention_ms.to_string(),
        );
        m.insert(
            "min.compaction.lag.ms".into(),
            self.min_compaction_lag_ms.to_string(),
        );
        m.insert(
            "min.insync.replicas".into(),
            self.min_insync_replicas.to_string(),
        );
        m.insert(
            "unclean.leader.election.enable".into(),
            self.unclean_leader_election_enable.to_string(),
        );
        m.insert("flush.messages".into(), self.flush_messages.to_string());
        m.insert("flush.ms".into(), self.flush_ms.to_string());
        m
    }
}
