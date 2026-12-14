use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt;
use uuid::Uuid;

/// Raft peer address info stored in OpenRaft membership.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RaftPeerNode {
    pub raft_addr: String,
}

impl fmt::Display for RaftPeerNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.raft_addr)
    }
}

/// Registered broker metadata replicated via Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerRegistration {
    pub broker_id: i32,
    pub host: String,
    pub port: i32,
    pub rack: Option<String>,
    pub raft_addr: String,
    pub epoch: i64,
    pub alive: bool,
    pub last_heartbeat_ms: i64,
}

/// Replicated partition state (leader, leader epoch, replicas, ISR, offline replicas).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionMetadata {
    pub partition_id: i32,
    pub leader: i32,
    pub leader_epoch: i32,
    pub replicas: Vec<i32>,
    pub isr: Vec<i32>,
    #[serde(default)]
    pub offline_replicas: Vec<i32>,
    #[serde(default)]
    pub adding_replicas: Vec<i32>,
    #[serde(default)]
    pub removing_replicas: Vec<i32>,
}

/// Replicated topic metadata and dynamic configuration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TopicMetadata {
    pub name: String,
    pub topic_id: Uuid,
    pub is_internal: bool,
    pub partitions: BTreeMap<i32, PartitionMetadata>,
    pub configs: BTreeMap<String, String>,
}

/// Kafka ACL binding stored in Raft metadata.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AclRecord {
    pub resource_type: i8,
    pub resource_name: String,
    pub pattern_type: i8,
    pub principal: String,
    pub host: String,
    pub operation: i8,
    pub permission_type: i8,
}

/// SCRAM user credentials replicated via Raft (RFC 5802 / KIP-554).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScramCredentialRecord {
    pub username: String,
    /// `1` = SCRAM-SHA-256, `2` = SCRAM-SHA-512
    pub mechanism: i8,
    pub iterations: i32,
    pub salt: Vec<u8>,
    pub stored_key: Vec<u8>,
    pub server_key: Vec<u8>,
}

/// Client quota entity & values (KIP-546).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ClientQuotaRecord {
    /// Map of entity_type (`"user"`, `"client-id"`, `"ip"`) -> `Option<name>` (`None` = default entity).
    pub entity: BTreeMap<String, Option<String>>,
    /// Map of quota key (`"producer_byte_rate"`, `"consumer_byte_rate"`, `"request_percentage"`) -> value.
    pub values: BTreeMap<String, f64>,
}

/// Committed consumer group offset record persisted in Raft metadata.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommittedOffsetRecord {
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: Option<String>,
    pub commit_timestamp_ms: i64,
}

/// Durable transactional state persisted via Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TransactionRecord {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    #[serde(default = "default_coordinator_epoch")]
    pub coordinator_epoch: i32,
    pub txn_timeout_ms: i32,
    pub state: String,
    pub partitions: Vec<(String, i32)>,
    #[serde(default)]
    pub groups: Vec<String>,
    /// JSON-safe staged transactional offsets: `(group_id, topic, partition, offset, leader_epoch, metadata)`.
    #[serde(default)]
    pub staged_offsets: Vec<(String, String, i32, i64, i32, Option<String>)>,
    #[serde(default = "default_neg_one")]
    pub txn_start_timestamp_ms: i64,
    pub last_update_ms: i64,
}

fn default_coordinator_epoch() -> i32 {
    1
}

fn default_neg_one() -> i64 {
    -1
}

/// Durable classic consumer group member record replicated via Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClassicGroupMemberRecord {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub protocols: Vec<(String, Vec<u8>)>,
    pub assignment: Vec<u8>,
}

/// Durable classic consumer group snapshot replicated via Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClassicGroupRecord {
    pub group_id: String,
    pub protocol_type: String,
    pub protocol_name: String,
    pub generation_id: i32,
    pub leader: Option<String>,
    pub state: String,
    pub members: Vec<ClassicGroupMemberRecord>,
    #[serde(default)]
    pub static_members: BTreeMap<String, String>,
}

/// Durable KIP-848 consumer group member record replicated via Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kip848MemberRecord {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub member_epoch: i32,
    pub client_id: String,
    pub client_host: String,
    pub rebalance_timeout_ms: i32,
    pub subscribed_topics: Vec<String>,
    pub current_assignment: BTreeMap<Uuid, Vec<i32>>,
    pub target_assignment: BTreeMap<Uuid, Vec<i32>>,
}

/// Durable KIP-848 consumer group snapshot replicated via Raft.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Kip848GroupRecord {
    pub group_id: String,
    pub group_epoch: i32,
    pub assignment_epoch: i32,
    pub assignor_name: String,
    pub members: Vec<Kip848MemberRecord>,
    #[serde(default)]
    pub static_members: BTreeMap<String, String>,
}

/// Complete replicated cluster metadata state machine.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ClusterMetadata {
    pub cluster_id: String,
    pub version: u64,
    pub brokers: BTreeMap<i32, BrokerRegistration>,
    pub topics: BTreeMap<String, TopicMetadata>,
    pub topic_ids: BTreeMap<Uuid, String>,
    /// Broker dynamic configs (`broker_id` or `-1` for cluster-wide defaults).
    pub broker_configs: BTreeMap<i32, BTreeMap<String, String>>,
    pub acls: Vec<AclRecord>,
    /// Keyed by `username -> mechanism_code` (JSON-safe nested map).
    pub scram_credentials: BTreeMap<String, BTreeMap<i8, ScramCredentialRecord>>,
    pub client_quotas: Vec<ClientQuotaRecord>,
    pub next_producer_id: i64,
    /// `group_id -> topic -> partition_id -> CommittedOffsetRecord` (JSON-safe nested map).
    pub committed_offsets: BTreeMap<String, BTreeMap<String, BTreeMap<i32, CommittedOffsetRecord>>>,
    pub transactions: BTreeMap<String, TransactionRecord>,
    #[serde(default)]
    pub classic_groups: BTreeMap<String, ClassicGroupRecord>,
    #[serde(default)]
    pub kip848_groups: BTreeMap<String, Kip848GroupRecord>,
}

impl ClusterMetadata {
    pub fn live_brokers(&self) -> Vec<&BrokerRegistration> {
        self.brokers.values().filter(|b| b.alive).collect()
    }

    pub fn topic_by_id(&self, id: &Uuid) -> Option<&TopicMetadata> {
        let name = self.topic_ids.get(id)?;
        self.topics.get(name)
    }

    /// Deterministically apply a Raft-committed command to the state machine.
    pub fn apply_command(&mut self, cmd: MetadataCommand) -> MetadataResponse {
        self.version += 1;
        match cmd {
            MetadataCommand::InitCluster { cluster_id } => {
                if self.cluster_id.is_empty() {
                    self.cluster_id = cluster_id;
                }
                if self.next_producer_id <= 0 {
                    self.next_producer_id = 1;
                }
                MetadataResponse::Ok
            }
            MetadataCommand::RegisterBroker(reg) => {
                let id = reg.broker_id;
                self.brokers.insert(id, reg);
                MetadataResponse::Ok
            }
            MetadataCommand::MarkBrokerDown { broker_id } => {
                if let Some(b) = self.brokers.get_mut(&broker_id) {
                    b.alive = false;
                }
                MetadataResponse::Ok
            }
            MetadataCommand::BrokerHeartbeat {
                broker_id,
                timestamp_ms,
            } => {
                if let Some(b) = self.brokers.get_mut(&broker_id) {
                    b.alive = true;
                    b.last_heartbeat_ms = b.last_heartbeat_ms.max(timestamp_ms);
                }
                MetadataResponse::Ok
            }
            MetadataCommand::CreateTopic(topic) => {
                if self.topics.contains_key(&topic.name) {
                    return MetadataResponse::AlreadyExists;
                }
                self.topic_ids.insert(topic.topic_id, topic.name.clone());
                let id = topic.topic_id;
                self.topics.insert(topic.name.clone(), topic);
                MetadataResponse::TopicCreated { topic_id: id }
            }
            MetadataCommand::DeleteTopic { name } => {
                if let Some(removed) = self.topics.remove(&name) {
                    self.topic_ids.remove(&removed.topic_id);
                    // Clean up committed offsets for deleted topic partitions.
                    for group_map in self.committed_offsets.values_mut() {
                        group_map.remove(&name);
                    }
                    MetadataResponse::Ok
                } else {
                    MetadataResponse::NotFound
                }
            }
            MetadataCommand::CreatePartitions {
                topic,
                new_partitions,
            } => {
                let Some(t) = self.topics.get_mut(&topic) else {
                    return MetadataResponse::NotFound;
                };
                for p in new_partitions {
                    t.partitions.insert(p.partition_id, p);
                }
                MetadataResponse::Ok
            }
            MetadataCommand::UpdatePartitionState {
                topic,
                partition,
                leader,
                leader_epoch,
                replicas,
                isr,
                offline_replicas,
                adding_replicas,
                removing_replicas,
            } => {
                let Some(t) = self.topics.get_mut(&topic) else {
                    return MetadataResponse::NotFound;
                };
                let Some(p) = t.partitions.get_mut(&partition) else {
                    return MetadataResponse::NotFound;
                };
                if leader_epoch < p.leader_epoch
                    || (leader_epoch == p.leader_epoch && leader != p.leader && p.leader >= 0)
                {
                    return MetadataResponse::StaleEpoch {
                        current_epoch: p.leader_epoch,
                    };
                }
                p.leader = leader;
                p.leader_epoch = leader_epoch;
                p.replicas = replicas;
                p.isr = isr;
                p.offline_replicas = offline_replicas;
                p.adding_replicas = adding_replicas;
                p.removing_replicas = removing_replicas;
                MetadataResponse::Ok
            }
            MetadataCommand::AlterTopicConfigs { topic, configs } => {
                let Some(t) = self.topics.get_mut(&topic) else {
                    return MetadataResponse::NotFound;
                };
                t.configs = configs;
                MetadataResponse::Ok
            }
            MetadataCommand::AlterBrokerConfigs { broker_id, configs } => {
                self.broker_configs.insert(broker_id, configs);
                MetadataResponse::Ok
            }
            MetadataCommand::CreateAcls(new_acls) => {
                for acl in new_acls {
                    if !self.acls.contains(&acl) {
                        self.acls.push(acl);
                    }
                }
                MetadataResponse::Ok
            }
            MetadataCommand::DeleteAcls(to_remove) => {
                self.acls.retain(|a| !to_remove.contains(a));
                MetadataResponse::Ok
            }
            MetadataCommand::UpsertScramCredential(rec) => {
                self.scram_credentials
                    .entry(rec.username.clone())
                    .or_default()
                    .insert(rec.mechanism, rec);
                MetadataResponse::Ok
            }
            MetadataCommand::DeleteScramCredential {
                username,
                mechanism,
            } => {
                if let Some(by_mech) = self.scram_credentials.get_mut(&username) {
                    by_mech.remove(&mechanism);
                    if by_mech.is_empty() {
                        self.scram_credentials.remove(&username);
                    }
                }
                MetadataResponse::Ok
            }
            MetadataCommand::AlterClientQuota { entity, updates } => {
                if let Some(existing) = self.client_quotas.iter_mut().find(|q| q.entity == entity) {
                    for (k, v) in updates {
                        match v {
                            Some(val) => {
                                existing.values.insert(k, val);
                            }
                            None => {
                                existing.values.remove(&k);
                            }
                        }
                    }
                    self.client_quotas.retain(|q| !q.values.is_empty());
                } else {
                    let mut values = BTreeMap::new();
                    for (k, v) in updates {
                        if let Some(val) = v {
                            values.insert(k, val);
                        }
                    }
                    if !values.is_empty() {
                        self.client_quotas
                            .push(ClientQuotaRecord { entity, values });
                    }
                }
                MetadataResponse::Ok
            }
            MetadataCommand::AllocateProducerIds { count } => {
                if self.next_producer_id <= 0 {
                    self.next_producer_id = 1;
                }
                let start = self.next_producer_id;
                let n = count.max(1);
                self.next_producer_id += n;
                MetadataResponse::ProducerIdRange { start, count: n }
            }
            MetadataCommand::CommitOffsets { group_id, offsets } => {
                let group_entry = self.committed_offsets.entry(group_id).or_default();
                for ((topic, partition), rec) in offsets {
                    group_entry.entry(topic).or_default().insert(partition, rec);
                }
                MetadataResponse::Ok
            }
            MetadataCommand::DeleteGroupOffsets {
                group_id,
                partitions,
            } => {
                match partitions {
                    None => {
                        self.committed_offsets.remove(&group_id);
                    }
                    Some(parts) => {
                        if let Some(group_entry) = self.committed_offsets.get_mut(&group_id) {
                            for (topic, pid) in parts {
                                if let Some(topic_map) = group_entry.get_mut(&topic) {
                                    topic_map.remove(&pid);
                                    if topic_map.is_empty() {
                                        group_entry.remove(&topic);
                                    }
                                }
                            }
                        }
                    }
                }
                MetadataResponse::Ok
            }
            MetadataCommand::UpsertTransaction(rec) => {
                if let Some(existing) = self.transactions.get(&rec.transactional_id)
                    && rec.coordinator_epoch < existing.coordinator_epoch
                {
                    return MetadataResponse::StaleEpoch {
                        current_epoch: existing.coordinator_epoch,
                    };
                }
                self.transactions.insert(rec.transactional_id.clone(), rec);
                MetadataResponse::Ok
            }
            MetadataCommand::DeleteTransaction { transactional_id } => {
                self.transactions.remove(&transactional_id);
                MetadataResponse::Ok
            }
            MetadataCommand::UpsertClassicGroup(rec) => {
                self.classic_groups.insert(rec.group_id.clone(), rec);
                MetadataResponse::Ok
            }
            MetadataCommand::DeleteClassicGroup { group_id } => {
                self.classic_groups.remove(&group_id);
                MetadataResponse::Ok
            }
            MetadataCommand::UpsertKip848Group(rec) => {
                self.kip848_groups.insert(rec.group_id.clone(), rec);
                MetadataResponse::Ok
            }
            MetadataCommand::DeleteKip848Group { group_id } => {
                self.kip848_groups.remove(&group_id);
                MetadataResponse::Ok
            }
        }
    }
}

/// Commands replicated through Raft consensus to mutate `ClusterMetadata`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MetadataCommand {
    InitCluster {
        cluster_id: String,
    },
    RegisterBroker(BrokerRegistration),
    MarkBrokerDown {
        broker_id: i32,
    },
    BrokerHeartbeat {
        broker_id: i32,
        timestamp_ms: i64,
    },
    CreateTopic(TopicMetadata),
    DeleteTopic {
        name: String,
    },
    CreatePartitions {
        topic: String,
        new_partitions: Vec<PartitionMetadata>,
    },
    UpdatePartitionState {
        topic: String,
        partition: i32,
        leader: i32,
        leader_epoch: i32,
        replicas: Vec<i32>,
        isr: Vec<i32>,
        offline_replicas: Vec<i32>,
        adding_replicas: Vec<i32>,
        removing_replicas: Vec<i32>,
    },
    AlterTopicConfigs {
        topic: String,
        configs: BTreeMap<String, String>,
    },
    AlterBrokerConfigs {
        broker_id: i32,
        configs: BTreeMap<String, String>,
    },
    CreateAcls(Vec<AclRecord>),
    DeleteAcls(Vec<AclRecord>),
    UpsertScramCredential(ScramCredentialRecord),
    DeleteScramCredential {
        username: String,
        mechanism: i8,
    },
    AlterClientQuota {
        entity: BTreeMap<String, Option<String>>,
        updates: BTreeMap<String, Option<f64>>,
    },
    AllocateProducerIds {
        count: i64,
    },
    CommitOffsets {
        group_id: String,
        offsets: Vec<((String, i32), CommittedOffsetRecord)>,
    },
    DeleteGroupOffsets {
        group_id: String,
        /// `None` deletes all offsets for the group.
        partitions: Option<Vec<(String, i32)>>,
    },
    UpsertTransaction(TransactionRecord),
    DeleteTransaction {
        transactional_id: String,
    },
    UpsertClassicGroup(ClassicGroupRecord),
    DeleteClassicGroup {
        group_id: String,
    },
    UpsertKip848Group(Kip848GroupRecord),
    DeleteKip848Group {
        group_id: String,
    },
}

impl fmt::Display for MetadataCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// Response returned after a Raft command is applied to the state machine.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum MetadataResponse {
    Ok,
    AlreadyExists,
    NotFound,
    StaleEpoch { current_epoch: i32 },
    TopicCreated { topic_id: Uuid },
    ProducerIdRange { start: i64, count: i64 },
}

openraft::declare_raft_types!(
    pub TypeConfig:
        D = MetadataCommand,
        R = MetadataResponse,
        NodeId = u64,
        Node = RaftPeerNode,
);
