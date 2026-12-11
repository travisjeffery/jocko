use crate::config::BrokerConfig;
use crate::fetch_session::FetchSessionCache;
use crate::metrics::{BrokerMetrics, serve_metrics_http};
use crate::quota::QuotaManager;
use crate::replication::{run_follower_fetcher, send_write_txn_markers};
use crate::server::serve_kafka_listener;
use anyhow::{Context, Result};
use dashmap::DashMap;
use jocko_coordinator::{EndTxnPlan, GroupCoordinator, Kip848Coordinator, TransactionCoordinator};
use jocko_raft::{
    AclRecord, BrokerRegistration, ClusterMetadata, CommittedOffsetRecord, MetadataCommand,
    MetadataResponse, PartitionMetadata, RaftController, RaftControllerConfig, TopicMetadata,
};
use jocko_security::{
    AclBinding, AclOperation, AclPermissionType, Authorizer, CredentialLookup, PatternType,
    Principal, ResourceType, SaslMechanism, ScramCredential, build_tls_acceptor,
};
use jocko_storage::{LogConfig, PartitionLog, now_epoch_ms, partition_dir};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::write_txn_markers_request::{
    WritableTxnMarker, WritableTxnMarkerTopic,
};
use kafka_protocol::messages::{TopicName, WriteTxnMarkersRequest};
use kafka_protocol::protocol::StrBytes;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::{Duration, sleep};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct FollowerProgress {
    pub log_end_offset: i64,
    pub last_caught_up_ms: i64,
}

struct ActiveFetcher {
    leader_id: i32,
    leader_epoch: i32,
    stop_tx: watch::Sender<bool>,
}

/// Shared runtime state of a running Jocko broker.
pub struct BrokerState {
    pub config: BrokerConfig,
    pub advertised_host: String,
    pub advertised_port: i32,
    pub raft: RaftController,
    pub logs: DashMap<(String, i32), PartitionLog>,
    pub groups: GroupCoordinator,
    pub kip848: Kip848Coordinator,
    pub txns: TransactionCoordinator,
    pub authorizer: Authorizer,
    pub quotas: QuotaManager,
    pub fetch_sessions: FetchSessionCache,
    pub metrics: BrokerMetrics,
    /// On partition leader: `(topic, partition) -> (follower_broker_id -> FollowerProgress)`.
    pub replica_progress: DashMap<(String, i32), HashMap<i32, FollowerProgress>>,
    fetchers: Mutex<HashMap<(String, i32), ActiveFetcher>>,
}

impl BrokerState {
    /// Open or fetch the local `PartitionLog` for `(topic, partition)`.
    pub fn open_or_get_log(&self, topic: &str, partition: i32) -> Result<PartitionLog> {
        let key = (topic.to_string(), partition);
        if let Some(existing) = self.logs.get(&key) {
            return Ok(existing.clone());
        }
        let log_cfg = self.effective_log_config(topic);
        let dir = partition_dir(&self.config.data_dir, topic, partition);
        let log = PartitionLog::open(dir, log_cfg)?;
        self.logs.insert(key, log.clone());
        Ok(log)
    }

    pub fn effective_log_config(&self, topic: &str) -> LogConfig {
        self.raft.with_metadata(|m| {
            if let Some(t) = m.topics.get(topic) {
                self.config
                    .default_log_config
                    .apply_overrides(&t.configs)
                    .unwrap_or_else(|_| self.config.default_log_config.clone())
            } else {
                self.config.default_log_config.clone()
            }
        })
    }

    /// Reconcile local partition logs and follower replication tasks against latest Raft metadata.
    pub fn reconcile_local_replicas(self: &Arc<Self>) {
        let meta = self.raft.metadata();
        let my_id = self.config.broker_id;

        let mut desired_local: HashSet<(String, i32)> = HashSet::new();
        let mut desired_followers: HashMap<(String, i32), (i32, i32, String)> = HashMap::new();
        let mut under_replicated = 0i64;

        for (topic_name, topic) in &meta.topics {
            let log_cfg = self
                .config
                .default_log_config
                .apply_overrides(&topic.configs)
                .unwrap_or_else(|_| self.config.default_log_config.clone());

            for (&pid, part) in &topic.partitions {
                if part.leader == my_id && part.isr.len() < part.replicas.len() {
                    under_replicated += 1;
                }
                if !part.replicas.contains(&my_id) {
                    continue;
                }
                let key = (topic_name.clone(), pid);
                desired_local.insert(key.clone());

                if let Some(existing) = self.logs.get(&key) {
                    existing.update_config(log_cfg.clone());
                } else {
                    let dir = partition_dir(&self.config.data_dir, topic_name, pid);
                    match PartitionLog::open(dir, log_cfg.clone()) {
                        Ok(log) => {
                            self.logs.insert(key.clone(), log);
                        }
                        Err(e) => {
                            tracing::error!(
                                broker_id = my_id,
                                topic = %topic_name,
                                partition = pid,
                                "failed to open partition log: {e}"
                            );
                        }
                    }
                }

                if part.leader != my_id
                    && part.leader >= 0
                    && let Some(leader_broker) = meta.brokers.get(&part.leader)
                {
                    let addr = format!("{}:{}", leader_broker.host, leader_broker.port);
                    desired_followers.insert(key, (part.leader, part.leader_epoch, addr));
                }
            }
        }

        // Remove logs for partitions no longer assigned to this broker (e.g. DeleteTopics).
        let to_remove: Vec<(String, i32)> = self
            .logs
            .iter()
            .filter(|entry| !desired_local.contains(entry.key()))
            .map(|entry| entry.key().clone())
            .collect();
        for key in to_remove {
            if let Some((_, log)) = self.logs.remove(&key) {
                let _ = log.delete();
            }
            self.replica_progress.remove(&key);
        }

        // Reconcile follower replication fetcher tasks.
        let mut fetchers = self.fetchers.lock();
        fetchers.retain(|key, active| match desired_followers.get(key) {
            Some(&(lid, epoch, _)) if active.leader_id == lid && active.leader_epoch == epoch => {
                true
            }
            _ => {
                let _ = active.stop_tx.send(true);
                false
            }
        });

        for (key, (leader_id, leader_epoch, leader_addr)) in desired_followers {
            if fetchers.contains_key(&key) {
                continue;
            }
            let (stop_tx, stop_rx) = watch::channel(false);
            let broker = Arc::clone(self);
            let (topic, partition) = key.clone();
            tokio::spawn(run_follower_fetcher(
                broker,
                topic,
                partition,
                leader_id,
                leader_addr,
                leader_epoch,
                stop_rx,
            ));
            fetchers.insert(
                key,
                ActiveFetcher {
                    leader_id,
                    leader_epoch,
                    stop_tx,
                },
            );
        }

        // Update Prometheus gauges.
        self.metrics.topics_count.set(meta.topics.len() as i64);
        self.metrics.partitions_count.set(self.logs.len() as i64);
        self.metrics
            .under_replicated_partitions
            .set(under_replicated);
        self.metrics
            .consumer_groups_count
            .set((self.groups.group_count() + self.kip848.list_groups().len()) as i64);
        self.metrics
            .active_transactions_count
            .set(self.txns.active_count() as i64);
        self.metrics.raft_term.set(self.raft.current_term() as i64);
        self.metrics
            .raft_is_leader
            .set(if self.raft.is_leader() { 1 } else { 0 });
    }

    /// Record a follower's fetch offset on the partition leader, advancing HW and expanding ISR.
    pub fn record_follower_fetch(
        self: &Arc<Self>,
        topic: &str,
        partition: i32,
        follower_id: i32,
        fetch_offset: i64,
        leader_leo: i64,
    ) {
        let now = now_epoch_ms();
        let key = (topic.to_string(), partition);
        {
            let mut map = self.replica_progress.entry(key.clone()).or_default();
            let entry = map.entry(follower_id).or_insert(FollowerProgress {
                log_end_offset: 0,
                last_caught_up_ms: now,
            });
            entry.log_end_offset = fetch_offset;
            if fetch_offset >= leader_leo {
                entry.last_caught_up_ms = now;
            }
        }

        // Compute new HW = min(LEO of all replicas currently in ISR).
        let part_meta = self.raft.with_metadata(|m| {
            m.topics
                .get(topic)
                .and_then(|t| t.partitions.get(&partition))
                .cloned()
        });
        let Some(part) = part_meta else { return };
        if part.leader != self.config.broker_id {
            return;
        }

        let mut min_isr_leo = leader_leo;
        if let Some(progress_map) = self.replica_progress.get(&key) {
            for &isr_id in &part.isr {
                if isr_id == self.config.broker_id {
                    continue;
                }
                let f_leo = progress_map
                    .get(&isr_id)
                    .map(|p| p.log_end_offset)
                    .unwrap_or(0);
                min_isr_leo = min_isr_leo.min(f_leo);
            }
        } else if part.isr.len() > 1 {
            min_isr_leo = 0;
        }

        if let Some(log) = self.logs.get(&key) {
            log.set_high_watermark(min_isr_leo);
        }

        // Expand ISR if this follower caught up to HW/LEO and wasn't in ISR.
        if part.replicas.contains(&follower_id)
            && !part.isr.contains(&follower_id)
            && fetch_offset >= min_isr_leo
        {
            let mut new_isr = part.isr.clone();
            new_isr.push(follower_id);
            let mut new_offline = part.offline_replicas.clone();
            new_offline.retain(|&id| id != follower_id);
            let broker = Arc::clone(self);
            let t_name = topic.to_string();
            let p_clone = part.clone();
            tokio::spawn(async move {
                let _ = broker
                    .raft
                    .apply(MetadataCommand::UpdatePartitionState {
                        topic: t_name,
                        partition,
                        leader: p_clone.leader,
                        leader_epoch: p_clone.leader_epoch,
                        replicas: p_clone.replicas,
                        isr: new_isr,
                        offline_replicas: new_offline,
                        adding_replicas: p_clone.adding_replicas,
                        removing_replicas: p_clone.removing_replicas,
                    })
                    .await;
            });
        }
    }

    /// Create a topic with rack-aware round-robin replica assignment (or explicit assignments) via Raft.
    #[allow(clippy::too_many_arguments)]
    pub async fn create_topic(
        self: &Arc<Self>,
        name: &str,
        num_partitions: i32,
        replication_factor: i16,
        explicit_assignments: BTreeMap<i32, Vec<i32>>,
        configs: BTreeMap<String, String>,
        is_internal: bool,
        validate_only: bool,
    ) -> std::result::Result<TopicMetadata, (ResponseError, String)> {
        if !is_valid_topic_name(name) {
            return Err((
                ResponseError::InvalidTopicException,
                format!("invalid topic name '{name}'"),
            ));
        }
        // Validate topic config overrides before creating.
        if let Err(e) = self.config.default_log_config.apply_overrides(&configs) {
            return Err((ResponseError::InvalidConfig, e.to_string()));
        }

        let meta = self.raft.metadata();
        if meta.topics.contains_key(name) {
            return Err((
                ResponseError::TopicAlreadyExists,
                format!("topic '{name}' already exists"),
            ));
        }

        let mut live_brokers: Vec<&BrokerRegistration> = meta.live_brokers();
        live_brokers.sort_by_key(|b| (b.rack.clone().unwrap_or_default(), b.broker_id));
        if live_brokers.is_empty() {
            return Err((
                ResponseError::BrokerNotAvailable,
                "no live brokers registered".into(),
            ));
        }

        let mut partitions = BTreeMap::new();
        if !explicit_assignments.is_empty() {
            for (pid, replicas) in explicit_assignments {
                if replicas.is_empty() {
                    return Err((
                        ResponseError::InvalidReplicaAssignment,
                        format!("empty replica assignment for partition {pid}"),
                    ));
                }
                for &rid in &replicas {
                    if !meta.brokers.contains_key(&rid) {
                        return Err((
                            ResponseError::InvalidReplicaAssignment,
                            format!("unknown broker {rid} in replica assignment"),
                        ));
                    }
                }
                let leader = replicas[0];
                partitions.insert(
                    pid,
                    PartitionMetadata {
                        partition_id: pid,
                        leader,
                        leader_epoch: 0,
                        isr: replicas.clone(),
                        replicas,
                        offline_replicas: vec![],
                        adding_replicas: vec![],
                        removing_replicas: vec![],
                    },
                );
            }
        } else {
            let np = if num_partitions <= 0 {
                self.config.default_num_partitions
            } else {
                num_partitions
            };
            let rf = if replication_factor <= 0 {
                self.config.default_replication_factor
            } else {
                replication_factor
            };
            if np <= 0 {
                return Err((
                    ResponseError::InvalidPartitions,
                    format!("invalid partition count {np}"),
                ));
            }
            if (rf as usize) > live_brokers.len() {
                return Err((
                    ResponseError::InvalidReplicationFactor,
                    format!(
                        "replication factor {rf} exceeds live brokers ({})",
                        live_brokers.len()
                    ),
                ));
            }

            // Rack-aware round-robin placement: stagger starting broker by topic hash.
            let start_offset = stable_hash(name) as usize % live_brokers.len();
            for pid in 0..np {
                let mut replicas = Vec::with_capacity(rf as usize);
                for r in 0..(rf as usize) {
                    let idx = (start_offset + pid as usize + r) % live_brokers.len();
                    replicas.push(live_brokers[idx].broker_id);
                }
                let leader = replicas[0];
                partitions.insert(
                    pid,
                    PartitionMetadata {
                        partition_id: pid,
                        leader,
                        leader_epoch: 0,
                        isr: replicas.clone(),
                        replicas,
                        offline_replicas: vec![],
                        adding_replicas: vec![],
                        removing_replicas: vec![],
                    },
                );
            }
        }

        let topic_meta = TopicMetadata {
            name: name.to_string(),
            topic_id: Uuid::new_v4(),
            is_internal,
            partitions,
            configs,
        };

        if validate_only {
            return Ok(topic_meta);
        }

        match self
            .raft
            .apply(MetadataCommand::CreateTopic(topic_meta.clone()))
            .await
        {
            Ok(MetadataResponse::TopicCreated { .. }) => {
                self.reconcile_local_replicas();
                Ok(topic_meta)
            }
            Ok(MetadataResponse::AlreadyExists) => Err((
                ResponseError::TopicAlreadyExists,
                format!("topic '{name}' already exists"),
            )),
            Ok(_) => {
                self.reconcile_local_replicas();
                Ok(topic_meta)
            }
            Err(e) => Err((ResponseError::UnknownServerError, e.to_string())),
        }
    }

    /// Execute an `EndTxnPlan` by writing COMMIT/ABORT control markers to every participating
    /// partition (locally or via inter-broker `WriteTxnMarkers`) and committing staged offsets.
    pub async fn execute_end_txn_plan(self: &Arc<Self>, plan: EndTxnPlan) {
        let meta = self.raft.metadata();
        let my_id = self.config.broker_id;

        // Group partitions by leader broker.
        let mut by_leader: HashMap<i32, Vec<(String, i32)>> = HashMap::new();
        for (topic, pid) in &plan.partitions {
            let leader = meta
                .topics
                .get(topic)
                .and_then(|t| t.partitions.get(pid))
                .map(|p| p.leader)
                .unwrap_or(my_id);
            by_leader
                .entry(leader)
                .or_default()
                .push((topic.clone(), *pid));
        }

        for (leader_id, parts) in by_leader {
            if leader_id == my_id {
                for (topic, pid) in parts {
                    let (leader_epoch, is_single_isr) = meta
                        .topics
                        .get(&topic)
                        .and_then(|t| t.partitions.get(&pid))
                        .map(|p| (p.leader_epoch, p.isr.len() <= 1))
                        .unwrap_or((0, true));
                    if let Ok(log) = self.open_or_get_log(&topic, pid) {
                        let _ = log.append_control_batch(
                            leader_epoch,
                            plan.producer_id,
                            plan.producer_epoch,
                            plan.committed,
                            plan.coordinator_epoch,
                            is_single_isr,
                        );
                    }
                }
            } else if let Some(broker) = meta.brokers.get(&leader_id) {
                let addr = format!("{}:{}", broker.host, broker.port);
                let mut by_topic: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                for (t, p) in parts {
                    by_topic.entry(t).or_default().push(p);
                }
                let topics: Vec<WritableTxnMarkerTopic> = by_topic
                    .into_iter()
                    .map(|(t, ps)| {
                        WritableTxnMarkerTopic::default()
                            .with_name(TopicName::from(StrBytes::from_string(t)))
                            .with_partition_indexes(ps)
                    })
                    .collect();
                let req = WriteTxnMarkersRequest::default().with_markers(vec![
                    WritableTxnMarker::default()
                        .with_producer_id(plan.producer_id.into())
                        .with_producer_epoch(plan.producer_epoch)
                        .with_transaction_result(plan.committed)
                        .with_coordinator_epoch(plan.coordinator_epoch)
                        .with_topics(topics),
                ]);
                let _ = send_write_txn_markers(&addr, &req).await;
            }
        }

        // On COMMIT, materialize all staged transactional consumer offsets in Raft metadata.
        if plan.committed {
            let now = now_epoch_ms();
            for (group_id, offsets) in plan.staged_offsets {
                let entries: Vec<((String, i32), CommittedOffsetRecord)> = offsets
                    .into_iter()
                    .map(|(tp, staged)| {
                        (
                            tp,
                            CommittedOffsetRecord {
                                offset: staged.offset,
                                leader_epoch: staged.leader_epoch,
                                metadata: staged.metadata,
                                commit_timestamp_ms: now,
                            },
                        )
                    })
                    .collect();
                if !entries.is_empty() {
                    let _ = self
                        .raft
                        .apply(MetadataCommand::CommitOffsets {
                            group_id,
                            offsets: entries,
                        })
                        .await;
                }
            }
        }

        self.txns
            .complete_end_txn(&plan.transactional_id, plan.committed);
    }

    pub fn credential_lookup(&self) -> CredentialLookup {
        let mut lookup = CredentialLookup {
            static_users: self.config.sasl_users.clone(),
            scram_users: BTreeMap::new(),
        };
        self.raft.with_metadata(|m| {
            for by_mech in m.scram_credentials.values() {
                for rec in by_mech.values() {
                    if let Some(mech) = SaslMechanism::from_scram_code(rec.mechanism) {
                        lookup.scram_users.insert(
                            (rec.username.clone(), mech),
                            ScramCredential {
                                mechanism: mech,
                                iterations: rec.iterations.max(4096) as u32,
                                salt: rec.salt.clone(),
                                stored_key: rec.stored_key.clone(),
                                server_key: rec.server_key.clone(),
                            },
                        );
                    }
                }
            }
        });
        lookup
    }

    pub fn authorize(
        &self,
        principal: &Principal,
        host: &str,
        resource_type: ResourceType,
        resource_name: &str,
        op: AclOperation,
    ) -> bool {
        if !self.authorizer.is_enabled() {
            return true;
        }
        let bindings = self
            .raft
            .with_metadata(|m| m.acls.iter().map(acl_record_to_binding).collect::<Vec<_>>());
        self.authorizer
            .authorize(&bindings, principal, host, resource_type, resource_name, op)
    }

    /// Resolve the coordinator broker for a group or transaction key.
    ///
    /// Routes to the active Raft controller leader (or self if leader unknown) so coordinator
    /// state seamlessly survives broker failover with Raft-replicated offsets & transactions.
    pub fn coordinator_broker(&self) -> BrokerRegistration {
        let meta = self.raft.metadata();
        if let Some(lid) = self.raft.leader_id()
            && let Some(b) = meta.brokers.get(&(lid as i32))
            && b.alive
        {
            return b.clone();
        }
        if let Some(b) = meta.brokers.get(&self.config.broker_id) {
            return b.clone();
        }
        BrokerRegistration {
            broker_id: self.config.broker_id,
            host: self.advertised_host.clone(),
            port: self.advertised_port,
            rack: self.config.rack.clone(),
            raft_addr: self.raft.raft_addr().to_string(),
            epoch: 1,
            alive: true,
            last_heartbeat_ms: now_epoch_ms(),
        }
    }

    pub fn topic_partitions_map(&self) -> HashMap<String, (Uuid, i32)> {
        self.raft.with_metadata(|m| {
            m.topics
                .iter()
                .map(|(name, t)| (name.clone(), (t.topic_id, t.partitions.len() as i32)))
                .collect()
        })
    }

    pub fn resolve_topic_name(&self, name: &str, topic_id: Uuid) -> Option<String> {
        if !name.is_empty() {
            return Some(name.to_string());
        }
        if !topic_id.is_nil() {
            return self
                .raft
                .with_metadata(|m| m.topic_ids.get(&topic_id).cloned());
        }
        None
    }

    pub fn metadata_snapshot(&self) -> ClusterMetadata {
        self.raft.metadata()
    }
}

pub fn acl_record_to_binding(r: &AclRecord) -> AclBinding {
    AclBinding {
        resource_type: ResourceType::from_i8(r.resource_type),
        resource_name: r.resource_name.clone(),
        pattern_type: PatternType::from_i8(r.pattern_type),
        principal: r.principal.clone(),
        host: r.host.clone(),
        operation: AclOperation::from_i8(r.operation),
        permission_type: AclPermissionType::from_i8(r.permission_type),
    }
}

pub fn is_valid_topic_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 249
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'))
}

fn stable_hash(s: &str) -> u64 {
    let mut h: u64 = 14695981039346656037;
    for b in s.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(1099511628211);
    }
    h
}

/// Running Jocko broker handle owning TCP/TLS listeners, Raft controller, replication, and background loops.
pub struct Broker {
    pub state: Arc<BrokerState>,
    kafka_addr: SocketAddr,
    metrics_addr: Option<SocketAddr>,
    shutdown_tx: watch::Sender<bool>,
}

impl Broker {
    pub async fn start(config: BrokerConfig) -> Result<Self> {
        std::fs::create_dir_all(&config.data_dir)
            .with_context(|| format!("create data dir {:?}", config.data_dir))?;

        let kafka_listener = TcpListener::bind(&config.broker_addr)
            .await
            .with_context(|| format!("bind kafka listener at {}", config.broker_addr))?;
        let kafka_addr = kafka_listener.local_addr()?;

        let (advertised_host, advertised_port) =
            parse_advertised_addr(config.advertised_addr.as_deref(), kafka_addr);

        let tls_acceptor = if config.security_protocol.uses_tls() {
            let tls_cfg = config
                .tls
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("TLS protocol configured without [tls] cert/key"))?;
            Some(build_tls_acceptor(tls_cfg)?)
        } else {
            None
        };

        let raft = RaftController::start(
            RaftControllerConfig {
                node_id: config.broker_id.max(1) as u64,
                bind_addr: config.raft_addr.clone(),
                advertised_addr: config.advertised_raft_addr.clone(),
                bootstrap: config.bootstrap,
                initial_voters: config.initial_voters.clone(),
                join_addrs: config.join_addrs.clone(),
                cluster_id: config.cluster_id.clone(),
            },
            &config.data_dir,
        )
        .await
        .context("start embedded raft controller")?;

        let groups = GroupCoordinator::new(Duration::from_millis(
            config.group_initial_rebalance_delay_ms,
        ));
        let kip848 = Kip848Coordinator::default();
        let txns = TransactionCoordinator::new();
        let authorizer = Authorizer::new(config.authorizer.clone());
        let metrics = BrokerMetrics::new();

        let state = Arc::new(BrokerState {
            config: config.clone(),
            advertised_host: advertised_host.clone(),
            advertised_port,
            raft,
            logs: DashMap::new(),
            groups,
            kip848,
            txns,
            authorizer,
            quotas: QuotaManager::new(),
            fetch_sessions: FetchSessionCache::default(),
            metrics: metrics.clone(),
            replica_progress: DashMap::new(),
            fetchers: Mutex::new(HashMap::new()),
        });

        // Register this broker in Raft cluster metadata.
        let reg = BrokerRegistration {
            broker_id: config.broker_id,
            host: advertised_host,
            port: advertised_port,
            rack: config.rack.clone(),
            raft_addr: state.raft.raft_addr().to_string(),
            epoch: now_epoch_ms(),
            alive: true,
            last_heartbeat_ms: now_epoch_ms(),
        };
        state
            .raft
            .apply(MetadataCommand::RegisterBroker(reg))
            .await
            .context("register broker in raft metadata")?;

        state.reconcile_local_replicas();

        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        // Start Kafka wire-protocol server.
        tokio::spawn(serve_kafka_listener(
            kafka_listener,
            tls_acceptor,
            Arc::clone(&state),
            shutdown_rx.clone(),
        ));

        // Optional Prometheus /metrics and /healthz HTTP server.
        let metrics_addr = if let Some(ref addr) = config.metrics_addr {
            if !addr.is_empty() {
                let m_listener = TcpListener::bind(addr)
                    .await
                    .with_context(|| format!("bind metrics listener at {addr}"))?;
                let bound = m_listener.local_addr()?;
                let st_health = Arc::clone(&state);
                let health_fn = Arc::new(move || {
                    let meta = st_health.raft.metadata();
                    serde_json::json!({
                        "status": "ok",
                        "broker_id": st_health.config.broker_id,
                        "cluster_id": meta.cluster_id,
                        "controller_id": st_health.raft.leader_id().map(|id| id as i32).unwrap_or(-1),
                        "raft_term": st_health.raft.current_term(),
                        "topics": meta.topics.len(),
                        "live_brokers": meta.live_brokers().len(),
                    })
                });
                tokio::spawn(serve_metrics_http(
                    m_listener,
                    metrics,
                    health_fn,
                    shutdown_rx.clone(),
                ));
                Some(bound)
            } else {
                None
            }
        } else {
            None
        };

        // Background metadata change watcher -> reconciles local replicas & follower fetchers.
        {
            let st = Arc::clone(&state);
            let mut meta_rx = st.raft.subscribe_metadata_changes();
            let mut sd = shutdown_rx.clone();
            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = sd.changed() => if *sd.borrow() { break; },
                        res = meta_rx.changed() => {
                            if res.is_err() { break; }
                            st.reconcile_local_replicas();
                        }
                    }
                }
            });
        }

        // Background broker heartbeat, failover monitor, ISR shrink, session/txn expiry, and retention/compaction.
        {
            let st = Arc::clone(&state);
            let mut sd = shutdown_rx.clone();
            tokio::spawn(async move {
                let mut tick = 0u64;
                let hb_interval =
                    Duration::from_millis(st.config.broker_heartbeat_interval_ms.max(200));
                let ret_ticks = (st.config.log_retention_check_interval_ms
                    / st.config.broker_heartbeat_interval_ms.max(200))
                .max(1);

                loop {
                    tokio::select! {
                        _ = sd.changed() => if *sd.borrow() { break; },
                        _ = sleep(hb_interval) => {}
                    }
                    tick += 1;
                    let now = now_epoch_ms();

                    // 1. Send broker liveness heartbeat to Raft metadata.
                    let _ = st
                        .raft
                        .apply(MetadataCommand::BrokerHeartbeat {
                            broker_id: st.config.broker_id,
                            timestamp_ms: now,
                        })
                        .await;

                    // 2. Expire classic & KIP-848 consumer group sessions and expired transactions.
                    st.groups.expire_sessions();
                    let tp_map = st.topic_partitions_map();
                    st.kip848.expire_sessions(&tp_map);
                    for expired_plan in st.txns.collect_expired_transactions() {
                        st.execute_end_txn_plan(expired_plan).await;
                    }

                    // 3. Leader-only ISR shrink check for lagging followers.
                    check_isr_shrink(&st, now).await;

                    // 4. Controller-only broker failure detection & automatic leader failover.
                    if st.raft.is_leader() {
                        check_broker_failover(&st, now).await;
                    }

                    // 5. Periodic log retention (ms, bytes, smart disk %) and compaction.
                    if tick.is_multiple_of(ret_ticks) {
                        for entry in st.logs.iter() {
                            if let Err(e) = entry.value().run_maintenance() {
                                tracing::warn!(
                                    topic = %entry.key().0,
                                    partition = entry.key().1,
                                    "log maintenance error: {e}"
                                );
                            }
                        }
                    }
                }
            });
        }

        tracing::info!(
            broker_id = config.broker_id,
            kafka_addr = %kafka_addr,
            raft_addr = %state.raft.bound_addr(),
            metrics_addr = ?metrics_addr,
            "jocko broker started"
        );

        Ok(Self {
            state,
            kafka_addr,
            metrics_addr,
            shutdown_tx,
        })
    }

    pub fn kafka_addr(&self) -> SocketAddr {
        self.kafka_addr
    }

    pub fn raft_addr(&self) -> SocketAddr {
        self.state.raft.bound_addr()
    }

    pub fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    pub fn broker_id(&self) -> i32 {
        self.state.config.broker_id
    }

    pub async fn shutdown(self) -> Result<()> {
        let _ = self.shutdown_tx.send(true);
        // Stop all follower replication fetchers.
        {
            let mut fetchers = self.state.fetchers.lock();
            for (_, f) in fetchers.drain() {
                let _ = f.stop_tx.send(true);
            }
        }
        // Mark broker down cleanly if cluster is still reachable.
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            self.state.raft.apply(MetadataCommand::MarkBrokerDown {
                broker_id: self.state.config.broker_id,
            }),
        )
        .await;
        // Flush all local commit logs.
        for entry in self.state.logs.iter() {
            let _ = entry.value().flush();
        }
        self.state.raft.shutdown().await?;
        Ok(())
    }
}

async fn check_isr_shrink(st: &Arc<BrokerState>, now_ms: i64) {
    let lag_max = st.config.replica_lag_time_max_ms as i64;
    let meta = st.raft.metadata();
    let my_id = st.config.broker_id;

    for (topic_name, topic) in &meta.topics {
        for (&pid, part) in &topic.partitions {
            if part.leader != my_id || part.isr.len() <= 1 {
                continue;
            }
            let key = (topic_name.clone(), pid);
            let Some(log) = st.logs.get(&key) else {
                continue;
            };
            let leo = log.log_end_offset();
            let mut shrunk = false;
            let mut new_isr = Vec::with_capacity(part.isr.len());
            for &rid in &part.isr {
                if rid == my_id {
                    new_isr.push(rid);
                    continue;
                }
                let lag_ok = st
                    .replica_progress
                    .get(&key)
                    .and_then(|m| m.get(&rid).cloned())
                    .map(|p| p.log_end_offset >= leo || now_ms - p.last_caught_up_ms <= lag_max)
                    .unwrap_or(false);
                if lag_ok {
                    new_isr.push(rid);
                } else {
                    shrunk = true;
                }
            }
            if shrunk {
                let _ = st
                    .raft
                    .apply(MetadataCommand::UpdatePartitionState {
                        topic: topic_name.clone(),
                        partition: pid,
                        leader: part.leader,
                        leader_epoch: part.leader_epoch,
                        replicas: part.replicas.clone(),
                        isr: new_isr,
                        offline_replicas: part.offline_replicas.clone(),
                        adding_replicas: part.adding_replicas.clone(),
                        removing_replicas: part.removing_replicas.clone(),
                    })
                    .await;
            }
        }
    }
}

async fn check_broker_failover(st: &Arc<BrokerState>, now_ms: i64) {
    let timeout_ms = st.config.broker_session_timeout_ms as i64;
    let meta = st.raft.metadata();

    let mut dead_brokers = HashSet::new();
    for (&bid, b) in &meta.brokers {
        if bid == st.config.broker_id {
            continue;
        }
        if !b.alive || now_ms.saturating_sub(b.last_heartbeat_ms) > timeout_ms {
            dead_brokers.insert(bid);
            if b.alive {
                let _ = st
                    .raft
                    .apply(MetadataCommand::MarkBrokerDown { broker_id: bid })
                    .await;
            }
        }
    }

    if dead_brokers.is_empty() {
        return;
    }

    for (topic_name, topic) in &meta.topics {
        let unclean = st
            .config
            .default_log_config
            .apply_overrides(&topic.configs)
            .map(|c| c.unclean_leader_election_enable)
            .unwrap_or(false);

        for (&pid, part) in &topic.partitions {
            if !dead_brokers.contains(&part.leader) {
                continue;
            }
            let new_isr: Vec<i32> = part
                .isr
                .iter()
                .copied()
                .filter(|id| !dead_brokers.contains(id))
                .collect();
            let new_leader = new_isr.first().copied().or_else(|| {
                if unclean {
                    part.replicas
                        .iter()
                        .copied()
                        .find(|id| !dead_brokers.contains(id))
                } else {
                    None
                }
            });

            let Some(chosen_leader) = new_leader else {
                continue;
            };
            let offline: Vec<i32> = part
                .replicas
                .iter()
                .copied()
                .filter(|id| dead_brokers.contains(id))
                .collect();
            let effective_isr = if new_isr.is_empty() {
                vec![chosen_leader]
            } else {
                new_isr
            };

            tracing::warn!(
                topic = %topic_name,
                partition = pid,
                old_leader = part.leader,
                new_leader = chosen_leader,
                new_epoch = part.leader_epoch + 1,
                "controller electing new partition leader after broker failure"
            );

            let _ = st
                .raft
                .apply(MetadataCommand::UpdatePartitionState {
                    topic: topic_name.clone(),
                    partition: pid,
                    leader: chosen_leader,
                    leader_epoch: part.leader_epoch + 1,
                    replicas: part.replicas.clone(),
                    isr: effective_isr,
                    offline_replicas: offline,
                    adding_replicas: part.adding_replicas.clone(),
                    removing_replicas: part.removing_replicas.clone(),
                })
                .await;
        }
    }
}

fn parse_advertised_addr(advertised: Option<&str>, bound: SocketAddr) -> (String, i32) {
    if let Some(addr) = advertised
        && let Some((h, p)) = addr.rsplit_once(':')
        && let Ok(port) = p.parse::<i32>()
    {
        return (h.to_string(), port);
    }
    let host = if bound.ip().is_unspecified() {
        "127.0.0.1".to_string()
    } else {
        bound.ip().to_string()
    };
    (host, bound.port() as i32)
}
