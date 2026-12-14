use crate::config::BrokerConfig;
use crate::fetch_session::FetchSessionCache;
use crate::metrics::{BrokerMetrics, serve_metrics_http};
use crate::quota::QuotaManager;
use crate::replication::{run_follower_fetcher, send_write_txn_markers};
use crate::server::serve_kafka_listener;
use anyhow::{Context, Result};
use dashmap::DashMap;
use jocko_coordinator::{
    ClassicGroupMemberStateSnapshot, ClassicGroupStateSnapshot, EndTxnPlan, GroupCoordinator,
    GroupState, Kip848Coordinator, Kip848GroupStateSnapshot, Kip848MemberStateSnapshot,
    StagedTxnOffset, TransactionCoordinator, TransactionMetadata, TxnState,
};
use jocko_raft::{
    AclRecord, BrokerRegistration, ClassicGroupMemberRecord, ClassicGroupRecord, ClusterMetadata,
    CommittedOffsetRecord, Kip848GroupRecord, Kip848MemberRecord, MetadataCommand,
    MetadataResponse, PartitionMetadata, RaftController, RaftControllerConfig, TopicMetadata,
    TransactionRecord,
};
use jocko_security::{
    AclBinding, AclOperation, AclPermissionType, Authorizer, CredentialLookup, PatternType,
    Principal, ResourceType, SaslMechanism, ScramCredential, build_tls_acceptor,
    build_tls_connector,
};
use jocko_storage::{LogConfig, PartitionLog, now_epoch_ms, partition_dir};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::write_txn_markers_request::{
    WritableTxnMarker, WritableTxnMarkerTopic,
};
use kafka_protocol::messages::{TopicName, WriteTxnMarkersRequest};
use kafka_protocol::protocol::StrBytes;
use parking_lot::{Mutex, RwLock};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::{Duration, sleep};
use tokio_rustls::TlsConnector;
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
    log_lookup: RwLock<HashMap<String, Vec<Option<PartitionLog>>>>,
    log_lookup_epoch: AtomicU64,
    pub groups: GroupCoordinator,
    pub kip848: Kip848Coordinator,
    pub txns: TransactionCoordinator,
    pub authorizer: Authorizer,
    pub quotas: QuotaManager,
    pub fetch_sessions: FetchSessionCache,
    pub metrics: BrokerMetrics,
    /// Optional TLS client connector for inter-broker replication & control RPCs.
    pub tls_connector: Option<TlsConnector>,
    /// On partition leader: `(topic, partition) -> (follower_broker_id -> FollowerProgress)`.
    pub replica_progress: DashMap<(String, i32), HashMap<i32, FollowerProgress>>,
    /// On partition leader: followers whose ISR expansion is in-flight to Raft (KIP-497
    /// maximal ISR so `acks=-1` never completes on single-ISR before the joining follower
    /// replicates newly appended records).
    pending_isr_additions: DashMap<(String, i32), HashSet<i32>>,
    fetchers: Mutex<HashMap<(String, i32), ActiveFetcher>>,
    /// Raft term for which this broker last hydrated coordinator state from `ClusterMetadata`.
    hydrated_coordinator_term: Mutex<u64>,
    /// Minimum Raft log index that must be applied before caching `hydrated_coordinator_term`
    /// again after a failed/timed-out coordinator Raft write (guards against late commit of an
    /// earlier timed-out proposal in the same term).
    rehydrate_until_log_index: AtomicU64,
    /// Serializes async ISR/reassignment metadata updates to avoid lost concurrent updates.
    partition_update_lock: tokio::sync::Mutex<()>,
    /// Epoch ms until which this broker's controller-confirmed heartbeat lease permits writes.
    lease_expires_at_ms: AtomicI64,
    /// Wakes the heartbeat loop promptly when metadata updates arrive without an active lease.
    lease_renew_notify: tokio::sync::Notify,
    /// True once more than one broker is registered in cluster metadata (enables lease fencing).
    multi_broker: AtomicBool,
    /// Tracks `(leader_epoch, isr_len)` for partitions currently led locally so
    /// `reconcile_local_replicas` distinguishes leader promotion from existing-leader ISR shrink.
    local_leader_state: Mutex<HashMap<(String, i32), (i32, usize)>>,
    /// Epoch ms when this broker last observed itself becoming Raft leader (failover grace).
    raft_leader_since_ms: AtomicI64,
    /// Last Raft term observed by the background failover monitor.
    raft_leader_observed_term: AtomicU64,
    /// Guards against overlapping `execute_end_txn_plan` tasks for the same transactional id.
    in_flight_txn_recoveries: Mutex<HashSet<String>>,
}

struct TxnRecoveryGuard {
    set: Arc<BrokerState>,
    tid: String,
}

impl Drop for TxnRecoveryGuard {
    fn drop(&mut self) {
        self.set.in_flight_txn_recoveries.lock().remove(&self.tid);
    }
}

impl BrokerState {
    fn broker_lease_window_ms(&self) -> i64 {
        let session_ms = self.config.broker_session_timeout_ms as i64;
        let safety_margin = (session_ms / 8).clamp(100, 1_000);
        (session_ms - safety_margin).max(session_ms / 2).max(100)
    }

    pub fn refresh_broker_lease(&self, heartbeat_ts_ms: i64) {
        let expires = heartbeat_ts_ms.saturating_add(self.broker_lease_window_ms());
        let mut cur = self.lease_expires_at_ms.load(Ordering::Acquire);
        while expires > cur {
            match self.lease_expires_at_ms.compare_exchange(
                cur,
                expires,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Immediately revoke this broker's local write lease (e.g. after `MarkBrokerDown`)
    /// and wake any in-flight `acks=-1` waiters so they fail closed immediately.
    pub fn invalidate_broker_lease(&self) {
        self.lease_expires_at_ms.store(0, Ordering::Release);
        for entry in self.logs.iter() {
            entry.value().notifier().notify_waiters();
        }
    }

    /// Remaining duration before this broker's write lease expires (or `None` in single-broker mode).
    pub fn broker_lease_remaining(&self) -> Option<Duration> {
        if !self.multi_broker.load(Ordering::Acquire) {
            return None;
        }
        if self.raft.has_quorum_lease() {
            return Some(Duration::from_millis(200));
        }
        let rem_ms = self
            .lease_expires_at_ms
            .load(Ordering::Acquire)
            .saturating_sub(now_epoch_ms());
        Some(Duration::from_millis(rem_ms.max(0) as u64))
    }

    /// Returns true if this broker holds an active controller-backed heartbeat lease
    /// (always true in single-broker clusters or while holding an active Raft quorum lease).
    /// Prevents isolated partition leaders from accepting split-brain writes after the
    /// controller can fence them.
    #[inline]
    pub fn has_broker_lease(&self) -> bool {
        if !self.multi_broker.load(Ordering::Acquire) || self.raft.has_quorum_lease() {
            return true;
        }
        now_epoch_ms() < self.lease_expires_at_ms.load(Ordering::Acquire)
    }

    /// Refresh the local write lease only after confirming the local Raft state machine
    /// applied this broker's committed heartbeat (`alive && last_heartbeat_ms >= hb_ts`).
    /// Prevents asymmetric partitions (follower->leader open, leader->follower blocked)
    /// from extending a write lease while local metadata still reflects stale leadership.
    pub(crate) fn refresh_broker_lease_if_locally_applied(&self, hb_ts: i64) -> bool {
        let my_id = self.config.broker_id;
        let applied = self.raft.with_metadata(|m| {
            m.brokers
                .get(&my_id)
                .filter(|b| b.alive && b.last_heartbeat_ms >= hb_ts)
                .map(|b| b.last_heartbeat_ms)
        });
        if let Some(committed_ts) = applied {
            self.refresh_broker_lease(committed_ts);
            self.has_broker_lease()
        } else {
            false
        }
    }

    /// Ensure this broker holds a valid controller-backed write lease before accepting a write.
    ///
    /// Fast path: single atomic load via `has_broker_lease()`.
    /// Slow path (expired lease, e.g. across a Raft leader election): commit a fresh
    /// `BrokerHeartbeat` through Raft quorum AND verify the local state machine applied it.
    /// An isolated or asymmetrically partitioned broker fails closed.
    pub async fn ensure_broker_lease(&self, max_wait: Duration) -> bool {
        if self.has_broker_lease() {
            return true;
        }
        let wait = max_wait.min(Duration::from_millis(1_000));
        let deadline = tokio::time::Instant::now() + wait;
        if self.raft.leader_id().is_none() {
            let _ = self.raft.wait_for_leader(wait / 2).await;
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return false;
        }
        let hb_ts = now_epoch_ms();
        if self
            .raft
            .apply_with_timeout(
                MetadataCommand::BrokerHeartbeat {
                    broker_id: self.config.broker_id,
                    timestamp_ms: hb_ts,
                },
                rem,
            )
            .await
            .is_ok()
        {
            return self.refresh_broker_lease_if_locally_applied(hb_ts);
        }
        false
    }
    /// Effective maximal ISR size for `acks=-1` / HW advancement: committed ISR union any
    /// in-flight ISR expansions on this partition leader (KIP-497).
    pub fn maximal_isr_len(&self, topic: &str, partition: i32, committed_isr: &[i32]) -> usize {
        let mut count = committed_isr.len();
        if let Some(pending) = self
            .pending_isr_additions
            .get(&(topic.to_string(), partition))
        {
            for fid in pending.iter() {
                if !committed_isr.contains(fid) {
                    count += 1;
                }
            }
        }
        count
    }

    fn register_log(&self, topic: String, partition: i32, log: PartitionLog) -> PartitionLog {
        let mut lookup = self.log_lookup.write();
        let key = (topic, partition);
        if let Some(existing) = self.logs.get(&key).map(|entry| entry.clone()) {
            if partition >= 0 {
                let idx = partition as usize;
                let slots = lookup.entry(key.0).or_default();
                if slots.len() <= idx {
                    slots.resize(idx + 1, None);
                }
                slots[idx] = Some(existing.clone());
            }
            return existing;
        }
        if partition >= 0 {
            let idx = partition as usize;
            let slots = lookup.entry(key.0.clone()).or_default();
            if slots.len() <= idx {
                slots.resize(idx + 1, None);
            }
            slots[idx] = Some(log.clone());
        }
        self.logs.insert(key, log.clone());
        self.log_lookup_epoch.fetch_add(1, Ordering::Release);
        log
    }

    fn unregister_log(&self, key: &(String, i32)) -> Option<PartitionLog> {
        let mut lookup = self.log_lookup.write();
        if key.1 >= 0 {
            let idx = key.1 as usize;
            if let Some(slots) = lookup.get_mut(&key.0) {
                if let Some(slot) = slots.get_mut(idx) {
                    *slot = None;
                }
                if slots.iter().all(Option::is_none) {
                    lookup.remove(&key.0);
                }
            }
        }
        let removed = self.logs.remove(key).map(|(_, log)| log);
        self.log_lookup_epoch.fetch_add(1, Ordering::Release);
        removed
    }

    /// Monotonic epoch incremented after every partition log registration or removal.
    /// Callers caching `PartitionLog` handles must load this epoch BEFORE calling `open_or_get_log`.
    #[inline]
    pub fn log_lookup_epoch(&self) -> u64 {
        self.log_lookup_epoch.load(Ordering::Acquire)
    }

    /// Open or fetch the local `PartitionLog` for `(topic, partition)`.
    pub fn open_or_get_log(&self, topic: &str, partition: i32) -> Result<PartitionLog> {
        if partition >= 0 {
            let lookup = self.log_lookup.read();
            if let Some(slots) = lookup.get(topic)
                && let Some(Some(existing)) = slots.get(partition as usize)
            {
                return Ok(existing.clone());
            }
        }
        let key = (topic.to_string(), partition);
        if let Some(existing) = self.logs.get(&key) {
            return Ok(existing.clone());
        }
        let log_cfg = self.effective_log_config(topic);
        let dir = partition_dir(&self.config.data_dir, topic, partition);
        let log = PartitionLog::open(dir, log_cfg)?;
        Ok(self.register_log(key.0, key.1, log))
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
        self.multi_broker
            .store(meta.brokers.len() > 1, Ordering::Release);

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

                let existing = self.logs.get(&key).map(|entry| entry.clone());
                let local_log = if let Some(existing) = existing {
                    existing.update_config(log_cfg.clone());
                    Some(existing)
                } else {
                    let dir = partition_dir(&self.config.data_dir, topic_name, pid);
                    match PartitionLog::open(dir, log_cfg.clone()) {
                        Ok(log) => {
                            let registered = self.register_log(topic_name.clone(), pid, log);
                            registered.update_config(log_cfg.clone());
                            Some(registered)
                        }
                        Err(e) => {
                            tracing::error!(
                                broker_id = my_id,
                                topic = %topic_name,
                                partition = pid,
                                "failed to open partition log: {e}"
                            );
                            None
                        }
                    }
                };

                if part.leader == my_id {
                    if let Some(mut pending) = self.pending_isr_additions.get_mut(&key) {
                        pending.retain(|id| !part.isr.contains(id) && part.replicas.contains(id));
                    }
                    let prev_leader_state = self
                        .local_leader_state
                        .lock()
                        .insert(key.clone(), (part.leader_epoch, part.isr.len()));
                    let newly_promoted =
                        !matches!(prev_leader_state, Some((ep, _)) if ep == part.leader_epoch);
                    let isr_changed = matches!(prev_leader_state, Some((_, prev_len)) if prev_len != part.isr.len());

                    // Advance HW to LEO on single-ISR ONLY when newly promoted to leader (making
                    // previously committed records visible immediately) OR when min.insync.replicas <= 1
                    // and no ISR expansion is currently in-flight.
                    if part.isr.len() == 1
                        && part.isr[0] == my_id
                        && self.maximal_isr_len(topic_name, pid, &part.isr) <= 1
                        && (newly_promoted || log_cfg.min_insync_replicas <= 1)
                        && let Some(ref log) = local_log
                    {
                        let leo = log.log_end_offset();
                        if log.high_watermark() < leo {
                            log.set_high_watermark(leo);
                        }
                    } else if isr_changed && let Some(ref log) = local_log {
                        // Wake in-flight acks=-1 producers immediately when ISR shrinks on a
                        // remote controller so they fail fast with NotEnoughReplicasAfterAppend.
                        log.notifier().notify_waiters();
                    }
                    // Seed grace-period progress entries for ISR followers so check_isr_shrink
                    // waits `replica_lag_time_max_ms` after leadership election/restart.
                    let now = now_epoch_ms();
                    let mut pmap = self.replica_progress.entry(key.clone()).or_default();
                    pmap.retain(|id, _| part.replicas.contains(id));
                    for &rid in &part.isr {
                        if rid != my_id {
                            pmap.entry(rid).or_insert(FollowerProgress {
                                log_end_offset: -1,
                                last_caught_up_ms: now,
                            });
                        }
                    }
                } else {
                    self.local_leader_state.lock().remove(&key);
                    self.pending_isr_additions.remove(&key);
                    // Wake any in-flight acks=-1 producers waiting on HW/ISR so they immediately
                    // observe leadership loss and return NOT_LEADER_OR_FOLLOWER.
                    if let Some(ref log) = local_log {
                        log.notifier().notify_waiters();
                    }
                    if part.leader >= 0
                        && let Some(leader_broker) = meta.brokers.get(&part.leader)
                    {
                        let addr = format!("{}:{}", leader_broker.host, leader_broker.port);
                        desired_followers.insert(key, (part.leader, part.leader_epoch, addr));
                    }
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
            if let Some(log) = self.unregister_log(&key) {
                let _ = log.delete();
            }
            self.replica_progress.remove(&key);
            self.pending_isr_additions.remove(&key);
            self.local_leader_state.lock().remove(&key);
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

    /// Record a follower's fetch offset on the partition leader, advancing HW, expanding ISR,
    /// and finalizing any ongoing two-phase partition reassignment once target replicas catch up.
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
                log_end_offset: -1,
                last_caught_up_ms: now,
            });
            entry.log_end_offset = fetch_offset;
            if fetch_offset >= leader_leo {
                entry.last_caught_up_ms = now;
            }
        }

        let (part_meta, follower_alive) = self.raft.with_metadata(|m| {
            let p = m
                .topics
                .get(topic)
                .and_then(|t| t.partitions.get(&partition))
                .cloned();
            let alive = m.brokers.get(&follower_id).is_some_and(|b| b.alive);
            (p, alive)
        });
        let Some(part) = part_meta else { return };
        if part.leader != self.config.broker_id {
            return;
        }

        // Compute new HW = min(LEO of all replicas in maximal ISR = committed ISR ∪ in-flight
        // ISR additions), only once every other replica has reported its LEO since leadership.
        let mut effective_isr: Vec<i32> = part.isr.clone();
        if let Some(pending) = self.pending_isr_additions.get(&key) {
            for &fid in pending.iter() {
                if !effective_isr.contains(&fid) {
                    effective_isr.push(fid);
                }
            }
        }
        let mut all_isr_reported = true;
        let mut min_isr_leo = leader_leo;
        if let Some(progress_map) = self.replica_progress.get(&key) {
            for &isr_id in &effective_isr {
                if isr_id == self.config.broker_id {
                    continue;
                }
                match progress_map.get(&isr_id) {
                    Some(p) if p.log_end_offset >= 0 => {
                        min_isr_leo = min_isr_leo.min(p.log_end_offset);
                    }
                    _ => {
                        all_isr_reported = false;
                        break;
                    }
                }
            }
        } else if effective_isr.len() > 1 {
            all_isr_reported = false;
        }

        let current_hw = if let Some(log) = self.logs.get(&key) {
            if all_isr_reported {
                log.set_high_watermark(min_isr_leo);
            }
            log.high_watermark()
        } else {
            0
        };

        // Expand ISR once this live follower has caught up to current HW and leader LEO
        // (fenced/offline brokers must renew their BrokerHeartbeat before rejoining ISR).
        let should_add_to_isr = follower_alive
            && part.replicas.contains(&follower_id)
            && !part.isr.contains(&follower_id)
            && fetch_offset >= current_hw
            && fetch_offset >= leader_leo;

        // Check if an ongoing two-phase reassignment can complete once this follower is in ISR.
        let has_reassignment =
            !part.adding_replicas.is_empty() || !part.removing_replicas.is_empty();
        let can_complete_reassignment = has_reassignment && {
            let target_replicas: Vec<i32> = part
                .replicas
                .iter()
                .copied()
                .filter(|r| !part.removing_replicas.contains(r))
                .collect();
            !target_replicas.is_empty()
                && target_replicas
                    .iter()
                    .all(|r| part.isr.contains(r) || (should_add_to_isr && *r == follower_id))
        };

        if should_add_to_isr || can_complete_reassignment {
            if should_add_to_isr {
                // Record synchronously BEFORE spawning Raft update so any concurrent acks=-1
                // Produce waits for this joining follower before acknowledging.
                self.pending_isr_additions
                    .entry(key)
                    .or_default()
                    .insert(follower_id);
            }
            let broker = Arc::clone(self);
            let t_name = topic.to_string();
            tokio::spawn(async move {
                broker
                    .apply_isr_or_reassignment_update(
                        &t_name,
                        partition,
                        if should_add_to_isr {
                            Some(follower_id)
                        } else {
                            None
                        },
                    )
                    .await;
            });
        }
    }

    async fn apply_isr_or_reassignment_update(
        self: &Arc<Self>,
        topic: &str,
        partition: i32,
        add_isr_replica: Option<i32>,
    ) {
        let _guard = self.partition_update_lock.lock().await;
        let (part_opt, add_replica_alive) = self.raft.with_metadata(|m| {
            let p = m
                .topics
                .get(topic)
                .and_then(|t| t.partitions.get(&partition))
                .cloned();
            let alive = add_isr_replica
                .map(|fid| m.brokers.get(&fid).is_some_and(|b| b.alive))
                .unwrap_or(true);
            (p, alive)
        });
        let Some(part) = part_opt else {
            if let Some(fid) = add_isr_replica
                && let Some(mut pending) = self
                    .pending_isr_additions
                    .get_mut(&(topic.to_string(), partition))
            {
                pending.remove(&fid);
            }
            return;
        };
        if add_isr_replica.is_some() && part.leader != self.config.broker_id {
            self.pending_isr_additions
                .remove(&(topic.to_string(), partition));
            return;
        }

        let mut new_isr = part.isr.clone();
        let mut new_offline = part.offline_replicas.clone();
        let mut changed = false;

        if let Some(fid) = add_isr_replica
            && add_replica_alive
            && part.replicas.contains(&fid)
            && !new_isr.contains(&fid)
        {
            new_isr.push(fid);
            new_offline.retain(|&id| id != fid);
            changed = true;
        }

        let mut new_leader = part.leader;
        let mut new_epoch = part.leader_epoch;
        let mut new_replicas = part.replicas.clone();
        let mut new_adding = part.adding_replicas.clone();
        let mut new_removing = part.removing_replicas.clone();

        if !part.adding_replicas.is_empty() || !part.removing_replicas.is_empty() {
            let target_replicas: Vec<i32> = part
                .replicas
                .iter()
                .copied()
                .filter(|r| !part.removing_replicas.contains(r))
                .collect();
            if !target_replicas.is_empty() && target_replicas.iter().all(|r| new_isr.contains(r)) {
                new_leader = if target_replicas.contains(&part.leader) {
                    part.leader
                } else {
                    target_replicas[0]
                };
                if new_leader != part.leader {
                    new_epoch = part.leader_epoch + 1;
                }
                new_replicas = target_replicas.clone();
                new_isr.retain(|r| target_replicas.contains(r));
                new_offline.retain(|r| target_replicas.contains(r));
                new_adding.clear();
                new_removing.clear();
                changed = true;
            }
        }

        if !changed {
            if let Some(fid) = add_isr_replica
                && let Some(mut pending) = self
                    .pending_isr_additions
                    .get_mut(&(topic.to_string(), partition))
            {
                pending.remove(&fid);
            }
            return;
        }

        let res = self
            .raft
            .apply(MetadataCommand::UpdatePartitionState {
                topic: topic.to_string(),
                partition,
                leader: new_leader,
                leader_epoch: new_epoch,
                replicas: new_replicas,
                isr: new_isr,
                offline_replicas: new_offline,
                adding_replicas: new_adding,
                removing_replicas: new_removing,
            })
            .await;
        if res.is_ok()
            && let Some(fid) = add_isr_replica
            && let Some(mut pending) = self
                .pending_isr_additions
                .get_mut(&(topic.to_string(), partition))
        {
            pending.remove(&fid);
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

    /// Append a transaction COMMIT/ABORT marker to a local partition log while fencing
    /// stale coordinator epochs consistently across local and remote marker paths.
    #[allow(clippy::too_many_arguments)]
    pub fn append_txn_marker_fenced(
        &self,
        log: &PartitionLog,
        leader_epoch: i32,
        producer_id: i64,
        producer_epoch: i16,
        committed: bool,
        coordinator_epoch: i32,
        is_single_isr: bool,
    ) -> std::result::Result<i64, ResponseError> {
        let stale_coordinator = log
            .describe_producers()
            .into_iter()
            .find(|p| p.producer_id == producer_id)
            .is_some_and(|p| p.coordinator_epoch >= 0 && coordinator_epoch < p.coordinator_epoch);
        if stale_coordinator {
            return Err(ResponseError::TransactionCoordinatorFenced);
        }
        log.append_control_batch(
            leader_epoch,
            producer_id,
            producer_epoch,
            committed,
            coordinator_epoch,
            is_single_isr,
        )
        .map_err(|e| e.to_kafka_error())
    }

    /// Execute an `EndTxnPlan` by writing COMMIT/ABORT control markers to every participating
    /// partition (locally or via inter-broker `WriteTxnMarkers` with leader-failover retries)
    /// and committing staged offsets.
    ///
    /// Fails closed (leaving the transaction in `PrepareCommit`/`PrepareAbort` for background
    /// recovery) if any partition marker write or offset commit fails.
    pub async fn execute_end_txn_plan(
        self: &Arc<Self>,
        plan: EndTxnPlan,
    ) -> std::result::Result<(), ResponseError> {
        {
            let mut active = self.in_flight_txn_recoveries.lock();
            if !active.insert(plan.transactional_id.clone()) {
                return Err(ResponseError::ConcurrentTransactions);
            }
        }
        let _guard = TxnRecoveryGuard {
            set: Arc::clone(self),
            tid: plan.transactional_id.clone(),
        };

        let my_id = self.config.broker_id;
        let mut remaining: HashSet<(String, i32)> = plan.partitions.iter().cloned().collect();

        for attempt in 0..10 {
            if remaining.is_empty() {
                break;
            }
            if !self.raft.is_leader() {
                return Err(ResponseError::NotCoordinator);
            }
            let meta = self.raft.metadata();
            let mut by_leader: HashMap<i32, Vec<(String, i32)>> = HashMap::new();
            for (topic, pid) in &remaining {
                if let Some(pmeta) = meta.topics.get(topic).and_then(|t| t.partitions.get(pid)) {
                    by_leader
                        .entry(pmeta.leader)
                        .or_default()
                        .push((topic.clone(), *pid));
                }
            }
            // Drop any partitions whose topic no longer exists.
            remaining.retain(|(t, p)| {
                meta.topics
                    .get(t)
                    .and_then(|tm| tm.partitions.get(p))
                    .is_some()
            });

            for (leader_id, parts) in by_leader {
                if leader_id == my_id {
                    if !self.has_broker_lease() {
                        continue;
                    }
                    for (topic, pid) in parts {
                        let (leader_epoch, is_single_isr) = meta
                            .topics
                            .get(&topic)
                            .and_then(|t| t.partitions.get(&pid))
                            .map(|p| (p.leader_epoch, p.isr.len() <= 1))
                            .unwrap_or((0, true));
                        if let Ok(log) = self.open_or_get_log(&topic, pid) {
                            match self.append_txn_marker_fenced(
                                &log,
                                leader_epoch,
                                plan.producer_id,
                                plan.producer_epoch,
                                plan.committed,
                                plan.coordinator_epoch,
                                is_single_isr,
                            ) {
                                Ok(_) => {
                                    remaining.remove(&(topic, pid));
                                }
                                Err(ResponseError::TransactionCoordinatorFenced) => {
                                    return Err(ResponseError::NotCoordinator);
                                }
                                Err(_) => {}
                            }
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
                    if let Ok(resp) = send_write_txn_markers(self, &addr, &req).await {
                        for mr in resp.markers {
                            for tr in mr.topics {
                                let tname = tr.name.as_str();
                                for pr in tr.partitions {
                                    if pr.error_code == 0 {
                                        remaining.remove(&(tname.to_string(), pr.partition_index));
                                    } else if pr.error_code
                                        == ResponseError::TransactionCoordinatorFenced.code()
                                    {
                                        return Err(ResponseError::NotCoordinator);
                                    }
                                }
                            }
                        }
                    }
                }
            }

            if !remaining.is_empty() && attempt + 1 < 10 {
                sleep(Duration::from_millis(250)).await;
            }
        }

        // Fail closed if any partition marker could not be durably written; keep the transaction
        // in PrepareCommit/PrepareAbort so background recovery retries once leaders recover.
        if !remaining.is_empty() {
            tracing::warn!(
                transactional_id = %plan.transactional_id,
                remaining = remaining.len(),
                "transaction marker writes incomplete; keeping Prepare state for retry"
            );
            return Err(ResponseError::CoordinatorNotAvailable);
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
                if !entries.is_empty()
                    && self
                        .raft
                        .apply_as_leader(
                            MetadataCommand::CommitOffsets {
                                group_id,
                                offsets: entries,
                            },
                            Duration::from_secs(5),
                        )
                        .await
                        .is_err()
                {
                    return Err(self.map_coordinator_persist_err());
                }
            }
        }

        self.txns
            .complete_end_txn(&plan.transactional_id, plan.committed);
        self.persist_transaction(&plan.transactional_id).await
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

    #[inline]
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

    /// Resolve the active Raft coordinator broker, or `None` during a brief leader election.
    pub fn active_coordinator_broker(&self) -> Option<BrokerRegistration> {
        let lid = self.raft.leader_id()? as i32;
        let meta = self.raft.metadata();
        meta.brokers.get(&lid).filter(|b| b.alive).cloned()
    }

    /// Ensure this broker is the active coordinator (Raft leader with an active quorum lease
    /// or confirmed linearizable ReadIndex) and has hydrated coordinator state for the current term.
    pub async fn check_is_coordinator(self: &Arc<Self>) -> std::result::Result<(), ResponseError> {
        let Some(lid) = self.raft.leader_id() else {
            return Err(ResponseError::CoordinatorNotAvailable);
        };
        if lid as i32 != self.config.broker_id {
            return Err(ResponseError::NotCoordinator);
        }
        if !self.raft.has_quorum_lease()
            && self
                .raft
                .ensure_linearizable(Duration::from_millis(500))
                .await
                .is_err()
        {
            *self.hydrated_coordinator_term.lock() = 0;
            return Err(ResponseError::NotCoordinator);
        }
        self.ensure_coordinator_hydrated().await?;
        Ok(())
    }

    #[inline]
    pub fn is_coordinator_hydrated(&self) -> bool {
        *self.hydrated_coordinator_term.lock() != 0
    }

    /// Hydrate classic groups, KIP-848 groups, and transaction state from Raft metadata
    /// whenever this broker starts up or takes over leadership in a new Raft term, using a
    /// linearizable read barrier before reading `ClusterMetadata`.
    pub async fn ensure_coordinator_hydrated(
        self: &Arc<Self>,
    ) -> std::result::Result<(), ResponseError> {
        if !self.raft.is_leader() {
            return Err(ResponseError::NotCoordinator);
        }
        let term = self.raft.current_term();
        if term == 0 {
            return Err(ResponseError::CoordinatorNotAvailable);
        }
        if *self.hydrated_coordinator_term.lock() == term {
            return Ok(());
        }
        // Confirm quorum leadership and wait until all prior committed log entries are applied
        // locally before hydrating in-memory coordinators for the new term.
        if self
            .raft
            .ensure_linearizable(Duration::from_secs(2))
            .await
            .is_err()
        {
            return Err(ResponseError::NotCoordinator);
        }
        let pending_txns = {
            let mut synced = self.hydrated_coordinator_term.lock();
            if *synced == term {
                return Ok(());
            }
            let meta = self.raft.metadata();
            let pending = self.hydrate_coordinators_from_metadata(&meta, term as i32);
            let dirty_until = self.rehydrate_until_log_index.load(Ordering::Acquire);
            if dirty_until == 0 || self.raft.last_applied_index() >= dirty_until {
                self.rehydrate_until_log_index.store(0, Ordering::Release);
                *synced = term;
            }
            pending
        };
        for plan in pending_txns {
            let st = Arc::clone(self);
            tokio::spawn(async move {
                let _ = st.execute_end_txn_plan(plan).await;
            });
        }
        Ok(())
    }

    fn hydrate_coordinators_from_metadata(
        &self,
        meta: &ClusterMetadata,
        term_epoch: i32,
    ) -> Vec<EndTxnPlan> {
        let classic_snaps: Vec<ClassicGroupStateSnapshot> = meta
            .classic_groups
            .values()
            .map(|r| ClassicGroupStateSnapshot {
                group_id: r.group_id.clone(),
                protocol_type: r.protocol_type.clone(),
                protocol_name: r.protocol_name.clone(),
                generation_id: r.generation_id,
                leader: r.leader.clone(),
                state: GroupState::from_kafka_str(&r.state),
                members: r
                    .members
                    .iter()
                    .map(|m| ClassicGroupMemberStateSnapshot {
                        member_id: m.member_id.clone(),
                        group_instance_id: m.group_instance_id.clone(),
                        client_id: m.client_id.clone(),
                        client_host: m.client_host.clone(),
                        session_timeout_ms: m.session_timeout_ms,
                        rebalance_timeout_ms: m.rebalance_timeout_ms,
                        protocols: m.protocols.clone(),
                        assignment: m.assignment.clone(),
                    })
                    .collect(),
                static_members: r.static_members.clone(),
            })
            .collect();
        self.groups.replace_all(classic_snaps);

        let kip848_snaps: Vec<Kip848GroupStateSnapshot> = meta
            .kip848_groups
            .values()
            .map(|r| Kip848GroupStateSnapshot {
                group_id: r.group_id.clone(),
                group_epoch: r.group_epoch,
                assignment_epoch: r.assignment_epoch,
                assignor_name: r.assignor_name.clone(),
                members: r
                    .members
                    .iter()
                    .map(|m| Kip848MemberStateSnapshot {
                        member_id: m.member_id.clone(),
                        instance_id: m.instance_id.clone(),
                        rack_id: m.rack_id.clone(),
                        member_epoch: m.member_epoch,
                        client_id: m.client_id.clone(),
                        client_host: m.client_host.clone(),
                        rebalance_timeout_ms: m.rebalance_timeout_ms,
                        subscribed_topics: m.subscribed_topics.clone(),
                        current_assignment: m.current_assignment.clone(),
                        target_assignment: m.target_assignment.clone(),
                    })
                    .collect(),
                static_members: r.static_members.clone(),
            })
            .collect();
        self.kip848.replace_all(kip848_snaps);

        let txn_metas: Vec<TransactionMetadata> = meta
            .transactions
            .values()
            .map(|r| {
                let mut staged_offsets: BTreeMap<String, BTreeMap<(String, i32), StagedTxnOffset>> =
                    BTreeMap::new();
                for (gid, topic, pid, offset, leader_epoch, metadata) in &r.staged_offsets {
                    staged_offsets.entry(gid.clone()).or_default().insert(
                        (topic.clone(), *pid),
                        StagedTxnOffset {
                            offset: *offset,
                            leader_epoch: *leader_epoch,
                            metadata: metadata.clone(),
                        },
                    );
                }
                TransactionMetadata {
                    transactional_id: r.transactional_id.clone(),
                    producer_id: r.producer_id,
                    producer_epoch: r.producer_epoch,
                    coordinator_epoch: r.coordinator_epoch,
                    txn_timeout_ms: r.txn_timeout_ms,
                    state: TxnState::from_kafka_str(&r.state),
                    partitions: r.partitions.iter().cloned().collect(),
                    groups: r.groups.iter().cloned().collect(),
                    staged_offsets,
                    txn_start_timestamp_ms: r.txn_start_timestamp_ms,
                    last_update_ms: r.last_update_ms,
                }
            })
            .collect();
        self.txns.replace_all_with_epoch(txn_metas, term_epoch)
    }

    pub(crate) fn map_coordinator_persist_err(&self) -> ResponseError {
        *self.hydrated_coordinator_term.lock() = 0;
        self.rehydrate_until_log_index
            .fetch_max(self.raft.last_log_index(), Ordering::AcqRel);
        if self.raft.has_quorum_lease() {
            ResponseError::CoordinatorNotAvailable
        } else {
            ResponseError::NotCoordinator
        }
    }

    pub async fn delete_group_in_raft(
        &self,
        group_id: &str,
    ) -> std::result::Result<(), ResponseError> {
        let timeout = Duration::from_secs(5);
        let cmds = [
            MetadataCommand::DeleteClassicGroup {
                group_id: group_id.to_string(),
            },
            MetadataCommand::DeleteKip848Group {
                group_id: group_id.to_string(),
            },
            MetadataCommand::DeleteGroupOffsets {
                group_id: group_id.to_string(),
                partitions: None,
            },
        ];
        for cmd in cmds {
            if self.raft.apply_as_leader(cmd, timeout).await.is_err() {
                return Err(self.map_coordinator_persist_err());
            }
        }
        Ok(())
    }

    pub async fn persist_classic_group(
        &self,
        group_id: &str,
    ) -> std::result::Result<(), ResponseError> {
        let cmd = if let Some(snap) = self.groups.snapshot_group(group_id) {
            let rec = ClassicGroupRecord {
                group_id: snap.group_id,
                protocol_type: snap.protocol_type,
                protocol_name: snap.protocol_name,
                generation_id: snap.generation_id,
                leader: snap.leader,
                state: snap.state.as_kafka_str().to_string(),
                members: snap
                    .members
                    .into_iter()
                    .map(|m| ClassicGroupMemberRecord {
                        member_id: m.member_id,
                        group_instance_id: m.group_instance_id,
                        client_id: m.client_id,
                        client_host: m.client_host,
                        session_timeout_ms: m.session_timeout_ms,
                        rebalance_timeout_ms: m.rebalance_timeout_ms,
                        protocols: m.protocols,
                        assignment: m.assignment,
                    })
                    .collect(),
                static_members: snap.static_members,
            };
            MetadataCommand::UpsertClassicGroup(rec)
        } else {
            MetadataCommand::DeleteClassicGroup {
                group_id: group_id.to_string(),
            }
        };
        self.raft
            .apply_as_leader(cmd, Duration::from_secs(5))
            .await
            .map(|_| ())
            .map_err(|_| self.map_coordinator_persist_err())
    }

    pub async fn persist_kip848_group(
        &self,
        group_id: &str,
    ) -> std::result::Result<(), ResponseError> {
        let cmd = if let Some(snap) = self.kip848.snapshot_group(group_id) {
            let rec = Kip848GroupRecord {
                group_id: snap.group_id,
                group_epoch: snap.group_epoch,
                assignment_epoch: snap.assignment_epoch,
                assignor_name: snap.assignor_name,
                members: snap
                    .members
                    .into_iter()
                    .map(|m| Kip848MemberRecord {
                        member_id: m.member_id,
                        instance_id: m.instance_id,
                        rack_id: m.rack_id,
                        member_epoch: m.member_epoch,
                        client_id: m.client_id,
                        client_host: m.client_host,
                        rebalance_timeout_ms: m.rebalance_timeout_ms,
                        subscribed_topics: m.subscribed_topics,
                        current_assignment: m.current_assignment,
                        target_assignment: m.target_assignment,
                    })
                    .collect(),
                static_members: snap.static_members,
            };
            MetadataCommand::UpsertKip848Group(rec)
        } else {
            MetadataCommand::DeleteKip848Group {
                group_id: group_id.to_string(),
            }
        };
        self.raft
            .apply_as_leader(cmd, Duration::from_secs(5))
            .await
            .map(|_| ())
            .map_err(|_| self.map_coordinator_persist_err())
    }

    pub async fn persist_transaction(
        &self,
        transactional_id: &str,
    ) -> std::result::Result<(), ResponseError> {
        if let Some(txn) = self.txns.snapshot_transaction(transactional_id) {
            let mut staged = Vec::new();
            for (gid, tp_map) in txn.staged_offsets {
                for ((topic, pid), off) in tp_map {
                    staged.push((
                        gid.clone(),
                        topic,
                        pid,
                        off.offset,
                        off.leader_epoch,
                        off.metadata,
                    ));
                }
            }
            let rec = TransactionRecord {
                transactional_id: txn.transactional_id,
                producer_id: txn.producer_id,
                producer_epoch: txn.producer_epoch,
                coordinator_epoch: txn.coordinator_epoch,
                txn_timeout_ms: txn.txn_timeout_ms,
                state: txn.state.as_kafka_str().to_string(),
                partitions: txn.partitions.into_iter().collect(),
                groups: txn.groups.into_iter().collect(),
                staged_offsets: staged,
                txn_start_timestamp_ms: txn.txn_start_timestamp_ms,
                last_update_ms: txn.last_update_ms,
            };
            match self
                .raft
                .apply_as_leader(
                    MetadataCommand::UpsertTransaction(rec),
                    Duration::from_secs(5),
                )
                .await
            {
                Ok(MetadataResponse::StaleEpoch { .. }) | Err(_) => {
                    Err(self.map_coordinator_persist_err())
                }
                Ok(_) => Ok(()),
            }
        } else {
            Ok(())
        }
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

    pub fn metadata_snapshot(&self) -> Arc<ClusterMetadata> {
        self.raft.metadata_arc()
    }

    #[inline]
    pub fn metadata_epoch(&self) -> u64 {
        self.raft.metadata_epoch()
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

        let (tls_acceptor, tls_connector) = if config.security_protocol.uses_tls() {
            let tls_cfg = config
                .tls
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("TLS protocol configured without [tls] cert/key"))?;
            (
                Some(build_tls_acceptor(tls_cfg)?),
                Some(build_tls_connector(tls_cfg)?),
            )
        } else {
            (None, None)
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
            log_lookup: RwLock::new(HashMap::new()),
            log_lookup_epoch: AtomicU64::new(1),
            groups,
            kip848,
            txns,
            authorizer,
            quotas: QuotaManager::new(),
            fetch_sessions: FetchSessionCache::default(),
            metrics: metrics.clone(),
            tls_connector,
            replica_progress: DashMap::new(),
            pending_isr_additions: DashMap::new(),
            fetchers: Mutex::new(HashMap::new()),
            hydrated_coordinator_term: Mutex::new(0),
            rehydrate_until_log_index: AtomicU64::new(0),
            partition_update_lock: tokio::sync::Mutex::new(()),
            lease_expires_at_ms: AtomicI64::new(0),
            lease_renew_notify: tokio::sync::Notify::new(),
            multi_broker: AtomicBool::new(false),
            local_leader_state: Mutex::new(HashMap::new()),
            raft_leader_since_ms: AtomicI64::new(0),
            raft_leader_observed_term: AtomicU64::new(0),
            in_flight_txn_recoveries: Mutex::new(HashSet::new()),
        });

        // Register this broker in Raft cluster metadata.
        let reg_ts = now_epoch_ms();
        let reg = BrokerRegistration {
            broker_id: config.broker_id,
            host: advertised_host,
            port: advertised_port,
            rack: config.rack.clone(),
            raft_addr: state.raft.raft_addr().to_string(),
            epoch: reg_ts,
            alive: true,
            last_heartbeat_ms: reg_ts,
        };
        state
            .raft
            .apply(MetadataCommand::RegisterBroker(reg))
            .await
            .context("register broker in raft metadata")?;
        state.refresh_broker_lease_if_locally_applied(reg_ts);
        // If initial cluster join/registration consumed a meaningful fraction of the lease
        // window, commit a fresh BrokerHeartbeat before opening client traffic so the broker
        // starts with a full controller-backed write lease.
        if now_epoch_ms().saturating_sub(reg_ts) > state.broker_lease_window_ms() / 4 {
            let hb_ts = now_epoch_ms();
            if state
                .raft
                .apply_with_timeout(
                    MetadataCommand::BrokerHeartbeat {
                        broker_id: config.broker_id,
                        timestamp_ms: hb_ts,
                    },
                    Duration::from_secs(5),
                )
                .await
                .is_ok()
            {
                state.refresh_broker_lease_if_locally_applied(hb_ts);
            }
        }

        let _ = state.ensure_coordinator_hydrated().await;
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
                            if !st.raft.is_leader() {
                                *st.hydrated_coordinator_term.lock() = 0;
                                st.rehydrate_until_log_index.store(0, Ordering::Release);
                            }
                            // Bound the local write lease strictly by this broker's own
                            // controller-committed `last_heartbeat_ms` (never wall clock on
                            // unrelated Raft entries), and revoke immediately if marked down.
                            let my_id = st.config.broker_id;
                            match st.raft.with_metadata(|m| {
                                m.brokers
                                    .get(&my_id)
                                    .map(|b| (b.alive, b.last_heartbeat_ms))
                            }) {
                                Some((true, hb_ts)) => {
                                    st.refresh_broker_lease(hb_ts);
                                    if !st.has_broker_lease() {
                                        st.lease_renew_notify.notify_one();
                                    }
                                }
                                Some((false, _)) => {
                                    st.invalidate_broker_lease();
                                }
                                None => {}
                            }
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
                let max_hb_for_lease = (st.broker_lease_window_ms() / 4).max(100) as u64;
                let hb_interval = Duration::from_millis(
                    st.config
                        .broker_heartbeat_interval_ms
                        .min(max_hb_for_lease)
                        .max(100),
                );
                let ret_ticks = (st.config.log_retention_check_interval_ms
                    / hb_interval.as_millis() as u64)
                    .max(1);

                let mut next_wait = if st.has_broker_lease() {
                    hb_interval
                } else {
                    Duration::ZERO
                };
                loop {
                    tokio::select! {
                        _ = sd.changed() => if *sd.borrow() { break; },
                        _ = st.lease_renew_notify.notified() => {}
                        _ = sleep(next_wait) => {}
                    }
                    tick += 1;
                    let now = now_epoch_ms();

                    // 1. Send broker liveness heartbeat to Raft metadata with bounded timeout
                    // so a network partition cannot stall the maintenance loop for 15s.
                    let hb_started = tokio::time::Instant::now();
                    let hb_timeout = Duration::from_millis(
                        (st.config.broker_session_timeout_ms / 2).clamp(400, 2_000),
                    );
                    if st
                        .raft
                        .apply_with_timeout(
                            MetadataCommand::BrokerHeartbeat {
                                broker_id: st.config.broker_id,
                                timestamp_ms: now,
                            },
                            hb_timeout,
                        )
                        .await
                        .is_ok()
                        && st.refresh_broker_lease_if_locally_applied(now)
                    {
                        next_wait = hb_interval
                            .saturating_sub(hb_started.elapsed())
                            .max(Duration::from_millis(50));
                    } else {
                        next_wait = hb_interval.min(Duration::from_millis(50));
                    }

                    // 2. Expire classic & KIP-848 consumer group sessions and expired/pending
                    // transactions (only on the active Raft leader / coordinator with quorum lease).
                    if st.raft.is_leader() {
                        let cur_term = st.raft.current_term();
                        if cur_term != st.raft_leader_observed_term.load(Ordering::Acquire) {
                            st.raft_leader_observed_term
                                .store(cur_term, Ordering::Release);
                            st.raft_leader_since_ms.store(now, Ordering::Release);
                        }
                        if st.ensure_coordinator_hydrated().await.is_ok() {
                            let expired_classic = st.groups.expire_sessions();
                            for gid in expired_classic {
                                let _ = st.persist_classic_group(&gid).await;
                            }
                            let tp_map = st.topic_partitions_map();
                            let expired_kip848 = st.kip848.expire_sessions(&tp_map);
                            for gid in expired_kip848 {
                                let _ = st.persist_kip848_group(&gid).await;
                            }
                            for expired_plan in st.txns.collect_expired_transactions() {
                                if st
                                    .persist_transaction(&expired_plan.transactional_id)
                                    .await
                                    .is_ok()
                                {
                                    let st_bg = Arc::clone(&st);
                                    tokio::spawn(async move {
                                        let _ = st_bg.execute_end_txn_plan(expired_plan).await;
                                    });
                                }
                            }
                            // Retry any transactions still in PrepareCommit / PrepareAbort
                            // whose marker writes previously failed due to unreachable leaders.
                            for pending_plan in st.txns.collect_pending_end_txns() {
                                let already_running = st
                                    .in_flight_txn_recoveries
                                    .lock()
                                    .contains(&pending_plan.transactional_id);
                                if !already_running {
                                    let st_bg = Arc::clone(&st);
                                    tokio::spawn(async move {
                                        let _ = st_bg.execute_end_txn_plan(pending_plan).await;
                                    });
                                }
                            }
                        }
                    } else {
                        *st.hydrated_coordinator_term.lock() = 0;
                        st.raft_leader_observed_term.store(0, Ordering::Release);
                    }

                    // 3. Leader-only ISR shrink check for lagging followers.
                    check_isr_shrink(&st, now).await;

                    // 4. Controller-only broker failure detection, leader failover, and reassignment completion.
                    if st.raft.is_leader() {
                        check_broker_failover(&st, now).await;
                        check_reassignment_completion(&st).await;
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
        // Controlled shutdown: hand off partitions led by this broker to another live ISR
        // replica and mark broker down cleanly if cluster is still reachable.
        let my_id = self.state.config.broker_id;
        let meta = self.state.raft.metadata();
        for (topic_name, topic) in &meta.topics {
            for (&pid, part) in &topic.partitions {
                if part.leader != my_id {
                    continue;
                }
                let next_isr: Vec<i32> = part
                    .isr
                    .iter()
                    .copied()
                    .filter(|&id| {
                        id != my_id && meta.brokers.get(&id).map(|b| b.alive).unwrap_or(false)
                    })
                    .collect();
                if let Some(&new_leader) = next_isr.first() {
                    let mut offline = part.offline_replicas.clone();
                    if !offline.contains(&my_id) {
                        offline.push(my_id);
                    }
                    let _ = tokio::time::timeout(
                        Duration::from_millis(500),
                        self.state
                            .raft
                            .apply(MetadataCommand::UpdatePartitionState {
                                topic: topic_name.clone(),
                                partition: pid,
                                leader: new_leader,
                                leader_epoch: part.leader_epoch + 1,
                                replicas: part.replicas.clone(),
                                isr: next_isr,
                                offline_replicas: offline,
                                adding_replicas: part.adding_replicas.clone(),
                                removing_replicas: part.removing_replicas.clone(),
                            }),
                    )
                    .await;
                }
            }
        }
        let _ = tokio::time::timeout(
            Duration::from_secs(1),
            self.state
                .raft
                .apply(MetadataCommand::MarkBrokerDown { broker_id: my_id }),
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
    let _guard = st.partition_update_lock.lock().await;
    let lag_max = st.config.replica_lag_time_max_ms as i64;
    let meta = st.raft.metadata();
    let my_id = st.config.broker_id;

    for (topic_name, topic) in &meta.topics {
        for (&pid, part) in &topic.partitions {
            if part.leader != my_id {
                continue;
            }
            let key = (topic_name.clone(), pid);
            let Some(log) = st.logs.get(&key) else {
                continue;
            };
            let leo = log.log_end_offset();
            if let Some(mut pending) = st.pending_isr_additions.get_mut(&key) {
                let before = pending.len();
                pending.retain(|&rid| {
                    !part.isr.contains(&rid)
                        && meta.brokers.get(&rid).is_some_and(|b| b.alive)
                        && st
                            .replica_progress
                            .get(&key)
                            .and_then(|m| m.get(&rid).cloned())
                            .is_some_and(|p| {
                                p.log_end_offset >= leo || now_ms - p.last_caught_up_ms <= lag_max
                            })
                });
                if pending.len() != before {
                    log.notifier().notify_waiters();
                }
            }
            if part.isr.len() <= 1 {
                continue;
            }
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
                    .apply_with_timeout(
                        MetadataCommand::UpdatePartitionState {
                            topic: topic_name.clone(),
                            partition: pid,
                            leader: part.leader,
                            leader_epoch: part.leader_epoch,
                            replicas: part.replicas.clone(),
                            isr: new_isr,
                            offline_replicas: part.offline_replicas.clone(),
                            adding_replicas: part.adding_replicas.clone(),
                            removing_replicas: part.removing_replicas.clone(),
                        },
                        Duration::from_secs(3),
                    )
                    .await;
                // Wake any in-flight acks=-1 producers waiting on HW/ISR.
                log.notifier().notify_waiters();
            }
        }
    }
}

async fn check_broker_failover(st: &Arc<BrokerState>, now_ms: i64) {
    let _guard = st.partition_update_lock.lock().await;
    let timeout_ms = st.config.broker_session_timeout_ms as i64;
    let leader_since = st.raft_leader_since_ms.load(Ordering::Acquire);
    let failover_grace_elapsed =
        leader_since == 0 || now_ms.saturating_sub(leader_since) >= timeout_ms;
    let meta = st.raft.metadata();

    let mut dead_brokers = HashSet::new();
    for (&bid, b) in &meta.brokers {
        if bid == st.config.broker_id {
            continue;
        }
        let timed_out =
            failover_grace_elapsed && now_ms.saturating_sub(b.last_heartbeat_ms) > timeout_ms;
        if !b.alive || timed_out {
            dead_brokers.insert(bid);
            if b.alive
                && st
                    .raft
                    .apply_as_leader(
                        MetadataCommand::MarkBrokerDown { broker_id: bid },
                        Duration::from_secs(3),
                    )
                    .await
                    .is_err()
            {
                return;
            }
        }
    }

    let my_id = st.config.broker_id;
    let is_broker_alive = |id: i32| -> bool {
        if id == my_id {
            return true;
        }
        !dead_brokers.contains(&id) && meta.brokers.get(&id).is_some_and(|b| b.alive)
    };

    for (topic_name, topic) in &meta.topics {
        let unclean = st
            .config
            .default_log_config
            .apply_overrides(&topic.configs)
            .map(|c| c.unclean_leader_election_enable)
            .unwrap_or(false);

        for (&pid, part) in &topic.partitions {
            let offline: Vec<i32> = part
                .replicas
                .iter()
                .copied()
                .filter(|&id| !is_broker_alive(id))
                .collect();
            let live_isr: Vec<i32> = part
                .isr
                .iter()
                .copied()
                .filter(|&id| is_broker_alive(id))
                .collect();

            if part.leader < 0 || !is_broker_alive(part.leader) {
                let new_leader = live_isr.first().copied().or_else(|| {
                    if unclean {
                        part.replicas
                            .iter()
                            .copied()
                            .find(|&id| is_broker_alive(id))
                    } else {
                        None
                    }
                });

                match new_leader {
                    Some(chosen_leader) => {
                        let effective_isr = if live_isr.is_empty() {
                            vec![chosen_leader]
                        } else {
                            live_isr
                        };
                        tracing::warn!(
                            topic = %topic_name,
                            partition = pid,
                            old_leader = part.leader,
                            new_leader = chosen_leader,
                            new_epoch = part.leader_epoch + 1,
                            "controller electing partition leader"
                        );
                        if st
                            .raft
                            .apply_as_leader(
                                MetadataCommand::UpdatePartitionState {
                                    topic: topic_name.clone(),
                                    partition: pid,
                                    leader: chosen_leader,
                                    leader_epoch: part.leader_epoch + 1,
                                    replicas: part.replicas.clone(),
                                    isr: effective_isr,
                                    offline_replicas: offline,
                                    adding_replicas: part.adding_replicas.clone(),
                                    removing_replicas: part.removing_replicas.clone(),
                                },
                                Duration::from_secs(3),
                            )
                            .await
                            .is_err()
                            && !st.raft.is_leader()
                        {
                            return;
                        }
                        if let Some(log) = st.logs.get(&(topic_name.clone(), pid)) {
                            log.notifier().notify_waiters();
                        }
                    }
                    None => {
                        // Preserve last-known ISR when no eligible live replica remains so the
                        // partition can cleanly elect a leader once one of those replicas returns.
                        if part.leader != -1 || offline != part.offline_replicas {
                            let next_epoch = if part.leader != -1 {
                                part.leader_epoch + 1
                            } else {
                                part.leader_epoch
                            };
                            tracing::warn!(
                                topic = %topic_name,
                                partition = pid,
                                old_leader = part.leader,
                                preserved_isr = ?part.isr,
                                offline = ?offline,
                                "controller marking partition offline with preserved ISR"
                            );
                            if st
                                .raft
                                .apply_as_leader(
                                    MetadataCommand::UpdatePartitionState {
                                        topic: topic_name.clone(),
                                        partition: pid,
                                        leader: -1,
                                        leader_epoch: next_epoch,
                                        replicas: part.replicas.clone(),
                                        isr: part.isr.clone(),
                                        offline_replicas: offline,
                                        adding_replicas: part.adding_replicas.clone(),
                                        removing_replicas: part.removing_replicas.clone(),
                                    },
                                    Duration::from_secs(3),
                                )
                                .await
                                .is_err()
                                && !st.raft.is_leader()
                            {
                                return;
                            }
                            if let Some(log) = st.logs.get(&(topic_name.clone(), pid)) {
                                log.notifier().notify_waiters();
                            }
                        }
                    }
                }
            } else if (!live_isr.is_empty() && live_isr != part.isr)
                || offline != part.offline_replicas
            {
                // Live leader with changed follower liveness (even on an idle partition):
                // shrink dead followers out of ISR and keep offline_replicas accurate.
                let effective_isr = if live_isr.is_empty() {
                    part.isr.clone()
                } else {
                    live_isr
                };
                tracing::warn!(
                    topic = %topic_name,
                    partition = pid,
                    leader = part.leader,
                    new_isr = ?effective_isr,
                    offline = ?offline,
                    "controller updating partition ISR/offline replicas"
                );
                if st
                    .raft
                    .apply_as_leader(
                        MetadataCommand::UpdatePartitionState {
                            topic: topic_name.clone(),
                            partition: pid,
                            leader: part.leader,
                            leader_epoch: part.leader_epoch,
                            replicas: part.replicas.clone(),
                            isr: effective_isr,
                            offline_replicas: offline,
                            adding_replicas: part.adding_replicas.clone(),
                            removing_replicas: part.removing_replicas.clone(),
                        },
                        Duration::from_secs(3),
                    )
                    .await
                    .is_err()
                    && !st.raft.is_leader()
                {
                    return;
                }
                if let Some(log) = st.logs.get(&(topic_name.clone(), pid)) {
                    log.notifier().notify_waiters();
                }
            }
        }
    }
}

async fn check_reassignment_completion(st: &Arc<BrokerState>) {
    let meta = st.raft.metadata();
    for (topic_name, topic) in &meta.topics {
        for (&pid, part) in &topic.partitions {
            if part.adding_replicas.is_empty() && part.removing_replicas.is_empty() {
                continue;
            }
            let target_replicas: Vec<i32> = part
                .replicas
                .iter()
                .copied()
                .filter(|r| !part.removing_replicas.contains(r))
                .collect();
            if !target_replicas.is_empty() && target_replicas.iter().all(|r| part.isr.contains(r)) {
                st.apply_isr_or_reassignment_update(topic_name, pid, None)
                    .await;
            }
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

#[cfg(test)]
mod tests {
    use super::*;
    use jocko_storage::encode_simple_batch;
    use kafka_protocol::records::Compression;
    use tempfile::TempDir;

    #[tokio::test]
    async fn log_lookup_and_logs_stay_consistent_under_concurrent_register_and_unregister() {
        let tmp = TempDir::new().unwrap();
        let cfg = BrokerConfig {
            broker_addr: "127.0.0.1:0".to_string(),
            raft_addr: "127.0.0.1:0".to_string(),
            metrics_addr: None,
            data_dir: tmp.path().to_path_buf(),
            ..BrokerConfig::default()
        };
        let broker = Broker::start(cfg).await.unwrap();
        let state = Arc::clone(&broker.state);

        // Hammer concurrent open_or_get_log and unregister_log across multiple threads.
        let threads: Vec<_> = (0..4)
            .map(|tid| {
                let st = Arc::clone(&state);
                std::thread::spawn(move || {
                    for iter in 0..200 {
                        let part = (iter + tid) % 4;
                        let topic = "race-topic";
                        if tid % 2 == 0 {
                            let _ = st.open_or_get_log(topic, part);
                        } else {
                            let key = (topic.to_string(), part);
                            let _ = st.unregister_log(&key);
                        }
                    }
                })
            })
            .collect();
        for handle in threads {
            handle.join().unwrap();
        }

        // Assert log_lookup and logs never diverge.
        {
            let lookup = state.log_lookup.read();
            for part in 0..4 {
                let key = ("race-topic".to_string(), part);
                let in_logs = state.logs.contains_key(&key);
                let in_lookup = lookup
                    .get("race-topic")
                    .and_then(|slots| slots.get(part as usize))
                    .and_then(Option::as_ref)
                    .is_some();
                assert_eq!(
                    in_lookup, in_logs,
                    "log_lookup and logs diverged for partition {part}"
                );
            }
        }

        // Delete an existing log, recreate the same topic/partition, and confirm open_or_get_log
        // returns a fresh log rather than a stale deleted handle.
        let epoch_before = state.log_lookup_epoch();
        let log = state.open_or_get_log("recreate-topic", 0).unwrap();
        let batch =
            encode_simple_batch(&[(Some(b"k"), Some(b"v"))], 1000, Compression::None).unwrap();
        log.append_client_batches(&batch, 1, true).unwrap();
        assert_eq!(log.log_end_offset(), 1);

        let key = ("recreate-topic".to_string(), 0);
        let removed = state
            .unregister_log(&key)
            .expect("log should be registered");
        assert!(state.log_lookup_epoch() > epoch_before);
        removed.delete().unwrap();

        assert!(
            state
                .log_lookup
                .read()
                .get("recreate-topic")
                .and_then(|slots| slots.first())
                .and_then(Option::as_ref)
                .is_none()
        );
        assert!(!state.logs.contains_key(&key));

        let fresh = state.open_or_get_log("recreate-topic", 0).unwrap();
        assert_eq!(fresh.log_end_offset(), 0);

        broker.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn broker_write_lease_bounded_by_heartbeat_timestamp_and_revoked_on_invalidate() {
        let d1 = TempDir::new().unwrap();
        let d2 = TempDir::new().unwrap();
        let b1 = Broker::start(BrokerConfig {
            broker_id: 1,
            broker_addr: "127.0.0.1:0".into(),
            raft_addr: "127.0.0.1:0".into(),
            metrics_addr: None,
            data_dir: d1.path().to_path_buf(),
            bootstrap: true,
            broker_session_timeout_ms: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
        let b2 = Broker::start(BrokerConfig {
            broker_id: 2,
            broker_addr: "127.0.0.1:0".into(),
            raft_addr: "127.0.0.1:0".into(),
            metrics_addr: None,
            data_dir: d2.path().to_path_buf(),
            bootstrap: false,
            join_addrs: vec![b1.raft_addr().to_string()],
            broker_session_timeout_ms: 1_000,
            ..Default::default()
        })
        .await
        .unwrap();
        let state = Arc::clone(&b2.state);
        // Stop b2 so no background heartbeat task races while testing pure lease transitions.
        b2.shutdown().await.unwrap();
        b1.shutdown().await.unwrap();

        assert!(state.multi_broker.load(Ordering::Acquire));
        assert!(!state.raft.has_quorum_lease());
        state.invalidate_broker_lease();
        assert!(!state.has_broker_lease());

        // Stale heartbeat timestamps must never extend the lease into the future.
        let stale_ts = now_epoch_ms() - 60_000;
        state.refresh_broker_lease(stale_ts);
        assert!(
            state.lease_expires_at_ms.load(Ordering::Acquire) < now_epoch_ms(),
            "stale last_heartbeat_ms must never extend lease_expires_at_ms past now"
        );
        assert!(!state.has_broker_lease());

        // A fresh heartbeat timestamp sets lease strictly below session_timeout_ms.
        let now = now_epoch_ms();
        state.refresh_broker_lease(now);
        let exp = state.lease_expires_at_ms.load(Ordering::Acquire);
        assert!(exp > now);
        assert!(
            exp < now + state.config.broker_session_timeout_ms as i64,
            "lease must expire strictly before controller session timeout"
        );
        assert!(state.has_broker_lease());

        // Re-applying the same or older heartbeat timestamp (e.g. from unrelated Raft metadata
        // entries) must never push lease_expires_at_ms forward.
        state.refresh_broker_lease(now);
        state.refresh_broker_lease(now - 500);
        assert_eq!(state.lease_expires_at_ms.load(Ordering::Acquire), exp);

        // Revoking the lease (e.g. MarkBrokerDown) immediately clears it.
        state.invalidate_broker_lease();
        assert_eq!(state.lease_expires_at_ms.load(Ordering::Acquire), 0);
        assert!(!state.has_broker_lease());

        // Local-apply guard: when the local Raft state machine has NOT applied `hb_ts`
        // (e.g. ForwardOk arrived while leader->follower AppendEntries was asymmetrically
        // blocked or broker was marked down), refresh_broker_lease_if_locally_applied must
        // refuse to extend the write lease.
        assert!(
            !state.refresh_broker_lease_if_locally_applied(now + 60_000),
            "lease must never extend before local SM applies hb_ts"
        );
        assert_eq!(state.lease_expires_at_ms.load(Ordering::Acquire), 0);
        assert!(!state.has_broker_lease());
    }
}
