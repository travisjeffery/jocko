use bytes::Bytes;
use kafka_protocol::error::ResponseError;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use tokio::sync::oneshot;
use tokio::time::{Duration, Instant};
use uuid::Uuid;

/// Classic consumer group lifecycle states (exact Apache Kafka names).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GroupState {
    Empty,
    PreparingRebalance,
    CompletingRebalance,
    Stable,
    Dead,
}

impl GroupState {
    pub fn as_kafka_str(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::PreparingRebalance => "PreparingRebalance",
            Self::CompletingRebalance => "CompletingRebalance",
            Self::Stable => "Stable",
            Self::Dead => "Dead",
        }
    }

    pub fn from_kafka_str(s: &str) -> Self {
        match s {
            "PreparingRebalance" => Self::PreparingRebalance,
            "CompletingRebalance" => Self::CompletingRebalance,
            "Stable" => Self::Stable,
            "Dead" => Self::Dead,
            _ => Self::Empty,
        }
    }
}

#[derive(Debug, Clone)]
pub struct GroupMember {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub protocols: Vec<(String, Bytes)>,
    pub assignment: Bytes,
    pub last_heartbeat: Instant,
}

impl GroupMember {
    pub fn protocol_metadata(&self, protocol_name: &str) -> Bytes {
        self.protocols
            .iter()
            .find(|(n, _)| n == protocol_name)
            .map(|(_, m)| m.clone())
            .or_else(|| self.protocols.first().map(|(_, m)| m.clone()))
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub struct JoinGroupRequestData {
    pub group_id: String,
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub protocol_type: String,
    pub protocols: Vec<(String, Bytes)>,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub require_known_member_id: bool,
}

#[derive(Debug, Clone)]
pub struct JoinGroupMemberView {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub metadata: Bytes,
}

#[derive(Debug, Clone)]
pub struct JoinGroupOutcome {
    pub error: Option<ResponseError>,
    pub generation_id: i32,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub leader: String,
    pub member_id: String,
    pub members: Vec<JoinGroupMemberView>,
}

#[derive(Debug, Clone)]
pub struct SyncGroupOutcome {
    pub error: Option<ResponseError>,
    pub protocol_type: Option<String>,
    pub protocol_name: Option<String>,
    pub assignment: Bytes,
    /// True when this `SyncGroup` call transitioned the group into `Stable` and must be persisted.
    pub state_changed: bool,
}

#[derive(Debug, Clone)]
pub struct GroupDescription {
    pub group_id: String,
    pub state: GroupState,
    pub protocol_type: String,
    pub protocol_data: String,
    pub members: Vec<GroupMemberSnapshot>,
}

#[derive(Debug, Clone)]
pub struct GroupMemberSnapshot {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub member_metadata: Bytes,
    pub member_assignment: Bytes,
}

#[derive(Debug, Clone)]
pub struct GroupSummary {
    pub group_id: String,
    pub protocol_type: String,
    pub state: GroupState,
}

/// Serializable-friendly snapshot of a classic group member for Raft replication across failover.
#[derive(Debug, Clone)]
pub struct ClassicGroupMemberStateSnapshot {
    pub member_id: String,
    pub group_instance_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub session_timeout_ms: i32,
    pub rebalance_timeout_ms: i32,
    pub protocols: Vec<(String, Vec<u8>)>,
    pub assignment: Vec<u8>,
}

/// Serializable-friendly snapshot of a classic consumer group for Raft replication across failover.
#[derive(Debug, Clone)]
pub struct ClassicGroupStateSnapshot {
    pub group_id: String,
    pub protocol_type: String,
    pub protocol_name: String,
    pub generation_id: i32,
    pub leader: Option<String>,
    pub state: GroupState,
    pub members: Vec<ClassicGroupMemberStateSnapshot>,
    pub static_members: BTreeMap<String, String>,
}

struct ClassicGroup {
    group_id: String,
    protocol_type: String,
    protocol_name: String,
    generation_id: i32,
    leader: Option<String>,
    state: GroupState,
    members: BTreeMap<String, GroupMember>,
    /// `group_instance_id -> member_id` for KIP-345 static membership.
    static_members: HashMap<String, String>,
    /// Members awaiting completion of the current JoinGroup phase.
    join_waiters: HashMap<String, oneshot::Sender<JoinGroupOutcome>>,
    /// Members awaiting completion of the current SyncGroup phase.
    sync_waiters: HashMap<String, oneshot::Sender<SyncGroupOutcome>>,
    /// Members from the prior generation expected to rejoin before finalizing rebalance.
    expected_rejoin: HashSet<String>,
    /// Deadline at which PreparingRebalance completes even if some members didn't rejoin.
    rebalance_deadline: Option<Instant>,
}

impl ClassicGroup {
    fn new(group_id: String, protocol_type: String) -> Self {
        Self {
            group_id,
            protocol_type,
            protocol_name: String::new(),
            generation_id: 0,
            leader: None,
            state: GroupState::Empty,
            members: BTreeMap::new(),
            static_members: HashMap::new(),
            join_waiters: HashMap::new(),
            sync_waiters: HashMap::new(),
            expected_rejoin: HashSet::new(),
            rebalance_deadline: None,
        }
    }

    fn select_protocol(&self) -> String {
        let mut votes: HashMap<String, usize> = HashMap::new();
        for m in self.members.values() {
            if let Some((first, _)) = m.protocols.first() {
                *votes.entry(first.clone()).or_insert(0) += 1;
            }
        }
        votes
            .into_iter()
            .max_by(|a, b| a.1.cmp(&b.1).then_with(|| b.0.cmp(&a.0)))
            .map(|(k, _)| k)
            .unwrap_or_default()
    }

    fn begin_rebalance(&mut self, initial_delay: Duration) {
        if self.state != GroupState::PreparingRebalance {
            self.state = GroupState::PreparingRebalance;
            self.expected_rejoin = self.members.keys().cloned().collect();
            // Fail any stale sync waiters with REBALANCE_IN_PROGRESS.
            for (_, tx) in self.sync_waiters.drain() {
                let _ = tx.send(SyncGroupOutcome {
                    error: Some(ResponseError::RebalanceInProgress),
                    protocol_type: None,
                    protocol_name: None,
                    assignment: Bytes::new(),
                    state_changed: false,
                });
            }
            let max_rebalance_ms = self
                .members
                .values()
                .map(|m| m.rebalance_timeout_ms)
                .max()
                .unwrap_or(5_000)
                .clamp(100, 30_000) as u64;
            let delay = if self.expected_rejoin.is_empty() {
                initial_delay
            } else {
                Duration::from_millis(max_rebalance_ms)
            };
            self.rebalance_deadline = Some(Instant::now() + delay);
        }
    }

    fn can_complete_join(&self) -> bool {
        if self.state != GroupState::PreparingRebalance || self.join_waiters.is_empty() {
            return false;
        }
        let all_expected_joined = self
            .expected_rejoin
            .iter()
            .all(|id| self.join_waiters.contains_key(id));
        if self.expected_rejoin.is_empty() {
            // Brand new group: complete once initial delay elapsed (or immediately if deadline passed).
            self.rebalance_deadline
                .map(|d| Instant::now() >= d)
                .unwrap_or(true)
        } else {
            all_expected_joined
                || self
                    .rebalance_deadline
                    .map(|d| Instant::now() >= d)
                    .unwrap_or(false)
        }
    }

    fn complete_join(&mut self) {
        // Retain only members that actually rejoined (or static members within session timeout).
        let joined_ids: HashSet<String> = self.join_waiters.keys().cloned().collect();
        self.members.retain(|id, _| joined_ids.contains(id));
        self.static_members
            .retain(|_, mid| self.members.contains_key(mid));

        if self.members.is_empty() {
            self.state = GroupState::Empty;
            self.leader = None;
            self.rebalance_deadline = None;
            self.expected_rejoin.clear();
            return;
        }

        self.generation_id += 1;
        self.protocol_name = self.select_protocol();
        self.state = GroupState::CompletingRebalance;
        self.rebalance_deadline = None;
        self.expected_rejoin.clear();

        // Keep existing leader if still a member, else elect first sorted member.
        let leader = match &self.leader {
            Some(l) if self.members.contains_key(l) => l.clone(),
            _ => self.members.keys().next().cloned().unwrap_or_default(),
        };
        self.leader = Some(leader.clone());

        let member_views: Vec<JoinGroupMemberView> = self
            .members
            .values()
            .map(|m| JoinGroupMemberView {
                member_id: m.member_id.clone(),
                group_instance_id: m.group_instance_id.clone(),
                metadata: m.protocol_metadata(&self.protocol_name),
            })
            .collect();

        let waiters = std::mem::take(&mut self.join_waiters);
        for (mid, tx) in waiters {
            let is_leader = mid == leader;
            let _ = tx.send(JoinGroupOutcome {
                error: None,
                generation_id: self.generation_id,
                protocol_type: Some(self.protocol_type.clone()),
                protocol_name: Some(self.protocol_name.clone()),
                leader: leader.clone(),
                member_id: mid,
                members: if is_leader {
                    member_views.clone()
                } else {
                    Vec::new()
                },
            });
        }
    }
}

/// Thread-safe Classic Consumer Group Coordinator (JoinGroup, SyncGroup, Heartbeat, LeaveGroup, Describe/List/Delete).
#[derive(Clone)]
pub struct GroupCoordinator {
    groups: Arc<Mutex<HashMap<String, ClassicGroup>>>,
    initial_rebalance_delay: Duration,
}

impl Default for GroupCoordinator {
    fn default() -> Self {
        Self::new(Duration::from_millis(50))
    }
}

impl GroupCoordinator {
    pub fn new(initial_rebalance_delay: Duration) -> Self {
        Self {
            groups: Arc::new(Mutex::new(HashMap::new())),
            initial_rebalance_delay,
        }
    }

    pub async fn join_group(&self, req: JoinGroupRequestData) -> JoinGroupOutcome {
        if req.group_id.is_empty() {
            return Self::join_err(ResponseError::InvalidGroupId, String::new());
        }
        if req.session_timeout_ms < 100 || req.session_timeout_ms > 1_800_000 {
            return Self::join_err(ResponseError::InvalidSessionTimeout, req.member_id);
        }
        if req.protocols.is_empty() {
            return Self::join_err(ResponseError::InconsistentGroupProtocol, req.member_id);
        }

        let rx = {
            let mut map = self.groups.lock();
            let group = map.entry(req.group_id.clone()).or_insert_with(|| {
                ClassicGroup::new(req.group_id.clone(), req.protocol_type.clone())
            });

            // Reject mismatched protocol_type on non-empty groups.
            if !group.members.is_empty()
                && !group.protocol_type.is_empty()
                && !req.protocol_type.is_empty()
                && group.protocol_type != req.protocol_type
            {
                return Self::join_err(ResponseError::InconsistentGroupProtocol, req.member_id);
            }
            if group.protocol_type.is_empty() {
                group.protocol_type = req.protocol_type.clone();
            }

            // KIP-394 & KIP-345: handle empty member_id (static fast-rejoin / fencing or MEMBER_ID_REQUIRED).
            let member_id = if req.member_id.is_empty() {
                if let Some(ref inst_id) = req.group_instance_id {
                    let generated = format!("{inst_id}-{}", Uuid::new_v4());
                    // KIP-345: if an active static member in a Stable group rejoins with identical
                    // protocols, replace its member_id in-place without triggering a global rebalance.
                    let can_fast_replace = group.state == GroupState::Stable
                        && group
                            .static_members
                            .get(inst_id)
                            .and_then(|old_mid| group.members.get(old_mid))
                            .map(|m| m.protocols == req.protocols)
                            .unwrap_or(false);
                    if can_fast_replace
                        && let Some(old_mid) = group
                            .static_members
                            .insert(inst_id.clone(), generated.clone())
                        && let Some(old_member) = group.members.remove(&old_mid)
                    {
                        if group.leader.as_deref() == Some(old_mid.as_str()) {
                            group.leader = Some(generated.clone());
                        }
                        group.members.insert(
                            generated.clone(),
                            GroupMember {
                                member_id: generated.clone(),
                                group_instance_id: req.group_instance_id.clone(),
                                client_id: req.client_id.clone(),
                                client_host: req.client_host.clone(),
                                session_timeout_ms: req.session_timeout_ms,
                                rebalance_timeout_ms: req
                                    .rebalance_timeout_ms
                                    .max(req.session_timeout_ms),
                                protocols: req.protocols.clone(),
                                assignment: old_member.assignment,
                                last_heartbeat: Instant::now(),
                            },
                        );
                        let leader = group.leader.clone().unwrap_or_else(|| generated.clone());
                        let is_leader = leader == generated;
                        let member_views: Vec<JoinGroupMemberView> = if is_leader {
                            group
                                .members
                                .values()
                                .map(|m| JoinGroupMemberView {
                                    member_id: m.member_id.clone(),
                                    group_instance_id: m.group_instance_id.clone(),
                                    metadata: m.protocol_metadata(&group.protocol_name),
                                })
                                .collect()
                        } else {
                            Vec::new()
                        };
                        return JoinGroupOutcome {
                            error: None,
                            generation_id: group.generation_id,
                            protocol_type: Some(group.protocol_type.clone()),
                            protocol_name: Some(group.protocol_name.clone()),
                            leader,
                            member_id: generated,
                            members: member_views,
                        };
                    }

                    // Static membership replacement fences any old member with same instance id.
                    if let Some(old_mid) = group
                        .static_members
                        .insert(inst_id.clone(), generated.clone())
                    {
                        group.members.remove(&old_mid);
                        group.expected_rejoin.remove(&old_mid);
                        if let Some(old_tx) = group.join_waiters.remove(&old_mid) {
                            let _ = old_tx.send(Self::join_err(
                                ResponseError::FencedInstanceId,
                                old_mid.clone(),
                            ));
                        }
                        if let Some(old_sync) = group.sync_waiters.remove(&old_mid) {
                            let _ = old_sync.send(Self::sync_err(ResponseError::FencedInstanceId));
                        }
                    }
                    generated
                } else {
                    let generated = format!("{}-{}", req.client_id, Uuid::new_v4());
                    if req.require_known_member_id {
                        return Self::join_err(ResponseError::MemberIdRequired, generated);
                    }
                    generated
                }
            } else {
                // Static member fencing check.
                if let Some(ref inst_id) = req.group_instance_id
                    && let Some(existing_mid) = group.static_members.get(inst_id)
                    && existing_mid != &req.member_id
                {
                    return Self::join_err(ResponseError::FencedInstanceId, req.member_id);
                }
                req.member_id.clone()
            };

            let is_new_member = !group.members.contains_key(&member_id);
            let protocols_changed = group
                .members
                .get(&member_id)
                .map(|m| m.protocols != req.protocols)
                .unwrap_or(false);
            let had_existing_members = !group.members.is_empty();

            if group.state != GroupState::PreparingRebalance
                && (is_new_member || protocols_changed || group.state != GroupState::Stable)
            {
                let delay = if !had_existing_members {
                    self.initial_rebalance_delay
                } else {
                    Duration::from_millis(25)
                };
                group.begin_rebalance(delay);
            } else if group.state == GroupState::Stable {
                group.begin_rebalance(Duration::from_millis(25));
            }

            group.members.insert(
                member_id.clone(),
                GroupMember {
                    member_id: member_id.clone(),
                    group_instance_id: req.group_instance_id.clone(),
                    client_id: req.client_id.clone(),
                    client_host: req.client_host.clone(),
                    session_timeout_ms: req.session_timeout_ms,
                    rebalance_timeout_ms: req.rebalance_timeout_ms.max(req.session_timeout_ms),
                    protocols: req.protocols.clone(),
                    assignment: Bytes::new(),
                    last_heartbeat: Instant::now(),
                },
            );
            if let Some(ref inst_id) = req.group_instance_id {
                group
                    .static_members
                    .insert(inst_id.clone(), member_id.clone());
            }

            let (tx, rx) = oneshot::channel();
            group.join_waiters.insert(member_id.clone(), tx);

            if group.can_complete_join() {
                group.complete_join();
            } else if let Some(deadline) = group.rebalance_deadline {
                // Spawn a lightweight timer to finalize rebalance at deadline.
                let groups_arc = Arc::clone(&self.groups);
                let gid = req.group_id.clone();
                tokio::spawn(async move {
                    tokio::time::sleep_until(deadline).await;
                    let mut guard = groups_arc.lock();
                    if let Some(g) = guard.get_mut(&gid)
                        && g.state == GroupState::PreparingRebalance
                        && g.can_complete_join()
                    {
                        g.complete_join();
                    }
                });
            }

            rx
        };

        match tokio::time::timeout(Duration::from_secs(30), rx).await {
            Ok(Ok(outcome)) => outcome,
            _ => Self::join_err(ResponseError::RebalanceInProgress, req.member_id),
        }
    }

    pub async fn sync_group(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
        assignments: Vec<(String, Bytes)>,
    ) -> SyncGroupOutcome {
        let rx_opt = {
            let mut map = self.groups.lock();
            let Some(group) = map.get_mut(group_id) else {
                return Self::sync_err(ResponseError::UnknownMemberId);
            };
            if let Some(inst) = group_instance_id
                && let Some(cur) = group.static_members.get(inst)
                && cur != member_id
            {
                return Self::sync_err(ResponseError::FencedInstanceId);
            }
            if !group.members.contains_key(member_id) {
                return Self::sync_err(ResponseError::UnknownMemberId);
            }
            if group.state == GroupState::PreparingRebalance {
                return Self::sync_err(ResponseError::RebalanceInProgress);
            }
            if generation_id != group.generation_id {
                return Self::sync_err(ResponseError::IllegalGeneration);
            }
            if let Some(m) = group.members.get_mut(member_id) {
                m.last_heartbeat = Instant::now();
            }

            if group.state == GroupState::Stable {
                let assignment = group
                    .members
                    .get(member_id)
                    .map(|m| m.assignment.clone())
                    .unwrap_or_default();
                return SyncGroupOutcome {
                    error: None,
                    protocol_type: Some(group.protocol_type.clone()),
                    protocol_name: Some(group.protocol_name.clone()),
                    assignment,
                    state_changed: false,
                };
            }

            let is_leader = group.leader.as_deref() == Some(member_id);
            if is_leader {
                let mut assigned_map: HashMap<String, Bytes> = assignments.into_iter().collect();
                for (mid, member) in group.members.iter_mut() {
                    member.assignment = assigned_map.remove(mid).unwrap_or_default();
                }
                group.state = GroupState::Stable;
                let proto_type = Some(group.protocol_type.clone());
                let proto_name = Some(group.protocol_name.clone());

                let waiters = std::mem::take(&mut group.sync_waiters);
                for (mid, tx) in waiters {
                    let a = group
                        .members
                        .get(&mid)
                        .map(|m| m.assignment.clone())
                        .unwrap_or_default();
                    let _ = tx.send(SyncGroupOutcome {
                        error: None,
                        protocol_type: proto_type.clone(),
                        protocol_name: proto_name.clone(),
                        assignment: a,
                        state_changed: false,
                    });
                }

                let leader_assignment = group
                    .members
                    .get(member_id)
                    .map(|m| m.assignment.clone())
                    .unwrap_or_default();
                return SyncGroupOutcome {
                    error: None,
                    protocol_type: proto_type,
                    protocol_name: proto_name,
                    assignment: leader_assignment,
                    state_changed: true,
                };
            } else {
                let (tx, rx) = oneshot::channel();
                group.sync_waiters.insert(member_id.to_string(), tx);
                Some(rx)
            }
        };

        if let Some(rx) = rx_opt {
            match tokio::time::timeout(Duration::from_secs(30), rx).await {
                Ok(Ok(outcome)) => outcome,
                _ => Self::sync_err(ResponseError::RebalanceInProgress),
            }
        } else {
            Self::sync_err(ResponseError::RebalanceInProgress)
        }
    }

    pub fn heartbeat(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> Option<ResponseError> {
        let mut map = self.groups.lock();
        let Some(group) = map.get_mut(group_id) else {
            return Some(ResponseError::UnknownMemberId);
        };
        if let Some(inst) = group_instance_id
            && let Some(cur) = group.static_members.get(inst)
            && cur != member_id
        {
            return Some(ResponseError::FencedInstanceId);
        }
        if !group.members.contains_key(member_id) {
            return Some(ResponseError::UnknownMemberId);
        }
        if group.state == GroupState::PreparingRebalance {
            return Some(ResponseError::RebalanceInProgress);
        }
        if generation_id != group.generation_id {
            return Some(ResponseError::IllegalGeneration);
        }
        if let Some(m) = group.members.get_mut(member_id) {
            m.last_heartbeat = Instant::now();
        }
        None
    }

    /// Leave a single member or batch of members; returns per-member error codes.
    pub fn leave_group(
        &self,
        group_id: &str,
        members: &[(String, Option<String>)],
    ) -> (Option<ResponseError>, Vec<Option<ResponseError>>) {
        let mut map = self.groups.lock();
        let Some(group) = map.get_mut(group_id) else {
            return (
                None,
                vec![Some(ResponseError::UnknownMemberId); members.len()],
            );
        };

        let mut results = Vec::with_capacity(members.len());
        let mut removed_any = false;
        for (mid, inst_opt) in members {
            let target_mid = if !mid.is_empty() {
                Some(mid.clone())
            } else if let Some(inst) = inst_opt {
                group.static_members.get(inst).cloned()
            } else {
                None
            };

            if let Some(id) = target_mid
                && let Some(removed) = group.members.remove(&id)
            {
                if let Some(inst) = removed.group_instance_id
                    && group.static_members.get(&inst).map(String::as_str) == Some(id.as_str())
                {
                    group.static_members.remove(&inst);
                }
                group.join_waiters.remove(&id);
                group.sync_waiters.remove(&id);
                group.expected_rejoin.remove(&id);
                removed_any = true;
                results.push(None);
            } else {
                results.push(Some(ResponseError::UnknownMemberId));
            }
        }

        if removed_any {
            if group.members.is_empty() {
                group.state = GroupState::Empty;
                group.leader = None;
                group.rebalance_deadline = None;
            } else {
                group.begin_rebalance(Duration::from_millis(25));
                if group.can_complete_join() {
                    group.complete_join();
                }
            }
        }
        (None, results)
    }

    /// Validate an `OffsetCommit` against group membership (generation_id == -1 allows simple commits).
    pub fn validate_offset_commit(
        &self,
        group_id: &str,
        generation_id: i32,
        member_id: &str,
        group_instance_id: Option<&str>,
    ) -> Option<ResponseError> {
        if generation_id < 0 && member_id.is_empty() {
            // Simple/standalone offset commit (used by admin tools and simple consumers).
            let mut map = self.groups.lock();
            map.entry(group_id.to_string())
                .or_insert_with(|| ClassicGroup::new(group_id.to_string(), String::new()));
            return None;
        }
        let mut map = self.groups.lock();
        let Some(group) = map.get_mut(group_id) else {
            return Some(ResponseError::UnknownMemberId);
        };
        if let Some(inst) = group_instance_id
            && let Some(cur) = group.static_members.get(inst)
            && cur != member_id
        {
            return Some(ResponseError::FencedInstanceId);
        }
        if !group.members.contains_key(member_id) {
            return Some(ResponseError::UnknownMemberId);
        }
        if generation_id != group.generation_id {
            return Some(ResponseError::IllegalGeneration);
        }
        if let Some(m) = group.members.get_mut(member_id) {
            m.last_heartbeat = Instant::now();
        }
        None
    }

    pub fn describe_group(&self, group_id: &str) -> Option<GroupDescription> {
        let map = self.groups.lock();
        let g = map.get(group_id)?;
        Some(GroupDescription {
            group_id: g.group_id.clone(),
            state: g.state,
            protocol_type: g.protocol_type.clone(),
            protocol_data: g.protocol_name.clone(),
            members: g
                .members
                .values()
                .map(|m| GroupMemberSnapshot {
                    member_id: m.member_id.clone(),
                    group_instance_id: m.group_instance_id.clone(),
                    client_id: m.client_id.clone(),
                    client_host: m.client_host.clone(),
                    member_metadata: m.protocol_metadata(&g.protocol_name),
                    member_assignment: m.assignment.clone(),
                })
                .collect(),
        })
    }

    pub fn list_groups(&self, states_filter: &[String]) -> Vec<GroupSummary> {
        let map = self.groups.lock();
        map.values()
            .filter(|g| {
                states_filter.is_empty()
                    || states_filter
                        .iter()
                        .any(|s| s.eq_ignore_ascii_case(g.state.as_kafka_str()))
            })
            .map(|g| GroupSummary {
                group_id: g.group_id.clone(),
                protocol_type: g.protocol_type.clone(),
                state: g.state,
            })
            .collect()
    }

    pub fn delete_group(&self, group_id: &str) -> Option<ResponseError> {
        let mut map = self.groups.lock();
        match map.get(group_id) {
            None => None,
            Some(g) if !g.members.is_empty() => Some(ResponseError::NonEmptyGroup),
            Some(_) => {
                map.remove(group_id);
                None
            }
        }
    }

    pub fn is_group_empty(&self, group_id: &str) -> bool {
        let map = self.groups.lock();
        map.get(group_id)
            .map(|g| g.members.is_empty())
            .unwrap_or(true)
    }

    pub fn group_count(&self) -> usize {
        self.groups.lock().len()
    }

    pub fn snapshot_group(&self, group_id: &str) -> Option<ClassicGroupStateSnapshot> {
        let map = self.groups.lock();
        let g = map.get(group_id)?;
        Some(ClassicGroupStateSnapshot {
            group_id: g.group_id.clone(),
            protocol_type: g.protocol_type.clone(),
            protocol_name: g.protocol_name.clone(),
            generation_id: g.generation_id,
            leader: g.leader.clone(),
            state: g.state,
            members: g
                .members
                .values()
                .map(|m| ClassicGroupMemberStateSnapshot {
                    member_id: m.member_id.clone(),
                    group_instance_id: m.group_instance_id.clone(),
                    client_id: m.client_id.clone(),
                    client_host: m.client_host.clone(),
                    session_timeout_ms: m.session_timeout_ms,
                    rebalance_timeout_ms: m.rebalance_timeout_ms,
                    protocols: m
                        .protocols
                        .iter()
                        .map(|(n, b)| (n.clone(), b.to_vec()))
                        .collect(),
                    assignment: m.assignment.to_vec(),
                })
                .collect(),
            static_members: g
                .static_members
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        })
    }

    /// Replace all in-memory classic group state from Raft snapshots (used on startup/failover).
    pub fn replace_all(&self, snapshots: Vec<ClassicGroupStateSnapshot>) {
        let now = Instant::now();
        let mut map = self.groups.lock();
        map.clear();
        for snap in snapshots {
            let mut members = BTreeMap::new();
            for m in snap.members {
                members.insert(
                    m.member_id.clone(),
                    GroupMember {
                        member_id: m.member_id,
                        group_instance_id: m.group_instance_id,
                        client_id: m.client_id,
                        client_host: m.client_host,
                        session_timeout_ms: m.session_timeout_ms,
                        rebalance_timeout_ms: m.rebalance_timeout_ms,
                        protocols: m
                            .protocols
                            .into_iter()
                            .map(|(n, b)| (n, Bytes::from(b)))
                            .collect(),
                        assignment: Bytes::from(m.assignment),
                        last_heartbeat: now,
                    },
                );
            }
            let effective_state = if members.is_empty() {
                GroupState::Empty
            } else {
                match snap.state {
                    GroupState::Stable => GroupState::Stable,
                    // If the previous coordinator crashed mid-rebalance, wait for members to sync/rejoin cleanly.
                    GroupState::CompletingRebalance => GroupState::CompletingRebalance,
                    GroupState::PreparingRebalance => GroupState::Stable,
                    other => other,
                }
            };
            map.insert(
                snap.group_id.clone(),
                ClassicGroup {
                    group_id: snap.group_id,
                    protocol_type: snap.protocol_type,
                    protocol_name: snap.protocol_name,
                    generation_id: snap.generation_id,
                    leader: snap.leader,
                    state: effective_state,
                    members,
                    static_members: snap.static_members.into_iter().collect(),
                    join_waiters: HashMap::new(),
                    sync_waiters: HashMap::new(),
                    expected_rejoin: HashSet::new(),
                    rebalance_deadline: None,
                },
            );
        }
    }

    /// Periodic background sweep to evict timed-out consumer members and complete pending rebalances.
    /// Returns the group IDs whose membership changed.
    pub fn expire_sessions(&self) -> Vec<String> {
        let now = Instant::now();
        let mut map = self.groups.lock();
        let mut changed = Vec::new();
        for group in map.values_mut() {
            let expired: Vec<String> = group
                .members
                .iter()
                .filter(|(_, m)| {
                    now.duration_since(m.last_heartbeat)
                        > Duration::from_millis(m.session_timeout_ms.max(1000) as u64)
                })
                .map(|(id, _)| id.clone())
                .collect();

            if !expired.is_empty() {
                for id in expired {
                    if let Some(m) = group.members.remove(&id)
                        && let Some(inst) = m.group_instance_id
                        && group.static_members.get(&inst).map(String::as_str) == Some(id.as_str())
                    {
                        group.static_members.remove(&inst);
                    }
                    group.join_waiters.remove(&id);
                    group.sync_waiters.remove(&id);
                    group.expected_rejoin.remove(&id);
                }
                if group.members.is_empty() {
                    group.state = GroupState::Empty;
                    group.leader = None;
                    group.rebalance_deadline = None;
                } else {
                    group.begin_rebalance(Duration::from_millis(25));
                }
                changed.push(group.group_id.clone());
            }

            if group.can_complete_join() {
                group.complete_join();
                changed.push(group.group_id.clone());
            }
        }
        changed
    }

    fn join_err(error: ResponseError, member_id: String) -> JoinGroupOutcome {
        JoinGroupOutcome {
            error: Some(error),
            generation_id: -1,
            protocol_type: None,
            protocol_name: None,
            leader: String::new(),
            member_id,
            members: Vec::new(),
        }
    }

    fn sync_err(error: ResponseError) -> SyncGroupOutcome {
        SyncGroupOutcome {
            error: Some(error),
            protocol_type: None,
            protocol_name: None,
            assignment: Bytes::new(),
            state_changed: false,
        }
    }
}
