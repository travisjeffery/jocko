use kafka_protocol::error::ResponseError;
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use tokio::time::{Duration, Instant};
use uuid::Uuid;

/// KIP-848 next-generation Consumer Group Coordinator (`ConsumerGroupHeartbeat` API 68 +
/// `ConsumerGroupDescribe` API 69) with server-side uniform and range partition assignors.
#[derive(Debug, Clone)]
pub struct Kip848HeartbeatInput {
    pub group_id: String,
    pub member_id: String,
    pub member_epoch: i32,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub client_id: String,
    pub client_host: String,
    pub rebalance_timeout_ms: i32,
    pub subscribed_topic_names: Option<Vec<String>>,
    pub server_assignor: Option<String>,
    /// Partitions the client currently holds (reported during reconciliation).
    pub owned_partitions: Option<BTreeMap<Uuid, Vec<i32>>>,
}

#[derive(Debug, Clone)]
pub struct Kip848HeartbeatOutput {
    pub error: Option<ResponseError>,
    pub error_message: Option<String>,
    pub member_id: String,
    pub member_epoch: i32,
    pub heartbeat_interval_ms: i32,
    /// `Some(...)` when the member's target assignment changed or on initial join.
    pub assignment: Option<BTreeMap<Uuid, Vec<i32>>>,
}

#[derive(Debug, Clone)]
pub struct Kip848MemberDesc {
    pub member_id: String,
    pub instance_id: Option<String>,
    pub rack_id: Option<String>,
    pub member_epoch: i32,
    pub client_id: String,
    pub client_host: String,
    pub subscribed_topic_names: Vec<String>,
    pub assignment: BTreeMap<Uuid, Vec<i32>>,
    pub target_assignment: BTreeMap<Uuid, Vec<i32>>,
}

#[derive(Debug, Clone)]
pub struct Kip848GroupDesc {
    pub group_id: String,
    pub state: String,
    pub group_epoch: i32,
    pub assignment_epoch: i32,
    pub assignor_name: String,
    pub members: Vec<Kip848MemberDesc>,
}

/// Serializable-friendly snapshot of a KIP-848 member for Raft replication across failover.
#[derive(Debug, Clone)]
pub struct Kip848MemberStateSnapshot {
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

/// Serializable-friendly snapshot of a KIP-848 consumer group for Raft replication across failover.
#[derive(Debug, Clone)]
pub struct Kip848GroupStateSnapshot {
    pub group_id: String,
    pub group_epoch: i32,
    pub assignment_epoch: i32,
    pub assignor_name: String,
    pub members: Vec<Kip848MemberStateSnapshot>,
    pub static_members: BTreeMap<String, String>,
}

struct Kip848Member {
    member_id: String,
    instance_id: Option<String>,
    rack_id: Option<String>,
    member_epoch: i32,
    client_id: String,
    client_host: String,
    #[allow(dead_code)]
    rebalance_timeout_ms: i32,
    subscribed_topics: BTreeSet<String>,
    current_assignment: BTreeMap<Uuid, Vec<i32>>,
    target_assignment: BTreeMap<Uuid, Vec<i32>>,
    last_heartbeat: Instant,
}

struct Kip848Group {
    group_id: String,
    group_epoch: i32,
    assignment_epoch: i32,
    assignor_name: String,
    members: BTreeMap<String, Kip848Member>,
    static_members: HashMap<String, String>,
}

impl Kip848Group {
    fn new(group_id: String) -> Self {
        Self {
            group_id,
            group_epoch: 0,
            assignment_epoch: 0,
            assignor_name: "uniform".to_string(),
            members: BTreeMap::new(),
            static_members: HashMap::new(),
        }
    }

    fn state_str(&self) -> &'static str {
        if self.members.is_empty() {
            "Empty"
        } else if self.members.values().all(|m| {
            m.current_assignment == m.target_assignment && m.member_epoch == self.group_epoch
        }) {
            "Stable"
        } else {
            "Reconciling"
        }
    }

    /// Recompute server-side partition assignment (`uniform` or `range`) for all members.
    fn recompute_target_assignments(&mut self, topic_partitions: &HashMap<String, (Uuid, i32)>) {
        self.group_epoch += 1;
        self.assignment_epoch = self.group_epoch;

        for m in self.members.values_mut() {
            m.target_assignment.clear();
        }
        if self.members.is_empty() {
            return;
        }

        // Collect all subscribed topics and their subscribers.
        let mut subscribers_by_topic: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (mid, m) in &self.members {
            for t in &m.subscribed_topics {
                subscribers_by_topic
                    .entry(t.clone())
                    .or_default()
                    .push(mid.clone());
            }
        }

        if self.assignor_name.eq_ignore_ascii_case("range") {
            for (topic, mut subs) in subscribers_by_topic {
                let Some(&(tid, num_parts)) = topic_partitions.get(&topic) else {
                    continue;
                };
                subs.sort();
                let n = subs.len() as i32;
                let base = num_parts / n;
                let extra = num_parts % n;
                let mut part = 0i32;
                for (i, mid) in subs.iter().enumerate() {
                    let count = base + if (i as i32) < extra { 1 } else { 0 };
                    let assigned: Vec<i32> = (part..part + count).collect();
                    part += count;
                    if !assigned.is_empty()
                        && let Some(m) = self.members.get_mut(mid)
                    {
                        m.target_assignment.insert(tid, assigned);
                    }
                }
            }
        } else {
            // Uniform assignor: distribute all topic-partitions evenly across subscribed members.
            let mut member_load: HashMap<String, usize> =
                self.members.keys().map(|id| (id.clone(), 0usize)).collect();

            for (topic, mut subs) in subscribers_by_topic {
                let Some(&(tid, num_parts)) = topic_partitions.get(&topic) else {
                    continue;
                };
                subs.sort();
                for p in 0..num_parts {
                    // Pick least-loaded subscriber for this topic.
                    if let Some(best) = subs
                        .iter()
                        .min_by_key(|mid| {
                            (member_load.get(*mid).copied().unwrap_or(0), (*mid).as_str())
                        })
                        .cloned()
                    {
                        if let Some(m) = self.members.get_mut(&best) {
                            m.target_assignment.entry(tid).or_default().push(p);
                        }
                        *member_load.entry(best).or_insert(0) += 1;
                    }
                }
            }
        }
    }

    /// Compute the safe reconciled assignment for `member_id`: only grant partitions not
    /// currently held by any other member, ensuring cooperative revocation safety.
    fn reconcile_for_member(&mut self, member_id: &str) -> (i32, BTreeMap<Uuid, Vec<i32>>) {
        let mut owned_by_others: HashSet<(Uuid, i32)> = HashSet::new();
        for (mid, m) in &self.members {
            if mid != member_id {
                for (tid, parts) in &m.current_assignment {
                    for &p in parts {
                        owned_by_others.insert((*tid, p));
                    }
                }
            }
        }

        let Some(member) = self.members.get_mut(member_id) else {
            return (0, BTreeMap::new());
        };
        let mut safe_assignment: BTreeMap<Uuid, Vec<i32>> = BTreeMap::new();
        let mut fully_reconciled = true;
        for (tid, parts) in &member.target_assignment {
            let mut granted = Vec::new();
            for &p in parts {
                if owned_by_others.contains(&(*tid, p)) {
                    fully_reconciled = false;
                } else {
                    granted.push(p);
                }
            }
            if !granted.is_empty() {
                safe_assignment.insert(*tid, granted);
            }
        }
        member.current_assignment = safe_assignment.clone();
        if fully_reconciled {
            member.member_epoch = self.group_epoch;
        } else if member.member_epoch == 0 {
            // KIP-848: joined members must always transition to a positive epoch (>= 1)
            // so their next heartbeat reconciles instead of re-joining.
            member.member_epoch = 1;
        }
        (member.member_epoch, safe_assignment)
    }
}

use std::collections::HashSet;

#[derive(Clone)]
pub struct Kip848Coordinator {
    groups: Arc<Mutex<HashMap<String, Kip848Group>>>,
    heartbeat_interval_ms: i32,
    session_timeout: Duration,
}

impl Default for Kip848Coordinator {
    fn default() -> Self {
        Self::new(5_000, Duration::from_secs(45))
    }
}

impl Kip848Coordinator {
    pub fn new(heartbeat_interval_ms: i32, session_timeout: Duration) -> Self {
        Self {
            groups: Arc::new(Mutex::new(HashMap::new())),
            heartbeat_interval_ms,
            session_timeout,
        }
    }

    pub fn heartbeat(
        &self,
        req: Kip848HeartbeatInput,
        topic_partitions: &HashMap<String, (Uuid, i32)>,
    ) -> Kip848HeartbeatOutput {
        if req.group_id.is_empty() {
            return Self::err(
                ResponseError::InvalidGroupId,
                "empty group_id",
                req.member_id,
            );
        }

        let mut map = self.groups.lock();
        let group = map
            .entry(req.group_id.clone())
            .or_insert_with(|| Kip848Group::new(req.group_id.clone()));

        if let Some(ref assignor) = req.server_assignor
            && !assignor.is_empty()
        {
            if assignor.eq_ignore_ascii_case("uniform") || assignor.eq_ignore_ascii_case("range") {
                group.assignor_name = assignor.to_ascii_lowercase();
            } else {
                return Self::err(
                    ResponseError::UnsupportedAssignor,
                    "supported assignors: uniform, range",
                    req.member_id,
                );
            }
        }

        // Leave group (`member_epoch == -1` or `-2` for static member temporary leave).
        if req.member_epoch < 0 {
            if let Some(removed) = group.members.remove(&req.member_id) {
                if let Some(inst) = removed.instance_id
                    && group.static_members.get(&inst).map(String::as_str)
                        == Some(req.member_id.as_str())
                {
                    group.static_members.remove(&inst);
                }
                group.recompute_target_assignments(topic_partitions);
            }
            return Kip848HeartbeatOutput {
                error: None,
                error_message: None,
                member_id: req.member_id,
                member_epoch: req.member_epoch,
                heartbeat_interval_ms: self.heartbeat_interval_ms,
                assignment: None,
            };
        }

        // Join (member_epoch == 0)
        if req.member_epoch == 0 {
            let member_id = if req.member_id.is_empty() {
                Uuid::new_v4().to_string()
            } else {
                req.member_id.clone()
            };
            // KIP-848 static membership: while an instance_id is held by an active member,
            // a conflicting new member joining with member_epoch == 0 MUST be rejected with
            // UNRELEASED_INSTANCE_ID (fatal for the newcomer; existing member stays active).
            if let Some(ref inst) = req.instance_id {
                if let Some(existing_mid) = group.static_members.get(inst)
                    && existing_mid != &member_id
                    && group.members.contains_key(existing_mid)
                {
                    return Self::err(
                        ResponseError::UnreleasedInstanceId,
                        "instance id is already in use by an active member",
                        member_id,
                    );
                }
                group.static_members.insert(inst.clone(), member_id.clone());
            }
            let subs: BTreeSet<String> = req
                .subscribed_topic_names
                .unwrap_or_default()
                .into_iter()
                .collect();
            group.members.insert(
                member_id.clone(),
                Kip848Member {
                    member_id: member_id.clone(),
                    instance_id: req.instance_id.clone(),
                    rack_id: req.rack_id.clone(),
                    member_epoch: 0,
                    client_id: req.client_id.clone(),
                    client_host: req.client_host.clone(),
                    rebalance_timeout_ms: req.rebalance_timeout_ms.max(5_000),
                    subscribed_topics: subs,
                    current_assignment: BTreeMap::new(),
                    target_assignment: BTreeMap::new(),
                    last_heartbeat: Instant::now(),
                },
            );
            group.recompute_target_assignments(topic_partitions);
            let (epoch, assignment) = group.reconcile_for_member(&member_id);
            return Kip848HeartbeatOutput {
                error: None,
                error_message: None,
                member_id,
                member_epoch: epoch,
                heartbeat_interval_ms: self.heartbeat_interval_ms,
                assignment: Some(assignment),
            };
        }

        // Regular heartbeat (member_epoch > 0): check static fencing before unknown-member lookup.
        if let Some(ref inst) = req.instance_id
            && let Some(active_mid) = group.static_members.get(inst)
            && active_mid != &req.member_id
        {
            return Self::err(
                ResponseError::FencedInstanceId,
                "static instance fenced",
                req.member_id,
            );
        }
        let Some(member) = group.members.get_mut(&req.member_id) else {
            return Self::err(
                ResponseError::UnknownMemberId,
                "unknown KIP-848 member",
                req.member_id,
            );
        };
        if req.member_epoch != member.member_epoch && req.member_epoch != group.group_epoch {
            return Self::err(
                ResponseError::FencedMemberEpoch,
                "stale member epoch",
                req.member_id,
            );
        }
        member.last_heartbeat = Instant::now();

        let mut need_recompute = false;
        if let Some(subs) = req.subscribed_topic_names {
            let new_subs: BTreeSet<String> = subs.into_iter().collect();
            if new_subs != member.subscribed_topics {
                member.subscribed_topics = new_subs;
                need_recompute = true;
            }
        }
        if let Some(owned) = req.owned_partitions {
            member.current_assignment = owned;
        }

        let prev_assignment = member.current_assignment.clone();
        if need_recompute {
            group.recompute_target_assignments(topic_partitions);
        }
        let (new_epoch, reconciled) = group.reconcile_for_member(&req.member_id);
        let changed = reconciled != prev_assignment || new_epoch != req.member_epoch;

        Kip848HeartbeatOutput {
            error: None,
            error_message: None,
            member_id: req.member_id,
            member_epoch: new_epoch,
            heartbeat_interval_ms: self.heartbeat_interval_ms,
            assignment: if changed { Some(reconciled) } else { None },
        }
    }

    /// Validate an `OffsetCommit` request against a KIP-848 consumer group's membership & epochs.
    ///
    /// Returns `Some(err)` if the member is unknown, fenced by static instance id, or carries a
    /// stale/mismatched member epoch. Returns `None` if valid (or if the group is not KIP-848).
    pub fn validate_offset_commit(
        &self,
        group_id: &str,
        member_epoch: i32,
        member_id: &str,
        instance_id: Option<&str>,
    ) -> Option<ResponseError> {
        let map = self.groups.lock();
        let group = map.get(group_id)?;

        // Simple (unassigned) admin offset commit with member_epoch < 0 and empty member_id
        // is allowed only when the group has no active members.
        if member_epoch < 0 && member_id.is_empty() {
            return if group.members.is_empty() {
                None
            } else {
                Some(ResponseError::UnknownMemberId)
            };
        }

        if let Some(inst) = instance_id
            && let Some(active_mid) = group.static_members.get(inst)
            && active_mid != member_id
        {
            return Some(ResponseError::FencedInstanceId);
        }

        let Some(member) = group.members.get(member_id) else {
            return Some(ResponseError::UnknownMemberId);
        };

        if member_epoch != member.member_epoch && member_epoch != group.group_epoch {
            return Some(ResponseError::StaleMemberEpoch);
        }

        None
    }

    pub fn describe_group(&self, group_id: &str) -> Option<Kip848GroupDesc> {
        let map = self.groups.lock();
        let g = map.get(group_id)?;
        Some(Kip848GroupDesc {
            group_id: g.group_id.clone(),
            state: g.state_str().to_string(),
            group_epoch: g.group_epoch,
            assignment_epoch: g.assignment_epoch,
            assignor_name: g.assignor_name.clone(),
            members: g
                .members
                .values()
                .map(|m| Kip848MemberDesc {
                    member_id: m.member_id.clone(),
                    instance_id: m.instance_id.clone(),
                    rack_id: m.rack_id.clone(),
                    member_epoch: m.member_epoch,
                    client_id: m.client_id.clone(),
                    client_host: m.client_host.clone(),
                    subscribed_topic_names: m.subscribed_topics.iter().cloned().collect(),
                    assignment: m.current_assignment.clone(),
                    target_assignment: m.target_assignment.clone(),
                })
                .collect(),
        })
    }

    pub fn list_groups(&self) -> Vec<(String, String)> {
        let map = self.groups.lock();
        map.values()
            .map(|g| (g.group_id.clone(), g.state_str().to_string()))
            .collect()
    }

    pub fn has_group(&self, group_id: &str) -> bool {
        self.groups.lock().contains_key(group_id)
    }

    pub fn is_group_empty(&self, group_id: &str) -> bool {
        let map = self.groups.lock();
        map.get(group_id)
            .map(|g| g.members.is_empty())
            .unwrap_or(true)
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

    pub fn snapshot_group(&self, group_id: &str) -> Option<Kip848GroupStateSnapshot> {
        let map = self.groups.lock();
        let g = map.get(group_id)?;
        Some(Kip848GroupStateSnapshot {
            group_id: g.group_id.clone(),
            group_epoch: g.group_epoch,
            assignment_epoch: g.assignment_epoch,
            assignor_name: g.assignor_name.clone(),
            members: g
                .members
                .values()
                .map(|m| Kip848MemberStateSnapshot {
                    member_id: m.member_id.clone(),
                    instance_id: m.instance_id.clone(),
                    rack_id: m.rack_id.clone(),
                    member_epoch: m.member_epoch,
                    client_id: m.client_id.clone(),
                    client_host: m.client_host.clone(),
                    rebalance_timeout_ms: m.rebalance_timeout_ms,
                    subscribed_topics: m.subscribed_topics.iter().cloned().collect(),
                    current_assignment: m.current_assignment.clone(),
                    target_assignment: m.target_assignment.clone(),
                })
                .collect(),
            static_members: g
                .static_members
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        })
    }

    /// Replace all in-memory KIP-848 group state from Raft snapshots (used on startup/failover).
    pub fn replace_all(&self, snapshots: Vec<Kip848GroupStateSnapshot>) {
        let now = Instant::now();
        let mut map = self.groups.lock();
        map.clear();
        for snap in snapshots {
            let mut members = BTreeMap::new();
            for m in snap.members {
                members.insert(
                    m.member_id.clone(),
                    Kip848Member {
                        member_id: m.member_id,
                        instance_id: m.instance_id,
                        rack_id: m.rack_id,
                        member_epoch: m.member_epoch,
                        client_id: m.client_id,
                        client_host: m.client_host,
                        rebalance_timeout_ms: m.rebalance_timeout_ms,
                        subscribed_topics: m.subscribed_topics.into_iter().collect(),
                        current_assignment: m.current_assignment,
                        target_assignment: m.target_assignment,
                        last_heartbeat: now,
                    },
                );
            }
            map.insert(
                snap.group_id.clone(),
                Kip848Group {
                    group_id: snap.group_id,
                    group_epoch: snap.group_epoch,
                    assignment_epoch: snap.assignment_epoch,
                    assignor_name: snap.assignor_name,
                    members,
                    static_members: snap.static_members.into_iter().collect(),
                },
            );
        }
    }

    pub fn expire_sessions(&self, topic_partitions: &HashMap<String, (Uuid, i32)>) -> Vec<String> {
        let now = Instant::now();
        let mut map = self.groups.lock();
        let mut changed = Vec::new();
        for g in map.values_mut() {
            let expired: Vec<String> = g
                .members
                .iter()
                .filter(|(_, m)| now.duration_since(m.last_heartbeat) > self.session_timeout)
                .map(|(id, _)| id.clone())
                .collect();
            if !expired.is_empty() {
                for id in expired {
                    if let Some(m) = g.members.remove(&id)
                        && let Some(inst) = m.instance_id
                        && g.static_members.get(&inst).map(String::as_str) == Some(id.as_str())
                    {
                        g.static_members.remove(&inst);
                    }
                }
                g.recompute_target_assignments(topic_partitions);
                changed.push(g.group_id.clone());
            }
        }
        changed
    }

    fn err(error: ResponseError, msg: &str, member_id: String) -> Kip848HeartbeatOutput {
        Kip848HeartbeatOutput {
            error: Some(error),
            error_message: Some(msg.to_string()),
            member_id,
            member_epoch: -1,
            heartbeat_interval_ms: 5_000,
            assignment: None,
        }
    }
}
