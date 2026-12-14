use crate::broker::BrokerState;
use crate::handlers::RequestContext;
use jocko_coordinator::{GroupState, JoinGroupRequestData, Kip848HeartbeatInput};
use jocko_raft::{CommittedOffsetRecord, MetadataCommand};
use jocko_security::{AclOperation, ResourceType};
use jocko_storage::now_epoch_ms;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::consumer_group_describe_response::{
    Assignment as DescAssignment, DescribedGroup as Kip848DescribedGroup, Member as Kip848Member,
    TopicPartitions as DescTopicPartitions,
};
use kafka_protocol::messages::consumer_group_heartbeat_response::{
    Assignment as HbAssignment, TopicPartitions as HbTopicPartitions,
};
use kafka_protocol::messages::delete_groups_response::DeletableGroupResult;
use kafka_protocol::messages::describe_groups_response::{DescribedGroup, DescribedGroupMember};
use kafka_protocol::messages::find_coordinator_response::Coordinator;
use kafka_protocol::messages::join_group_response::JoinGroupResponseMember;
use kafka_protocol::messages::leave_group_response::MemberResponse;
use kafka_protocol::messages::list_groups_response::ListedGroup;
use kafka_protocol::messages::offset_commit_response::{
    OffsetCommitResponsePartition, OffsetCommitResponseTopic,
};
use kafka_protocol::messages::offset_delete_response::{
    OffsetDeleteResponsePartition, OffsetDeleteResponseTopic,
};
use kafka_protocol::messages::offset_fetch_response::{
    OffsetFetchResponseGroup, OffsetFetchResponsePartition, OffsetFetchResponsePartitions,
    OffsetFetchResponseTopic, OffsetFetchResponseTopics,
};
use kafka_protocol::messages::{
    ConsumerGroupDescribeRequest, ConsumerGroupDescribeResponse, ConsumerGroupHeartbeatRequest,
    ConsumerGroupHeartbeatResponse, DeleteGroupsRequest, DeleteGroupsResponse,
    DescribeGroupsRequest, DescribeGroupsResponse, FindCoordinatorRequest, FindCoordinatorResponse,
    GroupId, HeartbeatRequest, HeartbeatResponse, JoinGroupRequest, JoinGroupResponse,
    LeaveGroupRequest, LeaveGroupResponse, ListGroupsRequest, ListGroupsResponse,
    OffsetCommitRequest, OffsetCommitResponse, OffsetDeleteRequest, OffsetDeleteResponse,
    OffsetFetchRequest, OffsetFetchResponse, SyncGroupRequest, SyncGroupResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use std::collections::BTreeMap;
use std::sync::Arc;
use uuid::Uuid;

fn err_code(e: Option<ResponseError>) -> i16 {
    e.map(|err| err.code()).unwrap_or(0)
}

pub fn handle_find_coordinator(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: FindCoordinatorRequest,
) -> FindCoordinatorResponse {
    let Some(coord) = broker.active_coordinator_broker() else {
        if ctx.api_version >= 4 {
            let coordinators = req
                .coordinator_keys
                .into_iter()
                .map(|key| {
                    Coordinator::default()
                        .with_key(key)
                        .with_node_id((-1).into())
                        .with_error_code(ResponseError::CoordinatorNotAvailable.code())
                })
                .collect();
            return FindCoordinatorResponse::default()
                .with_throttle_time_ms(0)
                .with_coordinators(coordinators);
        } else {
            return FindCoordinatorResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(ResponseError::CoordinatorNotAvailable.code())
                .with_node_id((-1).into());
        }
    };

    if ctx.api_version >= 4 {
        let mut coordinators = Vec::with_capacity(req.coordinator_keys.len());
        for key in req.coordinator_keys {
            coordinators.push(
                Coordinator::default()
                    .with_key(key)
                    .with_node_id(coord.broker_id.into())
                    .with_host(StrBytes::from_string(coord.host.clone()))
                    .with_port(coord.port)
                    .with_error_code(0),
            );
        }
        FindCoordinatorResponse::default()
            .with_throttle_time_ms(0)
            .with_coordinators(coordinators)
    } else {
        FindCoordinatorResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(0)
            .with_node_id(coord.broker_id.into())
            .with_host(StrBytes::from_string(coord.host))
            .with_port(coord.port)
    }
}

pub async fn handle_join_group(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: JoinGroupRequest,
) -> JoinGroupResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        return JoinGroupResponse::default()
            .with_error_code(err.code())
            .with_generation_id(-1);
    }
    let gid = req.group_id.as_str().to_string();
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Group,
        &gid,
        AclOperation::Read,
    ) {
        return JoinGroupResponse::default()
            .with_error_code(ResponseError::GroupAuthorizationFailed.code())
            .with_generation_id(-1);
    }

    let is_static = req.group_instance_id.is_some();
    let protocols = req
        .protocols
        .into_iter()
        .map(|p| (p.name.as_str().to_string(), p.metadata))
        .collect();

    let out = broker
        .groups
        .join_group(JoinGroupRequestData {
            group_id: gid.clone(),
            member_id: req.member_id.as_str().to_string(),
            group_instance_id: req.group_instance_id.map(|s| s.as_str().to_string()),
            client_id: ctx.client_id.as_str().to_string(),
            client_host: ctx.client_host.as_str().to_string(),
            protocol_type: req.protocol_type.as_str().to_string(),
            protocols,
            session_timeout_ms: req.session_timeout_ms,
            rebalance_timeout_ms: if req.rebalance_timeout_ms > 0 {
                req.rebalance_timeout_ms
            } else {
                req.session_timeout_ms
            },
            require_known_member_id: ctx.api_version >= 4,
        })
        .await;

    if out.error.is_none()
        && (out.leader == out.member_id || is_static)
        && let Err(err) = broker.persist_classic_group(&gid).await
    {
        return JoinGroupResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(err.code())
            .with_generation_id(-1);
    }

    let members: Vec<JoinGroupResponseMember> = out
        .members
        .into_iter()
        .map(|m| {
            JoinGroupResponseMember::default()
                .with_member_id(StrBytes::from_string(m.member_id))
                .with_group_instance_id(m.group_instance_id.map(StrBytes::from_string))
                .with_metadata(m.metadata)
        })
        .collect();

    JoinGroupResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(err_code(out.error))
        .with_generation_id(out.generation_id)
        .with_protocol_type(out.protocol_type.map(StrBytes::from_string))
        .with_protocol_name(out.protocol_name.map(StrBytes::from_string))
        .with_leader(StrBytes::from_string(out.leader))
        .with_member_id(StrBytes::from_string(out.member_id))
        .with_members(members)
}

pub async fn handle_sync_group(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: SyncGroupRequest,
) -> SyncGroupResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        return SyncGroupResponse::default().with_error_code(err.code());
    }
    let gid = req.group_id.as_str();
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Group,
        gid,
        AclOperation::Read,
    ) {
        return SyncGroupResponse::default()
            .with_error_code(ResponseError::GroupAuthorizationFailed.code());
    }

    let assignments: Vec<_> = req
        .assignments
        .into_iter()
        .map(|a| (a.member_id.as_str().to_string(), a.assignment))
        .collect();
    let has_assignments = !assignments.is_empty();

    let out = broker
        .groups
        .sync_group(
            gid,
            req.generation_id,
            req.member_id.as_str(),
            req.group_instance_id.as_deref(),
            assignments,
        )
        .await;

    if out.error.is_none()
        && (out.state_changed || has_assignments)
        && let Err(err) = broker.persist_classic_group(gid).await
    {
        return SyncGroupResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(err.code());
    }

    SyncGroupResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(err_code(out.error))
        .with_protocol_type(out.protocol_type.map(StrBytes::from_string))
        .with_protocol_name(out.protocol_name.map(StrBytes::from_string))
        .with_assignment(out.assignment)
}

pub async fn handle_heartbeat(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: HeartbeatRequest,
) -> HeartbeatResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        return HeartbeatResponse::default().with_error_code(err.code());
    }
    let gid = req.group_id.as_str();
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Group,
        gid,
        AclOperation::Read,
    ) {
        return HeartbeatResponse::default()
            .with_error_code(ResponseError::GroupAuthorizationFailed.code());
    }
    let err = broker.groups.heartbeat(
        gid,
        req.generation_id,
        req.member_id.as_str(),
        req.group_instance_id.as_deref(),
    );
    HeartbeatResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(err_code(err))
}

pub async fn handle_leave_group(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: LeaveGroupRequest,
) -> LeaveGroupResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        return LeaveGroupResponse::default().with_error_code(err.code());
    }
    let gid = req.group_id.as_str();
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Group,
        gid,
        AclOperation::Read,
    ) {
        return LeaveGroupResponse::default()
            .with_error_code(ResponseError::GroupAuthorizationFailed.code());
    }

    if ctx.api_version >= 3 {
        let targets: Vec<(String, Option<String>)> = req
            .members
            .iter()
            .map(|m| {
                (
                    m.member_id.as_str().to_string(),
                    m.group_instance_id.as_ref().map(|s| s.as_str().to_string()),
                )
            })
            .collect();
        let (top_err, per_member) = broker.groups.leave_group(gid, &targets);
        let persist_err = broker.persist_classic_group(gid).await.err();
        let member_resps: Vec<MemberResponse> = req
            .members
            .into_iter()
            .zip(per_member)
            .map(|(m, e)| {
                MemberResponse::default()
                    .with_member_id(m.member_id)
                    .with_group_instance_id(m.group_instance_id)
                    .with_error_code(err_code(persist_err.or(e)))
            })
            .collect();
        LeaveGroupResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(err_code(persist_err.or(top_err)))
            .with_members(member_resps)
    } else {
        let (_, per_member) = broker
            .groups
            .leave_group(gid, &[(req.member_id.as_str().to_string(), None)]);
        let persist_err = broker.persist_classic_group(gid).await.err();
        LeaveGroupResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(err_code(
                persist_err.or_else(|| per_member.into_iter().next().flatten()),
            ))
    }
}

pub async fn handle_offset_commit(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: OffsetCommitRequest,
) -> OffsetCommitResponse {
    let gid = req.group_id.as_str().to_string();
    let coord_err = broker.check_is_coordinator().await.err();
    let authorized = broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Group,
        &gid,
        AclOperation::Read,
    );

    // Validate membership/generation/epoch for both classic and KIP-848 consumer groups.
    let validation_err = if let Some(err) = coord_err {
        Some(err)
    } else if !authorized {
        Some(ResponseError::GroupAuthorizationFailed)
    } else if broker.kip848.describe_group(&gid).is_some() {
        broker.kip848.validate_offset_commit(
            &gid,
            req.generation_id_or_member_epoch,
            req.member_id.as_str(),
            req.group_instance_id.as_deref(),
        )
    } else {
        broker.groups.validate_offset_commit(
            &gid,
            req.generation_id_or_member_epoch,
            req.member_id.as_str(),
            req.group_instance_id.as_deref(),
        )
    };

    let now = now_epoch_ms();
    let mut to_commit = Vec::new();
    let mut topic_resps = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let tname = broker
            .resolve_topic_name(t.name.as_str(), t.topic_id)
            .unwrap_or_else(|| t.name.as_str().to_string());
        let mut part_resps = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if let Some(err) = validation_err {
                part_resps.push(
                    OffsetCommitResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(err.code()),
                );
            } else {
                to_commit.push((
                    (tname.clone(), p.partition_index),
                    CommittedOffsetRecord {
                        offset: p.committed_offset,
                        leader_epoch: p.committed_leader_epoch,
                        metadata: p.committed_metadata.map(|s| s.as_str().to_string()),
                        commit_timestamp_ms: now,
                    },
                ));
                part_resps.push(
                    OffsetCommitResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(0),
                );
            }
        }
        topic_resps.push(
            OffsetCommitResponseTopic::default()
                .with_name(TopicName::from(StrBytes::from_string(tname)))
                .with_topic_id(t.topic_id)
                .with_partitions(part_resps),
        );
    }

    if !to_commit.is_empty()
        && let Err(e) = broker
            .raft
            .apply(MetadataCommand::CommitOffsets {
                group_id: gid,
                offsets: to_commit,
            })
            .await
    {
        tracing::error!("failed to replicate offset commit via raft: {e}");
        for t in &mut topic_resps {
            for p in &mut t.partitions {
                p.error_code = ResponseError::CoordinatorNotAvailable.code();
            }
        }
    }

    OffsetCommitResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topic_resps)
}

pub async fn handle_offset_fetch(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: OffsetFetchRequest,
) -> OffsetFetchResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        if ctx.api_version >= 8 {
            let groups = req
                .groups
                .into_iter()
                .map(|g| {
                    OffsetFetchResponseGroup::default()
                        .with_group_id(g.group_id)
                        .with_error_code(err.code())
                })
                .collect();
            return OffsetFetchResponse::default()
                .with_throttle_time_ms(0)
                .with_groups(groups);
        } else {
            return OffsetFetchResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(err.code());
        }
    }
    let meta = broker.metadata_snapshot();

    if ctx.api_version >= 8 {
        let mut groups_resp = Vec::with_capacity(req.groups.len());
        for g in req.groups {
            let gid = g.group_id.as_str();
            if !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Group,
                gid,
                AclOperation::Describe,
            ) {
                groups_resp.push(
                    OffsetFetchResponseGroup::default()
                        .with_group_id(g.group_id)
                        .with_error_code(ResponseError::GroupAuthorizationFailed.code()),
                );
                continue;
            }
            if req.require_stable && broker.txns.has_unstable_offsets(gid) {
                groups_resp.push(
                    OffsetFetchResponseGroup::default()
                        .with_group_id(g.group_id)
                        .with_error_code(ResponseError::UnstableOffsetCommit.code()),
                );
                continue;
            }
            let stored = meta.committed_offsets.get(gid);
            let mut topics_resp = Vec::new();
            match g.topics {
                None => {
                    if let Some(map) = stored {
                        for (tname, part_map) in map {
                            let parts: Vec<OffsetFetchResponsePartitions> = part_map
                                .iter()
                                .map(|(pid, rec)| {
                                    OffsetFetchResponsePartitions::default()
                                        .with_partition_index(*pid)
                                        .with_committed_offset(rec.offset)
                                        .with_committed_leader_epoch(rec.leader_epoch)
                                        .with_metadata(
                                            rec.metadata
                                                .as_ref()
                                                .map(|s| StrBytes::from_string(s.clone())),
                                        )
                                        .with_error_code(0)
                                })
                                .collect();
                            let tid = meta
                                .topics
                                .get(tname)
                                .map(|t| t.topic_id)
                                .unwrap_or_else(Uuid::nil);
                            topics_resp.push(
                                OffsetFetchResponseTopics::default()
                                    .with_name(TopicName::from(StrBytes::from_string(
                                        tname.clone(),
                                    )))
                                    .with_topic_id(tid)
                                    .with_partitions(parts),
                            );
                        }
                    }
                }
                Some(req_topics) => {
                    for rt in req_topics {
                        let tname = broker
                            .resolve_topic_name(rt.name.as_str(), rt.topic_id)
                            .unwrap_or_else(|| rt.name.as_str().to_string());
                        let parts: Vec<OffsetFetchResponsePartitions> = rt
                            .partition_indexes
                            .into_iter()
                            .map(|pid| {
                                match stored
                                    .and_then(|m| m.get(&tname))
                                    .and_then(|tm| tm.get(&pid))
                                {
                                    Some(rec) => OffsetFetchResponsePartitions::default()
                                        .with_partition_index(pid)
                                        .with_committed_offset(rec.offset)
                                        .with_committed_leader_epoch(rec.leader_epoch)
                                        .with_metadata(
                                            rec.metadata
                                                .as_ref()
                                                .map(|s| StrBytes::from_string(s.clone())),
                                        )
                                        .with_error_code(0),
                                    None => OffsetFetchResponsePartitions::default()
                                        .with_partition_index(pid)
                                        .with_committed_offset(-1)
                                        .with_committed_leader_epoch(-1)
                                        .with_error_code(0),
                                }
                            })
                            .collect();
                        topics_resp.push(
                            OffsetFetchResponseTopics::default()
                                .with_name(TopicName::from(StrBytes::from_string(tname)))
                                .with_topic_id(rt.topic_id)
                                .with_partitions(parts),
                        );
                    }
                }
            }
            groups_resp.push(
                OffsetFetchResponseGroup::default()
                    .with_group_id(g.group_id)
                    .with_topics(topics_resp)
                    .with_error_code(0),
            );
        }

        OffsetFetchResponse::default()
            .with_throttle_time_ms(0)
            .with_groups(groups_resp)
    } else {
        let gid = req.group_id.as_str();
        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Group,
            gid,
            AclOperation::Describe,
        ) {
            return OffsetFetchResponse::default()
                .with_error_code(ResponseError::GroupAuthorizationFailed.code());
        }
        if req.require_stable && broker.txns.has_unstable_offsets(gid) {
            return OffsetFetchResponse::default()
                .with_error_code(ResponseError::UnstableOffsetCommit.code());
        }
        let stored = meta.committed_offsets.get(gid);
        let mut topics_resp = Vec::new();
        match req.topics {
            None => {
                if let Some(map) = stored {
                    for (tname, part_map) in map {
                        let parts: Vec<OffsetFetchResponsePartition> = part_map
                            .iter()
                            .map(|(pid, rec)| {
                                OffsetFetchResponsePartition::default()
                                    .with_partition_index(*pid)
                                    .with_committed_offset(rec.offset)
                                    .with_committed_leader_epoch(if ctx.api_version >= 5 {
                                        rec.leader_epoch
                                    } else {
                                        -1
                                    })
                                    .with_metadata(
                                        rec.metadata
                                            .as_ref()
                                            .map(|s| StrBytes::from_string(s.clone())),
                                    )
                                    .with_error_code(0)
                            })
                            .collect();
                        topics_resp.push(
                            OffsetFetchResponseTopic::default()
                                .with_name(TopicName::from(StrBytes::from_string(tname.clone())))
                                .with_partitions(parts),
                        );
                    }
                }
            }
            Some(req_topics) => {
                for rt in req_topics {
                    let tname = rt.name.as_str().to_string();
                    let parts: Vec<OffsetFetchResponsePartition> = rt
                        .partition_indexes
                        .into_iter()
                        .map(|pid| {
                            match stored
                                .and_then(|m| m.get(&tname))
                                .and_then(|tm| tm.get(&pid))
                            {
                                Some(rec) => OffsetFetchResponsePartition::default()
                                    .with_partition_index(pid)
                                    .with_committed_offset(rec.offset)
                                    .with_committed_leader_epoch(if ctx.api_version >= 5 {
                                        rec.leader_epoch
                                    } else {
                                        -1
                                    })
                                    .with_metadata(
                                        rec.metadata
                                            .as_ref()
                                            .map(|s| StrBytes::from_string(s.clone())),
                                    )
                                    .with_error_code(0),
                                None => OffsetFetchResponsePartition::default()
                                    .with_partition_index(pid)
                                    .with_committed_offset(-1)
                                    .with_committed_leader_epoch(-1)
                                    .with_error_code(0),
                            }
                        })
                        .collect();
                    topics_resp.push(
                        OffsetFetchResponseTopic::default()
                            .with_name(rt.name)
                            .with_partitions(parts),
                    );
                }
            }
        }
        OffsetFetchResponse::default()
            .with_throttle_time_ms(0)
            .with_topics(topics_resp)
            .with_error_code(0)
    }
}

pub async fn handle_describe_groups(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DescribeGroupsRequest,
) -> DescribeGroupsResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        let described = req
            .groups
            .into_iter()
            .map(|gid| {
                DescribedGroup::default()
                    .with_error_code(err.code())
                    .with_group_id(gid)
            })
            .collect();
        return DescribeGroupsResponse::default()
            .with_throttle_time_ms(0)
            .with_groups(described);
    }
    let meta = broker.metadata_snapshot();
    let mut described = Vec::with_capacity(req.groups.len());

    for gid in req.groups {
        let gid_str = gid.as_str();
        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Group,
            gid_str,
            AclOperation::Describe,
        ) {
            described.push(
                DescribedGroup::default()
                    .with_error_code(ResponseError::GroupAuthorizationFailed.code())
                    .with_group_id(gid),
            );
            continue;
        }
        if let Some(desc) = broker.groups.describe_group(gid_str) {
            let members = desc
                .members
                .into_iter()
                .map(|m| {
                    DescribedGroupMember::default()
                        .with_member_id(StrBytes::from_string(m.member_id))
                        .with_group_instance_id(m.group_instance_id.map(StrBytes::from_string))
                        .with_client_id(StrBytes::from_string(m.client_id))
                        .with_client_host(StrBytes::from_string(m.client_host))
                        .with_member_metadata(m.member_metadata)
                        .with_member_assignment(m.member_assignment)
                })
                .collect();
            described.push(
                DescribedGroup::default()
                    .with_error_code(0)
                    .with_group_id(gid)
                    .with_group_state(StrBytes::from_static_str(desc.state.as_kafka_str()))
                    .with_protocol_type(StrBytes::from_string(desc.protocol_type))
                    .with_protocol_data(StrBytes::from_string(desc.protocol_data))
                    .with_members(members)
                    .with_authorized_operations(-2147483648),
            );
        } else if meta.committed_offsets.contains_key(gid_str) {
            described.push(
                DescribedGroup::default()
                    .with_error_code(0)
                    .with_group_id(gid)
                    .with_group_state(StrBytes::from_static_str(GroupState::Empty.as_kafka_str()))
                    .with_authorized_operations(-2147483648),
            );
        } else {
            described.push(
                DescribedGroup::default()
                    .with_error_code(0)
                    .with_group_id(gid)
                    .with_group_state(StrBytes::from_static_str(GroupState::Dead.as_kafka_str()))
                    .with_authorized_operations(-2147483648),
            );
        }
    }

    DescribeGroupsResponse::default()
        .with_throttle_time_ms(0)
        .with_groups(described)
}

pub async fn handle_list_groups(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: ListGroupsRequest,
) -> ListGroupsResponse {
    // Only the coordinator broker owns and reports cluster consumer groups so multi-broker
    // AdminClient.listGroups() requests never receive duplicate or conflicting entries.
    if broker.check_is_coordinator().await.is_err() {
        return ListGroupsResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(0)
            .with_groups(Vec::new());
    }

    let states: Vec<String> = req
        .states_filter
        .iter()
        .map(|s| s.as_str().to_string())
        .collect();
    let types: Vec<String> = req
        .types_filter
        .iter()
        .map(|s| s.as_str().to_ascii_lowercase())
        .collect();

    let include_classic = types.is_empty() || types.iter().any(|t| t == "classic");
    let include_consumer = types.is_empty() || types.iter().any(|t| t == "consumer");

    let mut groups = Vec::new();
    let mut seen = std::collections::HashSet::new();

    if include_classic {
        for g in broker.groups.list_groups(&states) {
            if !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Group,
                &g.group_id,
                AclOperation::Describe,
            ) {
                continue;
            }
            seen.insert(g.group_id.clone());
            groups.push(
                ListedGroup::default()
                    .with_group_id(GroupId::from(StrBytes::from_string(g.group_id)))
                    .with_protocol_type(StrBytes::from_string(g.protocol_type))
                    .with_group_state(StrBytes::from_static_str(g.state.as_kafka_str()))
                    .with_group_type(StrBytes::from_static_str("classic")),
            );
        }
        // Also include groups that only have durable committed offsets (Empty state),
        // skipping groups managed by the KIP-848 consumer group coordinator.
        let meta = broker.metadata_snapshot();
        for gid in meta.committed_offsets.keys() {
            if seen.contains(gid) || broker.kip848.has_group(gid) {
                continue;
            }
            if !states.is_empty() && !states.iter().any(|s| s.eq_ignore_ascii_case("Empty")) {
                continue;
            }
            if !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Group,
                gid,
                AclOperation::Describe,
            ) {
                continue;
            }
            seen.insert(gid.clone());
            groups.push(
                ListedGroup::default()
                    .with_group_id(GroupId::from(StrBytes::from_string(gid.clone())))
                    .with_protocol_type(StrBytes::from_static_str("consumer"))
                    .with_group_state(StrBytes::from_static_str("Empty"))
                    .with_group_type(StrBytes::from_static_str("classic")),
            );
        }
    }

    if include_consumer {
        for (gid, state) in broker.kip848.list_groups() {
            if !states.is_empty() && !states.iter().any(|s| s.eq_ignore_ascii_case(&state)) {
                continue;
            }
            if !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Group,
                &gid,
                AclOperation::Describe,
            ) {
                continue;
            }
            groups.push(
                ListedGroup::default()
                    .with_group_id(GroupId::from(StrBytes::from_string(gid)))
                    .with_protocol_type(StrBytes::from_static_str("consumer"))
                    .with_group_state(StrBytes::from_string(state))
                    .with_group_type(StrBytes::from_static_str("consumer")),
            );
        }
    }

    ListGroupsResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_groups(groups)
}

pub async fn handle_delete_groups(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DeleteGroupsRequest,
) -> DeleteGroupsResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        let results = req
            .groups_names
            .into_iter()
            .map(|gid| {
                DeletableGroupResult::default()
                    .with_group_id(gid)
                    .with_error_code(err.code())
            })
            .collect();
        return DeleteGroupsResponse::default()
            .with_throttle_time_ms(0)
            .with_results(results);
    }
    let mut results = Vec::with_capacity(req.groups_names.len());
    for gid in req.groups_names {
        let gid_str = gid.as_str();
        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Group,
            gid_str,
            AclOperation::Delete,
        ) {
            results.push(
                DeletableGroupResult::default()
                    .with_group_id(gid)
                    .with_error_code(ResponseError::GroupAuthorizationFailed.code()),
            );
            continue;
        }
        let mut err = broker
            .groups
            .delete_group(gid_str)
            .or_else(|| broker.kip848.delete_group(gid_str));
        if err.is_none() {
            let timeout = tokio::time::Duration::from_secs(5);
            let r1 = broker
                .raft
                .apply_with_timeout(
                    MetadataCommand::DeleteClassicGroup {
                        group_id: gid_str.to_string(),
                    },
                    timeout,
                )
                .await;
            let r2 = broker
                .raft
                .apply_with_timeout(
                    MetadataCommand::DeleteKip848Group {
                        group_id: gid_str.to_string(),
                    },
                    timeout,
                )
                .await;
            let r3 = broker
                .raft
                .apply_with_timeout(
                    MetadataCommand::DeleteGroupOffsets {
                        group_id: gid_str.to_string(),
                        partitions: None,
                    },
                    timeout,
                )
                .await;
            if r1.is_err() || r2.is_err() || r3.is_err() {
                err = Some(if broker.raft.has_quorum_lease() {
                    ResponseError::CoordinatorNotAvailable
                } else {
                    ResponseError::NotCoordinator
                });
            }
        }
        results.push(
            DeletableGroupResult::default()
                .with_group_id(gid)
                .with_error_code(err_code(err)),
        );
    }

    DeleteGroupsResponse::default()
        .with_throttle_time_ms(0)
        .with_results(results)
}

pub async fn handle_offset_delete(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: OffsetDeleteRequest,
) -> OffsetDeleteResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        return OffsetDeleteResponse::default().with_error_code(err.code());
    }
    let gid = req.group_id.as_str();
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Group,
        gid,
        AclOperation::Delete,
    ) {
        return OffsetDeleteResponse::default()
            .with_error_code(ResponseError::GroupAuthorizationFailed.code());
    }
    if !broker.groups.is_group_empty(gid) || !broker.kip848.is_group_empty(gid) {
        return OffsetDeleteResponse::default()
            .with_error_code(ResponseError::NonEmptyGroup.code());
    }

    let mut to_delete = Vec::new();
    let mut topic_resps = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let tname = t.name.as_str().to_string();
        let mut part_resps = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            to_delete.push((tname.clone(), p.partition_index));
            part_resps.push(
                OffsetDeleteResponsePartition::default()
                    .with_partition_index(p.partition_index)
                    .with_error_code(0),
            );
        }
        topic_resps.push(
            OffsetDeleteResponseTopic::default()
                .with_name(t.name)
                .with_partitions(part_resps),
        );
    }

    if !to_delete.is_empty()
        && broker
            .raft
            .apply_with_timeout(
                MetadataCommand::DeleteGroupOffsets {
                    group_id: gid.to_string(),
                    partitions: Some(to_delete),
                },
                tokio::time::Duration::from_secs(5),
            )
            .await
            .is_err()
    {
        let code = if broker.raft.has_quorum_lease() {
            ResponseError::CoordinatorNotAvailable.code()
        } else {
            ResponseError::NotCoordinator.code()
        };
        return OffsetDeleteResponse::default()
            .with_error_code(code)
            .with_throttle_time_ms(0);
    }

    OffsetDeleteResponse::default()
        .with_error_code(0)
        .with_throttle_time_ms(0)
        .with_topics(topic_resps)
}

pub async fn handle_consumer_group_heartbeat(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: ConsumerGroupHeartbeatRequest,
) -> ConsumerGroupHeartbeatResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        return ConsumerGroupHeartbeatResponse::default().with_error_code(err.code());
    }
    let gid = req.group_id.as_str().to_string();
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Group,
        &gid,
        AclOperation::Read,
    ) {
        return ConsumerGroupHeartbeatResponse::default()
            .with_error_code(ResponseError::GroupAuthorizationFailed.code());
    }

    let owned = req.topic_partitions.map(|tps| {
        tps.into_iter()
            .map(|tp| (tp.topic_id, tp.partitions))
            .collect::<BTreeMap<Uuid, Vec<i32>>>()
    });
    let mutates = req.member_epoch <= 0 || req.subscribed_topic_names.is_some() || owned.is_some();

    let topics_map = broker.topic_partitions_map();
    let out = broker.kip848.heartbeat(
        Kip848HeartbeatInput {
            group_id: gid.clone(),
            member_id: req.member_id.as_str().to_string(),
            member_epoch: req.member_epoch,
            instance_id: req.instance_id.map(|s| s.as_str().to_string()),
            rack_id: req.rack_id.map(|s| s.as_str().to_string()),
            client_id: ctx.client_id.as_str().to_string(),
            client_host: ctx.client_host.as_str().to_string(),
            rebalance_timeout_ms: req.rebalance_timeout_ms,
            subscribed_topic_names: req
                .subscribed_topic_names
                .map(|v| v.into_iter().map(|t| t.as_str().to_string()).collect()),
            server_assignor: req.server_assignor.map(|s| s.as_str().to_string()),
            owned_partitions: owned,
        },
        &topics_map,
    );

    if out.error.is_none()
        && (mutates || out.assignment.is_some())
        && let Err(err) = broker.persist_kip848_group(&gid).await
    {
        return ConsumerGroupHeartbeatResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(err.code());
    }

    let assignment = out.assignment.map(|map| {
        let tps = map
            .into_iter()
            .map(|(tid, parts)| {
                HbTopicPartitions::default()
                    .with_topic_id(tid)
                    .with_partitions(parts)
            })
            .collect();
        HbAssignment::default().with_topic_partitions(tps)
    });

    ConsumerGroupHeartbeatResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(err_code(out.error))
        .with_error_message(out.error_message.map(StrBytes::from_string))
        .with_member_id(Some(StrBytes::from_string(out.member_id)))
        .with_member_epoch(out.member_epoch)
        .with_heartbeat_interval_ms(out.heartbeat_interval_ms)
        .with_assignment(assignment)
}

pub async fn handle_consumer_group_describe(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: ConsumerGroupDescribeRequest,
) -> ConsumerGroupDescribeResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        let groups = req
            .group_ids
            .into_iter()
            .map(|gid| {
                Kip848DescribedGroup::default()
                    .with_error_code(err.code())
                    .with_group_id(gid)
            })
            .collect();
        return ConsumerGroupDescribeResponse::default()
            .with_throttle_time_ms(0)
            .with_groups(groups);
    }
    let meta = broker.metadata_snapshot();
    let mut groups = Vec::with_capacity(req.group_ids.len());

    for gid in req.group_ids {
        let gid_str = gid.as_str();
        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Group,
            gid_str,
            AclOperation::Describe,
        ) {
            groups.push(
                Kip848DescribedGroup::default()
                    .with_error_code(ResponseError::GroupAuthorizationFailed.code())
                    .with_group_id(gid),
            );
            continue;
        }
        let Some(desc) = broker.kip848.describe_group(gid_str) else {
            groups.push(
                Kip848DescribedGroup::default()
                    .with_error_code(ResponseError::GroupIdNotFound.code())
                    .with_group_id(gid),
            );
            continue;
        };

        let to_wire_assign = |map: BTreeMap<Uuid, Vec<i32>>| {
            let tps = map
                .into_iter()
                .map(|(tid, parts)| {
                    let tname = meta.topic_ids.get(&tid).cloned().unwrap_or_default();
                    DescTopicPartitions::default()
                        .with_topic_id(tid)
                        .with_topic_name(TopicName::from(StrBytes::from_string(tname)))
                        .with_partitions(parts)
                })
                .collect();
            DescAssignment::default().with_topic_partitions(tps)
        };

        let members = desc
            .members
            .into_iter()
            .map(|m| {
                Kip848Member::default()
                    .with_member_id(StrBytes::from_string(m.member_id))
                    .with_instance_id(m.instance_id.map(StrBytes::from_string))
                    .with_rack_id(m.rack_id.map(StrBytes::from_string))
                    .with_member_epoch(m.member_epoch)
                    .with_client_id(StrBytes::from_string(m.client_id))
                    .with_client_host(StrBytes::from_string(m.client_host))
                    .with_subscribed_topic_names(
                        m.subscribed_topic_names
                            .into_iter()
                            .map(|t| TopicName::from(StrBytes::from_string(t)))
                            .collect(),
                    )
                    .with_assignment(to_wire_assign(m.assignment))
                    .with_target_assignment(to_wire_assign(m.target_assignment))
                    .with_member_type(1) // regular consumer
            })
            .collect();

        groups.push(
            Kip848DescribedGroup::default()
                .with_error_code(0)
                .with_group_id(gid)
                .with_group_state(StrBytes::from_string(desc.state))
                .with_group_epoch(desc.group_epoch)
                .with_assignment_epoch(desc.assignment_epoch)
                .with_assignor_name(StrBytes::from_string(desc.assignor_name))
                .with_members(members)
                .with_authorized_operations(-2147483648),
        );
    }

    ConsumerGroupDescribeResponse::default()
        .with_throttle_time_ms(0)
        .with_groups(groups)
}
