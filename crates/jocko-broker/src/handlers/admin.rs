use crate::broker::BrokerState;
use crate::handlers::RequestContext;
use jocko_raft::{MetadataCommand, MetadataResponse, PartitionMetadata};
use jocko_security::{AclOperation, ResourceType};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::alter_client_quotas_response::{
    EntityData as AlterQuotaEntityData, EntryData as AlterQuotaEntryData,
};
use kafka_protocol::messages::alter_configs_response::AlterConfigsResourceResponse;
use kafka_protocol::messages::alter_partition_reassignments_response::{
    ReassignablePartitionResponse, ReassignableTopicResponse,
};
use kafka_protocol::messages::create_partitions_response::CreatePartitionsTopicResult;
use kafka_protocol::messages::create_topics_response::{
    CreatableTopicConfigs, CreatableTopicResult,
};
use kafka_protocol::messages::delete_records_response::{
    DeleteRecordsPartitionResult, DeleteRecordsTopicResult,
};
use kafka_protocol::messages::delete_topics_response::DeletableTopicResult;
use kafka_protocol::messages::describe_client_quotas_response::{
    EntityData as DescQuotaEntityData, EntryData as DescQuotaEntryData, ValueData,
};
use kafka_protocol::messages::describe_cluster_response::DescribeClusterBroker;
use kafka_protocol::messages::describe_configs_response::{
    DescribeConfigsResourceResult, DescribeConfigsResult,
};
use kafka_protocol::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use kafka_protocol::messages::describe_quorum_response::{
    PartitionData as QuorumPartitionData, ReplicaState as QuorumReplicaState,
    TopicData as QuorumTopicData,
};
use kafka_protocol::messages::describe_topic_partitions_response::{
    DescribeTopicPartitionsResponsePartition, DescribeTopicPartitionsResponseTopic,
};
use kafka_protocol::messages::elect_leaders_response::{PartitionResult, ReplicaElectionResult};
use kafka_protocol::messages::incremental_alter_configs_response::AlterConfigsResourceResponse as IncAlterResp;
use kafka_protocol::messages::list_partition_reassignments_response::{
    OngoingPartitionReassignment, OngoingTopicReassignment,
};
use kafka_protocol::messages::{
    AlterClientQuotasRequest, AlterClientQuotasResponse, AlterConfigsRequest, AlterConfigsResponse,
    AlterPartitionReassignmentsRequest, AlterPartitionReassignmentsResponse,
    CreatePartitionsRequest, CreatePartitionsResponse, CreateTopicsRequest, CreateTopicsResponse,
    DeleteRecordsRequest, DeleteRecordsResponse, DeleteTopicsRequest, DeleteTopicsResponse,
    DescribeClientQuotasRequest, DescribeClientQuotasResponse, DescribeClusterRequest,
    DescribeClusterResponse, DescribeConfigsRequest, DescribeConfigsResponse,
    DescribeLogDirsRequest, DescribeLogDirsResponse, DescribeQuorumRequest, DescribeQuorumResponse,
    DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponse, ElectLeadersRequest,
    ElectLeadersResponse, IncrementalAlterConfigsRequest, IncrementalAlterConfigsResponse,
    ListPartitionReassignmentsRequest, ListPartitionReassignmentsResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use std::collections::BTreeMap;
use std::sync::Arc;
use uuid::Uuid;

pub async fn handle_create_topics(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: CreateTopicsRequest,
) -> CreateTopicsResponse {
    let mut results = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let name = t.name.as_str().to_string();
        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            &name,
            AclOperation::Create,
        ) && !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Cluster,
            "kafka-cluster",
            AclOperation::Create,
        ) {
            results.push(
                CreatableTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(ResponseError::TopicAuthorizationFailed.code()),
            );
            continue;
        }

        let mut assignments = BTreeMap::new();
        for a in t.assignments {
            assignments.insert(
                a.partition_index,
                a.broker_ids.into_iter().map(|b| b.0).collect(),
            );
        }
        let mut configs = BTreeMap::new();
        for c in t.configs {
            if let Some(val) = c.value {
                configs.insert(c.name.as_str().to_string(), val.as_str().to_string());
            }
        }

        match broker
            .create_topic(
                &name,
                t.num_partitions,
                t.replication_factor,
                assignments,
                configs,
                name.starts_with("__"),
                req.validate_only,
            )
            .await
        {
            Ok(created) => {
                let rf = created
                    .partitions
                    .values()
                    .next()
                    .map(|p| p.replicas.len() as i16)
                    .unwrap_or(1);
                let eff = broker.effective_log_config(&name).to_entries();
                let cfg_entries: Vec<CreatableTopicConfigs> = eff
                    .into_iter()
                    .map(|(k, v)| {
                        let is_dyn = created.configs.contains_key(&k);
                        CreatableTopicConfigs::default()
                            .with_name(StrBytes::from_string(k))
                            .with_value(Some(StrBytes::from_string(v)))
                            .with_read_only(false)
                            .with_config_source(if is_dyn { 1 } else { 5 })
                            .with_is_sensitive(false)
                    })
                    .collect();
                results.push(
                    CreatableTopicResult::default()
                        .with_name(t.name)
                        .with_topic_id(created.topic_id)
                        .with_error_code(0)
                        .with_num_partitions(created.partitions.len() as i32)
                        .with_replication_factor(rf)
                        .with_configs(Some(cfg_entries)),
                );
            }
            Err((err, msg)) => {
                results.push(
                    CreatableTopicResult::default()
                        .with_name(t.name)
                        .with_error_code(err.code())
                        .with_error_message(Some(StrBytes::from_string(msg))),
                );
            }
        }
    }

    CreateTopicsResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(results)
}

pub async fn handle_delete_topics(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DeleteTopicsRequest,
) -> DeleteTopicsResponse {
    let meta = broker.metadata_snapshot();
    let targets: Vec<(Option<TopicName>, Uuid)> = if !req.topics.is_empty() {
        req.topics
            .into_iter()
            .map(|t| (t.name, t.topic_id))
            .collect()
    } else {
        req.topic_names
            .into_iter()
            .map(|n| (Some(n), Uuid::nil()))
            .collect()
    };

    let mut responses = Vec::with_capacity(targets.len());
    for (name_opt, tid) in targets {
        let resolved = if let Some(ref n) = name_opt {
            meta.topics.get(n.as_str()).cloned()
        } else if !tid.is_nil() {
            meta.topic_by_id(&tid).cloned()
        } else {
            None
        };

        let Some(topic) = resolved else {
            let err = if name_opt.is_none() && !tid.is_nil() {
                ResponseError::UnknownTopicId
            } else {
                ResponseError::UnknownTopicOrPartition
            };
            responses.push(
                DeletableTopicResult::default()
                    .with_name(name_opt)
                    .with_topic_id(tid)
                    .with_error_code(err.code()),
            );
            continue;
        };

        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            &topic.name,
            AclOperation::Delete,
        ) {
            responses.push(
                DeletableTopicResult::default()
                    .with_name(Some(TopicName::from(StrBytes::from_string(topic.name))))
                    .with_topic_id(topic.topic_id)
                    .with_error_code(ResponseError::TopicAuthorizationFailed.code()),
            );
            continue;
        }

        let err_code = match broker
            .raft
            .apply(MetadataCommand::DeleteTopic {
                name: topic.name.clone(),
            })
            .await
        {
            Ok(MetadataResponse::Ok) => {
                broker.reconcile_local_replicas();
                0
            }
            Ok(MetadataResponse::NotFound) => ResponseError::UnknownTopicOrPartition.code(),
            _ => ResponseError::UnknownServerError.code(),
        };

        responses.push(
            DeletableTopicResult::default()
                .with_name(Some(TopicName::from(StrBytes::from_string(topic.name))))
                .with_topic_id(topic.topic_id)
                .with_error_code(err_code),
        );
    }

    DeleteTopicsResponse::default()
        .with_throttle_time_ms(0)
        .with_responses(responses)
}

pub async fn handle_create_partitions(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: CreatePartitionsRequest,
) -> CreatePartitionsResponse {
    let meta = broker.metadata_snapshot();
    let live: Vec<i32> = meta.live_brokers().iter().map(|b| b.broker_id).collect();
    let mut results = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let name = t.name.as_str();
        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            name,
            AclOperation::Alter,
        ) {
            results.push(
                CreatePartitionsTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(ResponseError::TopicAuthorizationFailed.code()),
            );
            continue;
        }
        let Some(existing) = meta.topics.get(name) else {
            results.push(
                CreatePartitionsTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(ResponseError::UnknownTopicOrPartition.code()),
            );
            continue;
        };
        let cur_count = existing.partitions.len() as i32;
        if t.count <= cur_count {
            let msg = format!("topic '{name}' already has {cur_count} partitions");
            results.push(
                CreatePartitionsTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(ResponseError::InvalidPartitions.code())
                    .with_error_message(Some(StrBytes::from_string(msg))),
            );
            continue;
        }

        let rf = existing
            .partitions
            .values()
            .next()
            .map(|p| p.replicas.len())
            .unwrap_or(1)
            .min(live.len().max(1));

        let mut new_parts = Vec::new();
        let mut assignment_err = None;
        for (idx, pid) in (cur_count..t.count).enumerate() {
            let replicas = if let Some(ref explicit) = t.assignments
                && !explicit.is_empty()
            {
                if let Some(a) = explicit.get(idx) {
                    let ids: Vec<i32> = a.broker_ids.iter().map(|b| b.0).collect();
                    if ids.is_empty() {
                        assignment_err = Some("empty replica assignment".to_string());
                        break;
                    }
                    ids
                } else {
                    assignment_err = Some("assignment count mismatch".to_string());
                    break;
                }
            } else {
                (0..rf)
                    .map(|r| live[(pid as usize + r) % live.len()])
                    .collect()
            };
            let leader = replicas[0];
            new_parts.push(PartitionMetadata {
                partition_id: pid,
                leader,
                leader_epoch: 0,
                isr: replicas.clone(),
                replicas,
                offline_replicas: vec![],
                adding_replicas: vec![],
                removing_replicas: vec![],
            });
        }

        if let Some(msg) = assignment_err {
            results.push(
                CreatePartitionsTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(ResponseError::InvalidReplicaAssignment.code())
                    .with_error_message(Some(StrBytes::from_string(msg))),
            );
            continue;
        }

        if req.validate_only {
            results.push(
                CreatePartitionsTopicResult::default()
                    .with_name(t.name)
                    .with_error_code(0),
            );
            continue;
        }

        let code = match broker
            .raft
            .apply(MetadataCommand::CreatePartitions {
                topic: name.to_string(),
                new_partitions: new_parts,
            })
            .await
        {
            Ok(MetadataResponse::Ok) => {
                broker.reconcile_local_replicas();
                0
            }
            _ => ResponseError::UnknownServerError.code(),
        };
        results.push(
            CreatePartitionsTopicResult::default()
                .with_name(t.name)
                .with_error_code(code),
        );
    }

    CreatePartitionsResponse::default()
        .with_throttle_time_ms(0)
        .with_results(results)
}

pub fn handle_delete_records(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DeleteRecordsRequest,
) -> DeleteRecordsResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;
    let mut topics = Vec::with_capacity(req.topics.len());

    for t in req.topics {
        let tname = t.name.as_str();
        let authorized = broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            tname,
            AclOperation::Delete,
        );
        let tmeta = meta.topics.get(tname);
        let mut parts = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            if !authorized {
                parts.push(
                    DeleteRecordsPartitionResult::default()
                        .with_partition_index(p.partition_index)
                        .with_low_watermark(-1)
                        .with_error_code(ResponseError::TopicAuthorizationFailed.code()),
                );
                continue;
            }
            let Some(pmeta) = tmeta.and_then(|tm| tm.partitions.get(&p.partition_index)) else {
                parts.push(
                    DeleteRecordsPartitionResult::default()
                        .with_partition_index(p.partition_index)
                        .with_low_watermark(-1)
                        .with_error_code(ResponseError::UnknownTopicOrPartition.code()),
                );
                continue;
            };
            if pmeta.leader != my_id {
                parts.push(
                    DeleteRecordsPartitionResult::default()
                        .with_partition_index(p.partition_index)
                        .with_low_watermark(-1)
                        .with_error_code(ResponseError::NotLeaderOrFollower.code()),
                );
                continue;
            }
            match broker
                .open_or_get_log(tname, p.partition_index)
                .and_then(|log| log.delete_records_before(p.offset).map_err(Into::into))
            {
                Ok(lwm) => parts.push(
                    DeleteRecordsPartitionResult::default()
                        .with_partition_index(p.partition_index)
                        .with_low_watermark(lwm)
                        .with_error_code(0),
                ),
                Err(_) => parts.push(
                    DeleteRecordsPartitionResult::default()
                        .with_partition_index(p.partition_index)
                        .with_low_watermark(-1)
                        .with_error_code(ResponseError::OffsetOutOfRange.code()),
                ),
            }
        }
        topics.push(
            DeleteRecordsTopicResult::default()
                .with_name(t.name)
                .with_partitions(parts),
        );
    }

    DeleteRecordsResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topics)
}

pub fn handle_describe_configs(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DescribeConfigsRequest,
) -> DescribeConfigsResponse {
    let meta = broker.metadata_snapshot();
    let mut results = Vec::with_capacity(req.resources.len());

    for r in req.resources {
        let rname = r.resource_name.as_str();
        let key_filter: Option<Vec<String>> = r
            .configuration_keys
            .map(|ks| ks.into_iter().map(|s| s.as_str().to_string()).collect());

        match r.resource_type {
            2 => {
                // TOPIC
                if !broker.authorize(
                    &ctx.principal,
                    &ctx.client_host,
                    ResourceType::Topic,
                    rname,
                    AclOperation::DescribeConfigs,
                ) {
                    results.push(
                        DescribeConfigsResult::default()
                            .with_error_code(ResponseError::TopicAuthorizationFailed.code())
                            .with_resource_type(r.resource_type)
                            .with_resource_name(r.resource_name),
                    );
                    continue;
                }
                let Some(topic) = meta.topics.get(rname) else {
                    results.push(
                        DescribeConfigsResult::default()
                            .with_error_code(ResponseError::UnknownTopicOrPartition.code())
                            .with_resource_type(r.resource_type)
                            .with_resource_name(r.resource_name),
                    );
                    continue;
                };
                let eff = broker.effective_log_config(rname).to_entries();
                let configs = eff
                    .into_iter()
                    .filter(|(k, _)| {
                        key_filter
                            .as_ref()
                            .filter(|f| !f.is_empty())
                            .map(|f| f.contains(k))
                            .unwrap_or(true)
                    })
                    .map(|(k, v)| {
                        let is_dyn = topic.configs.contains_key(&k);
                        DescribeConfigsResourceResult::default()
                            .with_name(StrBytes::from_string(k))
                            .with_value(Some(StrBytes::from_string(v)))
                            .with_read_only(false)
                            .with_config_source(if is_dyn { 1 } else { 5 })
                            .with_is_sensitive(false)
                            .with_config_type(2)
                    })
                    .collect();
                results.push(
                    DescribeConfigsResult::default()
                        .with_error_code(0)
                        .with_resource_type(r.resource_type)
                        .with_resource_name(r.resource_name)
                        .with_configs(configs),
                );
            }
            4 => {
                // BROKER
                if !broker.authorize(
                    &ctx.principal,
                    &ctx.client_host,
                    ResourceType::Cluster,
                    "kafka-cluster",
                    AclOperation::DescribeConfigs,
                ) {
                    results.push(
                        DescribeConfigsResult::default()
                            .with_error_code(ResponseError::ClusterAuthorizationFailed.code())
                            .with_resource_type(r.resource_type)
                            .with_resource_name(r.resource_name),
                    );
                    continue;
                }
                let mut entries = broker.config.to_kafka_broker_entries();
                let bid: i32 = rname.parse().unwrap_or(-1);
                if let Some(dyn_cluster) = meta.broker_configs.get(&-1) {
                    for (k, v) in dyn_cluster {
                        entries.insert(k.clone(), v.clone());
                    }
                }
                if let Some(dyn_broker) = meta.broker_configs.get(&bid) {
                    for (k, v) in dyn_broker {
                        entries.insert(k.clone(), v.clone());
                    }
                }
                let configs = entries
                    .into_iter()
                    .filter(|(k, _)| {
                        key_filter
                            .as_ref()
                            .filter(|f| !f.is_empty())
                            .map(|f| f.contains(k))
                            .unwrap_or(true)
                    })
                    .map(|(k, v)| {
                        DescribeConfigsResourceResult::default()
                            .with_name(StrBytes::from_string(k))
                            .with_value(Some(StrBytes::from_string(v)))
                            .with_read_only(false)
                            .with_config_source(4)
                            .with_is_sensitive(false)
                            .with_config_type(2)
                    })
                    .collect();
                results.push(
                    DescribeConfigsResult::default()
                        .with_error_code(0)
                        .with_resource_type(r.resource_type)
                        .with_resource_name(r.resource_name)
                        .with_configs(configs),
                );
            }
            _ => {
                results.push(
                    DescribeConfigsResult::default()
                        .with_error_code(ResponseError::InvalidRequest.code())
                        .with_resource_type(r.resource_type)
                        .with_resource_name(r.resource_name),
                );
            }
        }
    }

    DescribeConfigsResponse::default()
        .with_throttle_time_ms(0)
        .with_results(results)
}

pub async fn handle_alter_configs(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: AlterConfigsRequest,
) -> AlterConfigsResponse {
    let meta = broker.metadata_snapshot();
    let mut responses = Vec::with_capacity(req.resources.len());

    for r in req.resources {
        let rname = r.resource_name.as_str();
        let mut new_cfg = BTreeMap::new();
        for c in r.configs {
            if let Some(val) = c.value {
                new_cfg.insert(c.name.as_str().to_string(), val.as_str().to_string());
            }
        }
        let (code, msg) = apply_config_change(
            broker,
            ctx,
            &meta,
            r.resource_type,
            rname,
            new_cfg,
            req.validate_only,
        )
        .await;
        responses.push(
            AlterConfigsResourceResponse::default()
                .with_error_code(code)
                .with_error_message(msg.map(StrBytes::from_string))
                .with_resource_type(r.resource_type)
                .with_resource_name(r.resource_name),
        );
    }

    AlterConfigsResponse::default()
        .with_throttle_time_ms(0)
        .with_responses(responses)
}

pub async fn handle_incremental_alter_configs(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: IncrementalAlterConfigsRequest,
) -> IncrementalAlterConfigsResponse {
    let meta = broker.metadata_snapshot();
    let mut responses = Vec::with_capacity(req.resources.len());

    for r in req.resources {
        let rname = r.resource_name.as_str();
        let mut merged = match r.resource_type {
            2 => meta
                .topics
                .get(rname)
                .map(|t| t.configs.clone())
                .unwrap_or_default(),
            4 => {
                let bid: i32 = rname.parse().unwrap_or(-1);
                meta.broker_configs.get(&bid).cloned().unwrap_or_default()
            }
            _ => BTreeMap::new(),
        };

        for op in r.configs {
            let k = op.name.as_str().to_string();
            let v = op.value.map(|s| s.as_str().to_string());
            match op.config_operation {
                0 => {
                    // SET
                    if let Some(val) = v {
                        merged.insert(k, val);
                    }
                }
                1 => {
                    // DELETE
                    merged.remove(&k);
                }
                2 => {
                    // APPEND
                    if let Some(val) = v {
                        merged
                            .entry(k)
                            .and_modify(|cur| {
                                if !cur.is_empty() {
                                    cur.push(',');
                                }
                                cur.push_str(&val);
                            })
                            .or_insert(val);
                    }
                }
                3 => {
                    // SUBTRACT
                    if let Some(val) = v
                        && let Some(cur) = merged.get_mut(&k)
                    {
                        let remaining: Vec<&str> =
                            cur.split(',').filter(|part| *part != val).collect();
                        *cur = remaining.join(",");
                    }
                }
                _ => {}
            }
        }

        let (code, msg) = apply_config_change(
            broker,
            ctx,
            &meta,
            r.resource_type,
            rname,
            merged,
            req.validate_only,
        )
        .await;
        responses.push(
            IncAlterResp::default()
                .with_error_code(code)
                .with_error_message(msg.map(StrBytes::from_string))
                .with_resource_type(r.resource_type)
                .with_resource_name(r.resource_name),
        );
    }

    IncrementalAlterConfigsResponse::default()
        .with_throttle_time_ms(0)
        .with_responses(responses)
}

async fn apply_config_change(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    meta: &jocko_raft::ClusterMetadata,
    resource_type: i8,
    resource_name: &str,
    new_cfg: BTreeMap<String, String>,
    validate_only: bool,
) -> (i16, Option<String>) {
    match resource_type {
        2 => {
            if !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Topic,
                resource_name,
                AclOperation::AlterConfigs,
            ) {
                return (ResponseError::TopicAuthorizationFailed.code(), None);
            }
            if !meta.topics.contains_key(resource_name) {
                return (ResponseError::UnknownTopicOrPartition.code(), None);
            }
            if let Err(e) = broker.config.default_log_config.apply_overrides(&new_cfg) {
                return (ResponseError::InvalidConfig.code(), Some(e.to_string()));
            }
            if validate_only {
                return (0, None);
            }
            match broker
                .raft
                .apply(MetadataCommand::AlterTopicConfigs {
                    topic: resource_name.to_string(),
                    configs: new_cfg,
                })
                .await
            {
                Ok(_) => {
                    broker.reconcile_local_replicas();
                    (0, None)
                }
                Err(e) => (
                    ResponseError::UnknownServerError.code(),
                    Some(e.to_string()),
                ),
            }
        }
        4 => {
            if !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Cluster,
                "kafka-cluster",
                AclOperation::AlterConfigs,
            ) {
                return (ResponseError::ClusterAuthorizationFailed.code(), None);
            }
            if validate_only {
                return (0, None);
            }
            let bid: i32 = resource_name.parse().unwrap_or(-1);
            match broker
                .raft
                .apply(MetadataCommand::AlterBrokerConfigs {
                    broker_id: bid,
                    configs: new_cfg,
                })
                .await
            {
                Ok(_) => (0, None),
                Err(e) => (
                    ResponseError::UnknownServerError.code(),
                    Some(e.to_string()),
                ),
            }
        }
        _ => (
            ResponseError::InvalidRequest.code(),
            Some("unsupported resource type".into()),
        ),
    }
}

pub fn handle_describe_cluster(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    _req: DescribeClusterRequest,
) -> DescribeClusterResponse {
    let meta = broker.metadata_snapshot();
    let controller_id = broker
        .raft
        .leader_id()
        .map(|id| id as i32)
        .unwrap_or(broker.config.broker_id);
    let brokers: Vec<DescribeClusterBroker> = meta
        .brokers
        .values()
        .filter(|b| b.alive)
        .map(|b| {
            DescribeClusterBroker::default()
                .with_broker_id(b.broker_id.into())
                .with_host(StrBytes::from_string(b.host.clone()))
                .with_port(b.port)
                .with_rack(b.rack.as_ref().map(|r| StrBytes::from_string(r.clone())))
                .with_is_fenced(!b.alive)
        })
        .collect();

    DescribeClusterResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_endpoint_type(1)
        .with_cluster_id(StrBytes::from_string(meta.cluster_id.clone()))
        .with_controller_id(controller_id.into())
        .with_brokers(brokers)
        .with_cluster_authorized_operations(-2147483648)
}

pub fn handle_describe_log_dirs(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    req: DescribeLogDirsRequest,
) -> DescribeLogDirsResponse {
    let filter: Option<BTreeMap<String, Vec<i32>>> = req.topics.map(|ts| {
        ts.into_iter()
            .map(|t| (t.topic.as_str().to_string(), t.partitions))
            .collect()
    });

    let mut by_topic: BTreeMap<String, Vec<DescribeLogDirsPartition>> = BTreeMap::new();
    for entry in broker.logs.iter() {
        let (topic, pid) = entry.key();
        if let Some(ref f) = filter {
            let Some(parts) = f.get(topic) else { continue };
            if !parts.is_empty() && !parts.contains(pid) {
                continue;
            }
        }
        let log = entry.value();
        let lag = (log.log_end_offset() - log.high_watermark()).max(0);
        by_topic.entry(topic.clone()).or_default().push(
            DescribeLogDirsPartition::default()
                .with_partition_index(*pid)
                .with_partition_size(log.size_bytes() as i64)
                .with_offset_lag(lag)
                .with_is_future_key(false),
        );
    }

    let topics = by_topic
        .into_iter()
        .map(|(name, partitions)| {
            DescribeLogDirsTopic::default()
                .with_name(TopicName::from(StrBytes::from_string(name)))
                .with_partitions(partitions)
        })
        .collect();

    let dir_str = broker.config.data_dir.to_string_lossy().to_string();
    DescribeLogDirsResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_results(vec![
            DescribeLogDirsResult::default()
                .with_error_code(0)
                .with_log_dir(StrBytes::from_string(dir_str))
                .with_topics(topics)
                .with_total_bytes(-1)
                .with_usable_bytes(-1),
        ])
}

pub fn handle_describe_quorum(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    _req: DescribeQuorumRequest,
) -> DescribeQuorumResponse {
    let q = broker.raft.quorum_info();
    let voters = q
        .voters
        .into_iter()
        .map(|v| {
            QuorumReplicaState::default()
                .with_replica_id(v.replica_id.into())
                .with_log_end_offset(v.log_end_offset)
                .with_last_fetch_timestamp(-1)
                .with_last_caught_up_timestamp(-1)
        })
        .collect();
    let observers = q
        .observers
        .into_iter()
        .map(|o| {
            QuorumReplicaState::default()
                .with_replica_id(o.replica_id.into())
                .with_log_end_offset(o.log_end_offset)
                .with_last_fetch_timestamp(-1)
                .with_last_caught_up_timestamp(-1)
        })
        .collect();

    DescribeQuorumResponse::default()
        .with_error_code(0)
        .with_topics(vec![
            QuorumTopicData::default()
                .with_topic_name(TopicName::from(StrBytes::from_static_str(
                    "__cluster_metadata",
                )))
                .with_partitions(vec![
                    QuorumPartitionData::default()
                        .with_partition_index(0)
                        .with_error_code(0)
                        .with_leader_id(q.leader_id.into())
                        .with_leader_epoch(q.leader_epoch)
                        .with_high_watermark(q.high_watermark)
                        .with_current_voters(voters)
                        .with_observers(observers),
                ]),
        ])
}

pub fn handle_describe_topic_partitions(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DescribeTopicPartitionsRequest,
) -> DescribeTopicPartitionsResponse {
    let meta = broker.metadata_snapshot();
    let mut topics = Vec::new();
    let requested: Vec<String> = if req.topics.is_empty() {
        meta.topics
            .values()
            .filter(|t| !t.is_internal)
            .map(|t| t.name.clone())
            .collect()
    } else {
        req.topics
            .into_iter()
            .map(|t| t.name.as_str().to_string())
            .collect()
    };

    for tname in requested {
        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            &tname,
            AclOperation::Describe,
        ) {
            topics.push(
                DescribeTopicPartitionsResponseTopic::default()
                    .with_error_code(ResponseError::TopicAuthorizationFailed.code())
                    .with_name(Some(TopicName::from(StrBytes::from_string(tname)))),
            );
            continue;
        }
        if let Some(t) = meta.topics.get(&tname) {
            let parts = t
                .partitions
                .values()
                .map(|p| {
                    DescribeTopicPartitionsResponsePartition::default()
                        .with_error_code(0)
                        .with_partition_index(p.partition_id)
                        .with_leader_id(p.leader.into())
                        .with_leader_epoch(p.leader_epoch)
                        .with_replica_nodes(p.replicas.iter().copied().map(Into::into).collect())
                        .with_isr_nodes(p.isr.iter().copied().map(Into::into).collect())
                        .with_eligible_leader_replicas(Some(Vec::new()))
                        .with_last_known_elr(Some(Vec::new()))
                        .with_offline_replicas(
                            p.offline_replicas.iter().copied().map(Into::into).collect(),
                        )
                })
                .collect();
            topics.push(
                DescribeTopicPartitionsResponseTopic::default()
                    .with_error_code(0)
                    .with_name(Some(TopicName::from(StrBytes::from_string(t.name.clone()))))
                    .with_topic_id(t.topic_id)
                    .with_is_internal(t.is_internal)
                    .with_partitions(parts)
                    .with_topic_authorized_operations(-2147483648),
            );
        } else {
            topics.push(
                DescribeTopicPartitionsResponseTopic::default()
                    .with_error_code(ResponseError::UnknownTopicOrPartition.code())
                    .with_name(Some(TopicName::from(StrBytes::from_string(tname)))),
            );
        }
    }

    DescribeTopicPartitionsResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topics)
}

pub async fn handle_elect_leaders(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: ElectLeadersRequest,
) -> ElectLeadersResponse {
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::Alter,
    ) {
        return ElectLeadersResponse::default()
            .with_error_code(ResponseError::ClusterAuthorizationFailed.code());
    }

    let meta = broker.metadata_snapshot();
    let unclean = req.election_type == 1;
    let targets: Vec<(String, Vec<i32>)> = match req.topic_partitions {
        Some(list) => list
            .into_iter()
            .map(|t| (t.topic.as_str().to_string(), t.partitions))
            .collect(),
        None => meta
            .topics
            .values()
            .map(|t| (t.name.clone(), t.partitions.keys().copied().collect()))
            .collect(),
    };

    let mut results = Vec::new();
    for (tname, pids) in targets {
        let mut pres = Vec::new();
        for pid in pids {
            let Some(pmeta) = meta.topics.get(&tname).and_then(|t| t.partitions.get(&pid)) else {
                pres.push(
                    PartitionResult::default()
                        .with_partition_id(pid)
                        .with_error_code(ResponseError::UnknownTopicOrPartition.code()),
                );
                continue;
            };
            let preferred = pmeta.replicas.first().copied().unwrap_or(pmeta.leader);
            let candidate = if pmeta.isr.contains(&preferred)
                && meta
                    .brokers
                    .get(&preferred)
                    .map(|b| b.alive)
                    .unwrap_or(false)
            {
                Some(preferred)
            } else if unclean {
                pmeta
                    .replicas
                    .iter()
                    .copied()
                    .find(|id| meta.brokers.get(id).map(|b| b.alive).unwrap_or(false))
            } else {
                pmeta
                    .isr
                    .iter()
                    .copied()
                    .find(|id| meta.brokers.get(id).map(|b| b.alive).unwrap_or(false))
            };

            let code = match candidate {
                None => ResponseError::EligibleLeadersNotAvailable.code(),
                Some(new_leader) if new_leader == pmeta.leader => {
                    ResponseError::ElectionNotNeeded.code()
                }
                Some(new_leader) => {
                    match broker
                        .raft
                        .apply(MetadataCommand::UpdatePartitionState {
                            topic: tname.clone(),
                            partition: pid,
                            leader: new_leader,
                            leader_epoch: pmeta.leader_epoch + 1,
                            replicas: pmeta.replicas.clone(),
                            isr: pmeta.isr.clone(),
                            offline_replicas: pmeta.offline_replicas.clone(),
                            adding_replicas: pmeta.adding_replicas.clone(),
                            removing_replicas: pmeta.removing_replicas.clone(),
                        })
                        .await
                    {
                        Ok(_) => 0,
                        Err(_) => ResponseError::UnknownServerError.code(),
                    }
                }
            };
            pres.push(
                PartitionResult::default()
                    .with_partition_id(pid)
                    .with_error_code(code),
            );
        }
        results.push(
            ReplicaElectionResult::default()
                .with_topic(TopicName::from(StrBytes::from_string(tname)))
                .with_partition_result(pres),
        );
    }

    ElectLeadersResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_replica_election_results(results)
}

pub async fn handle_alter_partition_reassignments(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: AlterPartitionReassignmentsRequest,
) -> AlterPartitionReassignmentsResponse {
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::Alter,
    ) {
        return AlterPartitionReassignmentsResponse::default()
            .with_error_code(ResponseError::ClusterAuthorizationFailed.code());
    }

    let meta = broker.metadata_snapshot();
    let mut responses = Vec::with_capacity(req.topics.len());
    for t in req.topics {
        let tname = t.name.as_str();
        let mut pres = Vec::with_capacity(t.partitions.len());
        for p in t.partitions {
            let Some(pmeta) = meta
                .topics
                .get(tname)
                .and_then(|tm| tm.partitions.get(&p.partition_index))
            else {
                pres.push(
                    ReassignablePartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(ResponseError::UnknownTopicOrPartition.code()),
                );
                continue;
            };
            let code = if let Some(new_reps) = p.replicas {
                let ids: Vec<i32> = new_reps.into_iter().map(|b| b.0).collect();
                let mut seen = std::collections::HashSet::new();
                let has_dups = ids.iter().any(|id| !seen.insert(*id));
                if ids.is_empty() || has_dups || ids.iter().any(|id| !meta.brokers.contains_key(id))
                {
                    ResponseError::InvalidReplicaAssignment.code()
                } else {
                    // KIP-455 two-phase reassignment:
                    // - If all target replicas are already in ISR, complete immediately (preserving
                    //   current leader if it stays in target, otherwise moving to target[0]).
                    // - Otherwise keep current leader and ISR intact, expand `replicas` to the
                    //   union(target, old_replicas), and track adding/removing replicas until
                    //   every target replica catches up into ISR.
                    let old_replicas: Vec<i32> = pmeta
                        .replicas
                        .iter()
                        .copied()
                        .filter(|r| !pmeta.adding_replicas.contains(r))
                        .collect();
                    let adding: Vec<i32> = ids
                        .iter()
                        .copied()
                        .filter(|r| !old_replicas.contains(r))
                        .collect();
                    let removing: Vec<i32> = old_replicas
                        .iter()
                        .copied()
                        .filter(|r| !ids.contains(r))
                        .collect();
                    let all_target_in_isr = ids.iter().all(|r| pmeta.isr.contains(r));

                    let (
                        new_leader,
                        new_epoch,
                        final_replicas,
                        final_isr,
                        final_adding,
                        final_removing,
                    ) = if all_target_in_isr {
                        let leader = if ids.contains(&pmeta.leader) {
                            pmeta.leader
                        } else {
                            ids[0]
                        };
                        let epoch = if leader != pmeta.leader {
                            pmeta.leader_epoch + 1
                        } else {
                            pmeta.leader_epoch
                        };
                        let isr: Vec<i32> = pmeta
                            .isr
                            .iter()
                            .copied()
                            .filter(|r| ids.contains(r))
                            .collect();
                        (leader, epoch, ids, isr, vec![], vec![])
                    } else {
                        let mut union_replicas = ids.clone();
                        for &r in &removing {
                            if !union_replicas.contains(&r) {
                                union_replicas.push(r);
                            }
                        }
                        (
                            pmeta.leader,
                            pmeta.leader_epoch,
                            union_replicas,
                            pmeta.isr.clone(),
                            adding,
                            removing,
                        )
                    };

                    let final_offline: Vec<i32> = pmeta
                        .offline_replicas
                        .iter()
                        .copied()
                        .filter(|r| final_replicas.contains(r))
                        .collect();

                    match broker
                        .raft
                        .apply(MetadataCommand::UpdatePartitionState {
                            topic: tname.to_string(),
                            partition: p.partition_index,
                            leader: new_leader,
                            leader_epoch: new_epoch,
                            replicas: final_replicas,
                            isr: final_isr,
                            offline_replicas: final_offline,
                            adding_replicas: final_adding,
                            removing_replicas: final_removing,
                        })
                        .await
                    {
                        Ok(_) => {
                            broker.reconcile_local_replicas();
                            0
                        }
                        Err(_) => ResponseError::UnknownServerError.code(),
                    }
                }
            } else if !pmeta.adding_replicas.is_empty() || !pmeta.removing_replicas.is_empty() {
                // Cancel ongoing reassignment: revert to original replica set.
                let original_replicas: Vec<i32> = pmeta
                    .replicas
                    .iter()
                    .copied()
                    .filter(|r| !pmeta.adding_replicas.contains(r))
                    .collect();
                let final_isr: Vec<i32> = pmeta
                    .isr
                    .iter()
                    .copied()
                    .filter(|r| original_replicas.contains(r))
                    .collect();
                let final_offline: Vec<i32> = pmeta
                    .offline_replicas
                    .iter()
                    .copied()
                    .filter(|r| original_replicas.contains(r))
                    .collect();
                match broker
                    .raft
                    .apply(MetadataCommand::UpdatePartitionState {
                        topic: tname.to_string(),
                        partition: p.partition_index,
                        leader: pmeta.leader,
                        leader_epoch: pmeta.leader_epoch,
                        replicas: original_replicas,
                        isr: final_isr,
                        offline_replicas: final_offline,
                        adding_replicas: vec![],
                        removing_replicas: vec![],
                    })
                    .await
                {
                    Ok(_) => {
                        broker.reconcile_local_replicas();
                        0
                    }
                    Err(_) => ResponseError::UnknownServerError.code(),
                }
            } else {
                ResponseError::NoReassignmentInProgress.code()
            };
            pres.push(
                ReassignablePartitionResponse::default()
                    .with_partition_index(p.partition_index)
                    .with_error_code(code),
            );
        }
        responses.push(
            ReassignableTopicResponse::default()
                .with_name(t.name)
                .with_partitions(pres),
        );
    }

    AlterPartitionReassignmentsResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_responses(responses)
}

pub fn handle_list_partition_reassignments(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    _req: ListPartitionReassignmentsRequest,
) -> ListPartitionReassignmentsResponse {
    let meta = broker.metadata_snapshot();
    let mut topics = Vec::new();
    for t in meta.topics.values() {
        let ongoing: Vec<OngoingPartitionReassignment> = t
            .partitions
            .values()
            .filter(|p| !p.adding_replicas.is_empty() || !p.removing_replicas.is_empty())
            .map(|p| {
                OngoingPartitionReassignment::default()
                    .with_partition_index(p.partition_id)
                    .with_replicas(p.replicas.iter().copied().map(Into::into).collect())
                    .with_adding_replicas(
                        p.adding_replicas.iter().copied().map(Into::into).collect(),
                    )
                    .with_removing_replicas(
                        p.removing_replicas
                            .iter()
                            .copied()
                            .map(Into::into)
                            .collect(),
                    )
            })
            .collect();
        if !ongoing.is_empty() {
            topics.push(
                OngoingTopicReassignment::default()
                    .with_name(TopicName::from(StrBytes::from_string(t.name.clone())))
                    .with_partitions(ongoing),
            );
        }
    }

    ListPartitionReassignmentsResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_topics(topics)
}

pub fn handle_describe_client_quotas(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: DescribeClientQuotasRequest,
) -> DescribeClientQuotasResponse {
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::DescribeConfigs,
    ) {
        return DescribeClientQuotasResponse::default()
            .with_error_code(ResponseError::ClusterAuthorizationFailed.code());
    }
    let meta = broker.metadata_snapshot();
    let entries: Vec<DescQuotaEntryData> = meta
        .client_quotas
        .iter()
        .filter(|q| {
            if req.components.is_empty() {
                return true;
            }
            let all_match = req
                .components
                .iter()
                .all(|c| q.entity.contains_key(c.entity_type.as_str()));
            if req.strict {
                all_match && q.entity.len() == req.components.len()
            } else {
                all_match
            }
        })
        .map(|q| {
            let entity = q
                .entity
                .iter()
                .map(|(k, v)| {
                    DescQuotaEntityData::default()
                        .with_entity_type(StrBytes::from_string(k.clone()))
                        .with_entity_name(v.as_ref().map(|s| StrBytes::from_string(s.clone())))
                })
                .collect();
            let values = q
                .values
                .iter()
                .map(|(k, &v)| {
                    ValueData::default()
                        .with_key(StrBytes::from_string(k.clone()))
                        .with_value(v)
                })
                .collect();
            DescQuotaEntryData::default()
                .with_entity(entity)
                .with_values(values)
        })
        .collect();

    DescribeClientQuotasResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_entries(Some(entries))
}

pub async fn handle_alter_client_quotas(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: AlterClientQuotasRequest,
) -> AlterClientQuotasResponse {
    let authorized = broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Cluster,
        "kafka-cluster",
        AclOperation::AlterConfigs,
    );

    let mut entries = Vec::with_capacity(req.entries.len());
    for e in req.entries {
        let mut entity_map = BTreeMap::new();
        let resp_entity: Vec<AlterQuotaEntityData> = e
            .entity
            .iter()
            .map(|ed| {
                entity_map.insert(
                    ed.entity_type.as_str().to_string(),
                    ed.entity_name.as_ref().map(|s| s.as_str().to_string()),
                );
                AlterQuotaEntityData::default()
                    .with_entity_type(ed.entity_type.clone())
                    .with_entity_name(ed.entity_name.clone())
            })
            .collect();

        if !authorized {
            entries.push(
                AlterQuotaEntryData::default()
                    .with_error_code(ResponseError::ClusterAuthorizationFailed.code())
                    .with_entity(resp_entity),
            );
            continue;
        }

        let mut updates = BTreeMap::new();
        for op in e.ops {
            let key = op.key.as_str().to_string();
            if op.remove {
                updates.insert(key, None);
            } else {
                updates.insert(key, Some(op.value));
            }
        }

        let code = if req.validate_only {
            0
        } else {
            match broker
                .raft
                .apply(MetadataCommand::AlterClientQuota {
                    entity: entity_map,
                    updates,
                })
                .await
            {
                Ok(_) => 0,
                Err(_) => ResponseError::UnknownServerError.code(),
            }
        };

        entries.push(
            AlterQuotaEntryData::default()
                .with_error_code(code)
                .with_entity(resp_entity),
        );
    }

    AlterClientQuotasResponse::default()
        .with_throttle_time_ms(0)
        .with_entries(entries)
}
