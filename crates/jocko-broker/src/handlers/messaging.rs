use crate::broker::BrokerState;
use crate::fetch_session::{CachedFetchPartition, FetchPartitionKey};
use crate::handlers::RequestContext;
use crate::protocol_versions::advertised_api_versions;
use bytes::Bytes;
use jocko_security::{AclOperation, ResourceType};
use jocko_storage::IsolationLevel;
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::fetch_response::{
    AbortedTransaction as WireAbortedTxn, FetchableTopicResponse, PartitionData,
};
use kafka_protocol::messages::list_offsets_response::{
    ListOffsetsPartitionResponse, ListOffsetsTopicResponse,
};
use kafka_protocol::messages::metadata_response::{
    MetadataResponseBroker, MetadataResponsePartition, MetadataResponseTopic,
};
use kafka_protocol::messages::offset_for_leader_epoch_response::{
    EpochEndOffset, OffsetForLeaderTopicResult,
};
use kafka_protocol::messages::produce_response::{PartitionProduceResponse, TopicProduceResponse};
use kafka_protocol::messages::{
    ApiVersionsRequest, ApiVersionsResponse, FetchRequest, FetchResponse, ListOffsetsRequest,
    ListOffsetsResponse, MetadataRequest, MetadataResponse, OffsetForLeaderEpochRequest,
    OffsetForLeaderEpochResponse, ProduceRequest, ProduceResponse, TopicName,
};
use kafka_protocol::protocol::StrBytes;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use tokio::time::{Duration, Instant};
use uuid::Uuid;

pub fn handle_api_versions(_ctx: &RequestContext, _req: ApiVersionsRequest) -> ApiVersionsResponse {
    ApiVersionsResponse::default()
        .with_error_code(0)
        .with_api_keys(advertised_api_versions())
        .with_throttle_time_ms(0)
        .with_finalized_features_epoch(0)
}

pub async fn handle_metadata(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: MetadataRequest,
) -> MetadataResponse {
    let mut meta = broker.metadata_snapshot();

    // Auto-create requested missing topics when enabled by both request and broker config.
    let allow_auto = req.allow_auto_topic_creation && broker.config.auto_create_topics_enable;
    if allow_auto && let Some(ref req_topics) = req.topics {
        for rt in req_topics {
            if let Some(ref name) = rt.name {
                let name_str = name.as_str();
                if !name_str.is_empty()
                    && !meta.topics.contains_key(name_str)
                    && broker.authorize(
                        &ctx.principal,
                        &ctx.client_host,
                        ResourceType::Topic,
                        name_str,
                        AclOperation::Create,
                    )
                {
                    let _ = broker
                        .create_topic(
                            name_str,
                            broker.config.default_num_partitions,
                            broker.config.default_replication_factor,
                            BTreeMap::new(),
                            BTreeMap::new(),
                            name_str.starts_with("__"),
                            false,
                        )
                        .await;
                }
            }
        }
        meta = broker.metadata_snapshot();
    }

    let brokers: Vec<MetadataResponseBroker> = meta
        .live_brokers()
        .into_iter()
        .map(|b| {
            MetadataResponseBroker::default()
                .with_node_id(b.broker_id.into())
                .with_host(StrBytes::from_string(b.host.clone()))
                .with_port(b.port)
                .with_rack(b.rack.as_ref().map(|r| StrBytes::from_string(r.clone())))
        })
        .collect();

    let controller_id = broker
        .raft
        .leader_id()
        .map(|id| id as i32)
        .unwrap_or(broker.config.broker_id);

    let mut topic_responses = Vec::new();
    let request_all = match &req.topics {
        None => true,
        Some(list) => list.is_empty() && ctx.api_version == 0,
    };

    if request_all {
        for t in meta.topics.values() {
            if t.is_internal {
                continue;
            }
            if !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Topic,
                &t.name,
                AclOperation::Describe,
            ) {
                continue;
            }
            topic_responses.push(build_metadata_topic(
                t,
                req.include_topic_authorized_operations,
            ));
        }
    } else if let Some(req_topics) = req.topics {
        for rt in req_topics {
            let found = if let Some(ref name) = rt.name {
                meta.topics.get(name.as_str())
            } else if !rt.topic_id.is_nil() {
                meta.topic_by_id(&rt.topic_id)
            } else {
                None
            };

            match found {
                Some(t) => {
                    if !broker.authorize(
                        &ctx.principal,
                        &ctx.client_host,
                        ResourceType::Topic,
                        &t.name,
                        AclOperation::Describe,
                    ) {
                        topic_responses.push(
                            MetadataResponseTopic::default()
                                .with_error_code(ResponseError::TopicAuthorizationFailed.code())
                                .with_name(Some(TopicName::from(StrBytes::from_string(
                                    t.name.clone(),
                                ))))
                                .with_topic_id(t.topic_id),
                        );
                    } else {
                        topic_responses.push(build_metadata_topic(
                            t,
                            req.include_topic_authorized_operations,
                        ));
                    }
                }
                None => {
                    let err_code = if rt.name.is_none() && !rt.topic_id.is_nil() {
                        ResponseError::UnknownTopicId.code()
                    } else {
                        ResponseError::UnknownTopicOrPartition.code()
                    };
                    topic_responses.push(
                        MetadataResponseTopic::default()
                            .with_error_code(err_code)
                            .with_name(rt.name)
                            .with_topic_id(rt.topic_id),
                    );
                }
            }
        }
    }

    MetadataResponse::default()
        .with_throttle_time_ms(0)
        .with_brokers(brokers)
        .with_cluster_id(Some(StrBytes::from_string(meta.cluster_id)))
        .with_controller_id(controller_id.into())
        .with_topics(topic_responses)
        .with_cluster_authorized_operations(-2147483648)
}

fn build_metadata_topic(
    t: &jocko_raft::TopicMetadata,
    _include_ops: bool,
) -> MetadataResponseTopic {
    let partitions: Vec<MetadataResponsePartition> = t
        .partitions
        .values()
        .map(|p| {
            MetadataResponsePartition::default()
                .with_error_code(if p.leader < 0 {
                    ResponseError::LeaderNotAvailable.code()
                } else {
                    0
                })
                .with_partition_index(p.partition_id)
                .with_leader_id(p.leader.into())
                .with_leader_epoch(p.leader_epoch)
                .with_replica_nodes(p.replicas.iter().copied().map(Into::into).collect())
                .with_isr_nodes(p.isr.iter().copied().map(Into::into).collect())
                .with_offline_replicas(p.offline_replicas.iter().copied().map(Into::into).collect())
        })
        .collect();

    MetadataResponseTopic::default()
        .with_error_code(0)
        .with_name(Some(TopicName::from(StrBytes::from_string(t.name.clone()))))
        .with_topic_id(t.topic_id)
        .with_is_internal(t.is_internal)
        .with_partitions(partitions)
        .with_topic_authorized_operations(-2147483648)
}

pub async fn handle_produce(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: ProduceRequest,
) -> ProduceResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;
    let acks = req.acks;
    let timeout_ms = req.timeout_ms.clamp(100, 60_000) as u64;

    // Optional transactional_id ACL check.
    let txn_auth_ok = if let Some(ref txn_id) = req.transactional_id {
        broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::TransactionalId,
            txn_id.as_str(),
            AclOperation::Write,
        )
    } else {
        true
    };

    let mut total_bytes = 0usize;
    let mut topic_responses = Vec::with_capacity(req.topic_data.len());
    // Track replicated writes awaiting ISR catch-up when acks == -1.
    let mut pending_acks: Vec<(usize, usize, String, i32, i64, i32)> = Vec::new();

    for (t_idx, topic_data) in req.topic_data.into_iter().enumerate() {
        let resolved_name =
            broker.resolve_topic_name(topic_data.name.as_str(), topic_data.topic_id);
        let Some(topic_name) = resolved_name else {
            let part_resps = topic_data
                .partition_data
                .into_iter()
                .map(|p| {
                    PartitionProduceResponse::default()
                        .with_index(p.index)
                        .with_error_code(ResponseError::UnknownTopicId.code())
                        .with_base_offset(-1)
                        .with_log_append_time_ms(-1)
                        .with_log_start_offset(-1)
                })
                .collect();
            topic_responses.push(
                TopicProduceResponse::default()
                    .with_name(topic_data.name)
                    .with_topic_id(topic_data.topic_id)
                    .with_partition_responses(part_resps),
            );
            continue;
        };

        let topic_authorized = broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            &topic_name,
            AclOperation::Write,
        );

        let topic_meta = meta.topics.get(&topic_name);
        let log_cfg = broker.effective_log_config(&topic_name);
        let mut part_responses = Vec::with_capacity(topic_data.partition_data.len());

        for (p_idx, pdata) in topic_data.partition_data.into_iter().enumerate() {
            if !txn_auth_ok {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::TransactionalIdAuthorizationFailed,
                ));
                continue;
            }
            if !topic_authorized {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::TopicAuthorizationFailed,
                ));
                continue;
            }
            let Some(tmeta) = topic_meta else {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::UnknownTopicOrPartition,
                ));
                continue;
            };
            let Some(pmeta) = tmeta.partitions.get(&pdata.index) else {
                part_responses.push(produce_err(
                    pdata.index,
                    ResponseError::UnknownTopicOrPartition,
                ));
                continue;
            };
            if pmeta.leader != my_id {
                part_responses.push(produce_err(pdata.index, ResponseError::NotLeaderOrFollower));
                continue;
            }
            if acks == -1 && (pmeta.isr.len() as i32) < log_cfg.min_insync_replicas {
                part_responses.push(produce_err(pdata.index, ResponseError::NotEnoughReplicas));
                continue;
            }

            let raw = pdata.records.unwrap_or_default();
            total_bytes += raw.len();

            let log = match broker.open_or_get_log(&topic_name, pdata.index) {
                Ok(l) => l,
                Err(_) => {
                    part_responses.push(produce_err(pdata.index, ResponseError::KafkaStorageError));
                    continue;
                }
            };

            let single_isr = pmeta.isr.len() <= 1;
            match log.append_client_batches(&raw, pmeta.leader_epoch, single_isr) {
                Ok(res) => {
                    broker
                        .metrics
                        .produce_records_total
                        .inc_by(res.record_count.max(0) as u64);
                    broker.metrics.produce_bytes_total.inc_by(raw.len() as u64);

                    let target_leo = res.last_offset + 1;
                    if acks == -1 && !single_isr && !res.duplicate {
                        pending_acks.push((
                            t_idx,
                            p_idx,
                            topic_name.clone(),
                            pdata.index,
                            target_leo,
                            log_cfg.min_insync_replicas,
                        ));
                    }

                    part_responses.push(
                        PartitionProduceResponse::default()
                            .with_index(pdata.index)
                            .with_error_code(0)
                            .with_base_offset(res.base_offset)
                            .with_log_append_time_ms(res.log_append_time)
                            .with_log_start_offset(res.log_start_offset),
                    );
                }
                Err(e) => {
                    part_responses.push(produce_err(pdata.index, e.to_kafka_error()));
                }
            }
        }

        let tid = topic_meta
            .map(|t| t.topic_id)
            .unwrap_or(topic_data.topic_id);
        topic_responses.push(
            TopicProduceResponse::default()
                .with_name(TopicName::from(StrBytes::from_string(topic_name)))
                .with_topic_id(tid)
                .with_partition_responses(part_responses),
        );
    }

    // Wait for ISR replication on `acks = -1` replicated partitions until HW reaches target LEO or timeout.
    if !pending_acks.is_empty() {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        for (t_idx, p_idx, topic_name, pid, target_leo, min_isr) in pending_acks {
            let Ok(log) = broker.open_or_get_log(&topic_name, pid) else {
                continue;
            };
            let notify = log.notifier();
            loop {
                if log.high_watermark() >= target_leo {
                    break;
                }
                let isr_len = broker.raft.with_metadata(|m| {
                    m.topics
                        .get(&topic_name)
                        .and_then(|t| t.partitions.get(&pid))
                        .map(|p| p.isr.len() as i32)
                        .unwrap_or(0)
                });
                if isr_len < min_isr {
                    topic_responses[t_idx].partition_responses[p_idx].error_code =
                        ResponseError::NotEnoughReplicasAfterAppend.code();
                    break;
                }
                if isr_len <= 1 {
                    log.set_high_watermark(target_leo);
                    break;
                }
                let now = Instant::now();
                if now >= deadline {
                    topic_responses[t_idx].partition_responses[p_idx].error_code =
                        ResponseError::RequestTimedOut.code();
                    break;
                }
                let _ = tokio::time::timeout(deadline - now, notify.notified()).await;
            }
        }
    }

    let throttle_ms = broker.quotas.record_and_throttle(
        &meta.client_quotas,
        &ctx.principal.name,
        &ctx.client_id,
        "producer_byte_rate",
        total_bytes,
    );

    ProduceResponse::default()
        .with_responses(topic_responses)
        .with_throttle_time_ms(throttle_ms)
}

fn produce_err(index: i32, err: ResponseError) -> PartitionProduceResponse {
    PartitionProduceResponse::default()
        .with_index(index)
        .with_error_code(err.code())
        .with_base_offset(-1)
        .with_log_append_time_ms(-1)
        .with_log_start_offset(-1)
}

pub async fn handle_fetch(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: FetchRequest,
) -> FetchResponse {
    let replica_id = if ctx.api_version >= 15 {
        req.replica_state.replica_id.0
    } else {
        req.replica_id.0
    };
    let is_follower = replica_id >= 0;
    let isolation = IsolationLevel::from_i8(req.isolation_level);
    let max_bytes = if req.max_bytes > 0 {
        req.max_bytes as usize
    } else {
        10 * 1024 * 1024
    };
    let min_bytes = req.min_bytes.max(1) as usize;
    let max_wait_ms = req.max_wait_ms.clamp(0, 30_000) as u64;

    // Flatten requested partitions and resolve KIP-227 fetch session (for client fetches).
    let mut requested_list = Vec::new();
    for topic in &req.topics {
        let resolved_name = broker
            .resolve_topic_name(topic.topic.as_str(), topic.topic_id)
            .unwrap_or_else(|| topic.topic.as_str().to_string());
        for part in &topic.partitions {
            requested_list.push((
                FetchPartitionKey {
                    topic: resolved_name.clone(),
                    topic_id: topic.topic_id,
                    partition: part.partition,
                },
                CachedFetchPartition {
                    fetch_offset: part.fetch_offset,
                    current_leader_epoch: part.current_leader_epoch,
                    log_start_offset: part.log_start_offset,
                    partition_max_bytes: part.partition_max_bytes,
                },
            ));
        }
    }

    let forgotten: Vec<FetchPartitionKey> = req
        .forgotten_topics_data
        .iter()
        .flat_map(|ft| {
            let name = broker
                .resolve_topic_name(ft.topic.as_str(), ft.topic_id)
                .unwrap_or_else(|| ft.topic.as_str().to_string());
            ft.partitions.iter().map(move |&p| FetchPartitionKey {
                topic: name.clone(),
                topic_id: ft.topic_id,
                partition: p,
            })
        })
        .collect();

    let (session_id, is_incremental, effective_partitions) = if !is_follower && ctx.api_version >= 7
    {
        match broker.fetch_sessions.process(
            req.session_id,
            req.session_epoch,
            requested_list,
            &forgotten,
        ) {
            Ok(resolved) => (
                resolved.session_id,
                resolved.is_incremental,
                resolved.partitions,
            ),
            Err(err) => {
                return FetchResponse::default()
                    .with_error_code(err.code())
                    .with_session_id(0);
            }
        }
    } else {
        (0, false, requested_list)
    };

    // Perform first read attempt.
    let (mut responses, mut total_record_bytes, mut has_error, waiters) = execute_fetch_pass(
        broker,
        ctx,
        &effective_partitions,
        isolation,
        is_follower,
        max_bytes,
        replica_id,
    );

    // Fetch Purgatory: if bytes < min_bytes and no errors and max_wait_ms > 0, await partition notify.
    if total_record_bytes < min_bytes && !has_error && max_wait_ms > 0 && !waiters.is_empty() {
        let deadline = Instant::now() + Duration::from_millis(max_wait_ms);
        loop {
            let now = Instant::now();
            if now >= deadline {
                break;
            }
            let remaining = deadline - now;
            // Await any single partition notifier (or short poll when multiple partitions).
            let woke = if waiters.len() == 1 {
                tokio::time::timeout(remaining, waiters[0].notified())
                    .await
                    .is_ok()
            } else {
                let mut futs = Vec::with_capacity(waiters.len());
                for w in &waiters {
                    futs.push(Box::pin(w.notified()));
                }
                tokio::time::timeout(remaining, futures::future::select_all(futs))
                    .await
                    .is_ok()
            };
            if !woke {
                break;
            }
            let pass = execute_fetch_pass(
                broker,
                ctx,
                &effective_partitions,
                isolation,
                is_follower,
                max_bytes,
                replica_id,
            );
            responses = pass.0;
            total_record_bytes = pass.1;
            has_error = pass.2;
            if total_record_bytes >= min_bytes || has_error {
                break;
            }
        }
    }

    // For incremental fetch sessions (KIP-227), omit unchanged empty/error-free partitions.
    if is_incremental {
        responses.retain_mut(|t| {
            t.partitions.retain(|p| {
                p.error_code != 0 || p.records.as_ref().map(|r| !r.is_empty()).unwrap_or(false)
            });
            !t.partitions.is_empty()
        });
    }

    broker
        .metrics
        .fetch_bytes_total
        .inc_by(total_record_bytes as u64);

    let throttle_ms = if is_follower {
        0
    } else {
        let meta = broker.metadata_snapshot();
        broker.quotas.record_and_throttle(
            &meta.client_quotas,
            &ctx.principal.name,
            &ctx.client_id,
            "consumer_byte_rate",
            total_record_bytes,
        )
    };

    FetchResponse::default()
        .with_throttle_time_ms(throttle_ms)
        .with_error_code(0)
        .with_session_id(session_id)
        .with_responses(responses)
}

#[allow(clippy::too_many_arguments)]
fn execute_fetch_pass(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    partitions: &[(FetchPartitionKey, CachedFetchPartition)],
    isolation: IsolationLevel,
    is_follower: bool,
    max_bytes: usize,
    replica_id: i32,
) -> (
    Vec<FetchableTopicResponse>,
    usize,
    bool,
    Vec<Arc<tokio::sync::Notify>>,
) {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;

    // Group response partitions by (topic_name, topic_id) preserving order.
    let mut topic_order: Vec<(String, Uuid)> = Vec::new();
    let mut seen_topics: HashSet<(String, Uuid)> = HashSet::new();
    let mut grouped: BTreeMap<(String, Uuid), Vec<PartitionData>> = BTreeMap::new();
    let mut total_bytes = 0usize;
    let mut has_error = false;
    let mut waiters: Vec<Arc<tokio::sync::Notify>> = Vec::new();

    for (key, fpart) in partitions {
        let (topic_name, topic_id, tmeta_opt) = if !key.topic.is_empty() {
            let tm = meta.topics.get(&key.topic);
            let tid = tm.map(|t| t.topic_id).unwrap_or(key.topic_id);
            (key.topic.clone(), tid, tm)
        } else if !key.topic_id.is_nil() {
            if let Some(tm) = meta.topic_by_id(&key.topic_id) {
                (tm.name.clone(), tm.topic_id, Some(tm))
            } else {
                (String::new(), key.topic_id, None)
            }
        } else {
            (String::new(), Uuid::nil(), None)
        };

        let group_key = (topic_name.clone(), topic_id);
        if seen_topics.insert(group_key.clone()) {
            topic_order.push(group_key.clone());
        }

        let pdata = if !is_follower
            && !topic_name.is_empty()
            && !broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::Topic,
                &topic_name,
                AclOperation::Read,
            ) {
            has_error = true;
            fetch_part_err(key.partition, ResponseError::TopicAuthorizationFailed)
        } else if let Some(tmeta) = tmeta_opt {
            if let Some(pmeta) = tmeta.partitions.get(&key.partition) {
                if pmeta.leader != my_id {
                    has_error = true;
                    fetch_part_err(key.partition, ResponseError::NotLeaderOrFollower)
                } else if fpart.current_leader_epoch >= 0
                    && fpart.current_leader_epoch < pmeta.leader_epoch
                {
                    has_error = true;
                    fetch_part_err(key.partition, ResponseError::FencedLeaderEpoch)
                } else if fpart.current_leader_epoch > pmeta.leader_epoch {
                    has_error = true;
                    fetch_part_err(key.partition, ResponseError::UnknownLeaderEpoch)
                } else if let Ok(log) = broker.open_or_get_log(&topic_name, key.partition) {
                    if is_follower {
                        broker.record_follower_fetch(
                            &topic_name,
                            key.partition,
                            replica_id,
                            fpart.fetch_offset,
                            log.log_end_offset(),
                        );
                    }
                    waiters.push(log.notifier());
                    let remaining_budget = max_bytes.saturating_sub(total_bytes);
                    let part_budget = if fpart.partition_max_bytes > 0 {
                        (fpart.partition_max_bytes as usize).min(remaining_budget.max(1))
                    } else {
                        remaining_budget
                    };
                    let allow_oversize = total_bytes == 0;
                    match log.read(
                        fpart.fetch_offset,
                        part_budget,
                        isolation,
                        is_follower,
                        allow_oversize,
                    ) {
                        Ok(res) => {
                            total_bytes += res.records.len();
                            let aborted =
                                if isolation == IsolationLevel::ReadCommitted && !is_follower {
                                    Some(
                                        res.aborted_transactions
                                            .into_iter()
                                            .map(|a| {
                                                WireAbortedTxn::default()
                                                    .with_producer_id(a.producer_id.into())
                                                    .with_first_offset(a.first_offset)
                                            })
                                            .collect(),
                                    )
                                } else {
                                    None
                                };
                            PartitionData::default()
                                .with_partition_index(key.partition)
                                .with_error_code(0)
                                .with_high_watermark(res.high_watermark)
                                .with_last_stable_offset(res.last_stable_offset)
                                .with_log_start_offset(res.log_start_offset)
                                .with_aborted_transactions(aborted)
                                .with_records(Some(res.records))
                        }
                        Err(e) => {
                            has_error = true;
                            PartitionData::default()
                                .with_partition_index(key.partition)
                                .with_error_code(e.to_kafka_error().code())
                                .with_high_watermark(log.high_watermark())
                                .with_last_stable_offset(log.last_stable_offset())
                                .with_log_start_offset(log.log_start_offset())
                                .with_records(Some(Bytes::new()))
                        }
                    }
                } else {
                    has_error = true;
                    fetch_part_err(key.partition, ResponseError::KafkaStorageError)
                }
            } else {
                has_error = true;
                fetch_part_err(key.partition, ResponseError::UnknownTopicOrPartition)
            }
        } else {
            has_error = true;
            let err = if key.topic.is_empty() && !key.topic_id.is_nil() {
                ResponseError::UnknownTopicId
            } else {
                ResponseError::UnknownTopicOrPartition
            };
            fetch_part_err(key.partition, err)
        };

        grouped.entry(group_key).or_default().push(pdata);
    }

    let responses = topic_order
        .into_iter()
        .map(|(name, tid)| {
            let parts = grouped.remove(&(name.clone(), tid)).unwrap_or_default();
            FetchableTopicResponse::default()
                .with_topic(TopicName::from(StrBytes::from_string(name)))
                .with_topic_id(tid)
                .with_partitions(parts)
        })
        .collect();

    (responses, total_bytes, has_error, waiters)
}

fn fetch_part_err(partition: i32, err: ResponseError) -> PartitionData {
    PartitionData::default()
        .with_partition_index(partition)
        .with_error_code(err.code())
        .with_high_watermark(-1)
        .with_last_stable_offset(-1)
        .with_log_start_offset(-1)
}

pub fn handle_list_offsets(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: ListOffsetsRequest,
) -> ListOffsetsResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;
    let isolation = IsolationLevel::from_i8(req.isolation_level);

    let mut topic_resps = Vec::with_capacity(req.topics.len());
    for topic in req.topics {
        let tname = topic.name.as_str();
        let authorized = broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::Topic,
            tname,
            AclOperation::Describe,
        );
        let tmeta = meta.topics.get(tname);

        let mut part_resps = Vec::with_capacity(topic.partitions.len());
        for p in topic.partitions {
            if !authorized {
                part_resps.push(
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(ResponseError::TopicAuthorizationFailed.code())
                        .with_offset(-1)
                        .with_timestamp(-1)
                        .with_leader_epoch(-1),
                );
                continue;
            }
            let Some(pmeta) = tmeta.and_then(|t| t.partitions.get(&p.partition_index)) else {
                part_resps.push(
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(ResponseError::UnknownTopicOrPartition.code())
                        .with_offset(-1)
                        .with_timestamp(-1)
                        .with_leader_epoch(-1),
                );
                continue;
            };
            if pmeta.leader != my_id {
                part_resps.push(
                    ListOffsetsPartitionResponse::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(ResponseError::NotLeaderOrFollower.code())
                        .with_offset(-1)
                        .with_timestamp(-1)
                        .with_leader_epoch(-1),
                );
                continue;
            }
            match broker
                .open_or_get_log(tname, p.partition_index)
                .and_then(|log| log.list_offsets(p.timestamp, isolation).map_err(Into::into))
            {
                Ok((offset, timestamp, epoch)) => {
                    part_resps.push(
                        ListOffsetsPartitionResponse::default()
                            .with_partition_index(p.partition_index)
                            .with_error_code(0)
                            .with_timestamp(timestamp)
                            .with_offset(offset)
                            .with_leader_epoch(if ctx.api_version >= 4 { epoch } else { -1 }),
                    );
                }
                Err(_) => {
                    part_resps.push(
                        ListOffsetsPartitionResponse::default()
                            .with_partition_index(p.partition_index)
                            .with_error_code(ResponseError::KafkaStorageError.code())
                            .with_offset(-1)
                            .with_timestamp(-1)
                            .with_leader_epoch(-1),
                    );
                }
            }
        }

        topic_resps.push(
            ListOffsetsTopicResponse::default()
                .with_name(topic.name)
                .with_partitions(part_resps),
        );
    }

    ListOffsetsResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topic_resps)
}

pub fn handle_offset_for_leader_epoch(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    req: OffsetForLeaderEpochRequest,
) -> OffsetForLeaderEpochResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;

    let mut topic_resps = Vec::with_capacity(req.topics.len());
    for topic in req.topics {
        let tname = topic.topic.as_str();
        let tmeta = meta.topics.get(tname);
        let mut part_resps = Vec::with_capacity(topic.partitions.len());
        for p in topic.partitions {
            let Some(pmeta) = tmeta.and_then(|t| t.partitions.get(&p.partition)) else {
                part_resps.push(
                    EpochEndOffset::default()
                        .with_error_code(ResponseError::UnknownTopicOrPartition.code())
                        .with_partition(p.partition)
                        .with_leader_epoch(-1)
                        .with_end_offset(-1),
                );
                continue;
            };
            if pmeta.leader != my_id {
                part_resps.push(
                    EpochEndOffset::default()
                        .with_error_code(ResponseError::NotLeaderOrFollower.code())
                        .with_partition(p.partition)
                        .with_leader_epoch(-1)
                        .with_end_offset(-1),
                );
                continue;
            }
            if let Ok(log) = broker.open_or_get_log(tname, p.partition) {
                let (epoch, end_offset) = log.offset_for_leader_epoch(p.leader_epoch);
                part_resps.push(
                    EpochEndOffset::default()
                        .with_error_code(0)
                        .with_partition(p.partition)
                        .with_leader_epoch(epoch)
                        .with_end_offset(end_offset),
                );
            } else {
                part_resps.push(
                    EpochEndOffset::default()
                        .with_error_code(ResponseError::KafkaStorageError.code())
                        .with_partition(p.partition)
                        .with_leader_epoch(-1)
                        .with_end_offset(-1),
                );
            }
        }
        topic_resps.push(
            OffsetForLeaderTopicResult::default()
                .with_topic(topic.topic)
                .with_partitions(part_resps),
        );
    }

    OffsetForLeaderEpochResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topic_resps)
}
