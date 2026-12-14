use crate::broker::BrokerState;
use crate::handlers::RequestContext;
use jocko_coordinator::StagedTxnOffset;
use jocko_raft::{MetadataCommand, MetadataResponse};
use jocko_security::{AclOperation, ResourceType};
use kafka_protocol::error::ResponseError;
use kafka_protocol::messages::add_partitions_to_txn_response::{
    AddPartitionsToTxnPartitionResult, AddPartitionsToTxnResult, AddPartitionsToTxnTopicResult,
};
use kafka_protocol::messages::describe_producers_response::{
    PartitionResponse, ProducerState, TopicResponse,
};
use kafka_protocol::messages::describe_transactions_response::{
    TopicData as DescTxnTopicData, TransactionState as DescTxnState,
};
use kafka_protocol::messages::list_transactions_response::TransactionState as ListTxnState;
use kafka_protocol::messages::txn_offset_commit_response::{
    TxnOffsetCommitResponsePartition, TxnOffsetCommitResponseTopic,
};
use kafka_protocol::messages::write_txn_markers_response::{
    WritableTxnMarkerPartitionResult, WritableTxnMarkerResult, WritableTxnMarkerTopicResult,
};
use kafka_protocol::messages::{
    AddOffsetsToTxnRequest, AddOffsetsToTxnResponse, AddPartitionsToTxnRequest,
    AddPartitionsToTxnResponse, DescribeProducersRequest, DescribeProducersResponse,
    DescribeTransactionsRequest, DescribeTransactionsResponse, EndTxnRequest, EndTxnResponse,
    InitProducerIdRequest, InitProducerIdResponse, ListTransactionsRequest,
    ListTransactionsResponse, TopicName, TransactionalId, TxnOffsetCommitRequest,
    TxnOffsetCommitResponse, WriteTxnMarkersRequest, WriteTxnMarkersResponse,
};
use kafka_protocol::protocol::StrBytes;
use std::collections::BTreeMap;
use std::sync::Arc;

async fn allocate_producer_id(
    broker: &Arc<BrokerState>,
    leader_only: bool,
) -> Result<i64, ResponseError> {
    let res = if leader_only {
        broker
            .raft
            .apply_as_leader(
                MetadataCommand::AllocateProducerIds { count: 1 },
                tokio::time::Duration::from_secs(5),
            )
            .await
    } else {
        broker
            .raft
            .apply(MetadataCommand::AllocateProducerIds { count: 1 })
            .await
    };
    match res {
        Ok(MetadataResponse::ProducerIdRange { start, .. }) => Ok(start),
        _ if leader_only => Err(broker.map_coordinator_persist_err()),
        _ => Err(ResponseError::CoordinatorNotAvailable),
    }
}

pub async fn handle_init_producer_id(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: InitProducerIdRequest,
) -> InitProducerIdResponse {
    if let Some(ref txn_id) = req.transactional_id {
        if let Err(err) = broker.check_is_coordinator().await {
            return InitProducerIdResponse::default()
                .with_error_code(err.code())
                .with_producer_id((-1).into())
                .with_producer_epoch(-1);
        }
        let tid = txn_id.as_str();
        if !broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::TransactionalId,
            tid,
            AclOperation::Write,
        ) {
            return InitProducerIdResponse::default()
                .with_error_code(ResponseError::TransactionalIdAuthorizationFailed.code())
                .with_producer_id((-1).into())
                .with_producer_epoch(-1);
        }

        // Pre-allocate a PID from Raft only if needed (cheap & guaranteed unique across cluster).
        let fresh_pid = match allocate_producer_id(broker, true).await {
            Ok(id) => id,
            Err(e) => {
                return InitProducerIdResponse::default()
                    .with_error_code(e.code())
                    .with_producer_id((-1).into())
                    .with_producer_epoch(-1);
            }
        };

        match broker.txns.init_transactional_producer(
            tid,
            req.transaction_timeout_ms,
            req.producer_id.0,
            req.producer_epoch,
            || fresh_pid,
        ) {
            Ok(res) => {
                let final_res = if let Some(abort_plan) = res.fenced_abort_plan {
                    // Durably persist PrepareAbort before writing markers so crashes,
                    // failovers, or retries cannot lose the pending ABORT markers.
                    if let Err(e) = broker.persist_transaction(tid).await {
                        return InitProducerIdResponse::default()
                            .with_throttle_time_ms(0)
                            .with_error_code(e.code())
                            .with_producer_id((-1).into())
                            .with_producer_epoch(-1);
                    }
                    if let Err(e) = broker.execute_end_txn_plan(abort_plan).await {
                        let code = match e {
                            ResponseError::NotCoordinator => e.code(),
                            _ => ResponseError::ConcurrentTransactions.code(),
                        };
                        return InitProducerIdResponse::default()
                            .with_throttle_time_ms(0)
                            .with_error_code(code)
                            .with_producer_id((-1).into())
                            .with_producer_epoch(-1);
                    }
                    // ABORT markers succeeded and state is now CompleteAbort; bump epoch to Empty.
                    match broker.txns.init_transactional_producer(
                        tid,
                        req.transaction_timeout_ms,
                        req.producer_id.0,
                        req.producer_epoch,
                        || fresh_pid,
                    ) {
                        Ok(bumped) => bumped,
                        Err(e) => {
                            return InitProducerIdResponse::default()
                                .with_throttle_time_ms(0)
                                .with_error_code(e.code())
                                .with_producer_id((-1).into())
                                .with_producer_epoch(-1);
                        }
                    }
                } else {
                    res
                };
                if let Err(e) = broker.persist_transaction(tid).await {
                    return InitProducerIdResponse::default()
                        .with_throttle_time_ms(0)
                        .with_error_code(e.code())
                        .with_producer_id((-1).into())
                        .with_producer_epoch(-1);
                }
                InitProducerIdResponse::default()
                    .with_throttle_time_ms(0)
                    .with_error_code(0)
                    .with_producer_id(final_res.producer_id.into())
                    .with_producer_epoch(final_res.producer_epoch)
            }
            Err(e) => InitProducerIdResponse::default()
                .with_error_code(e.code())
                .with_producer_id((-1).into())
                .with_producer_epoch(-1),
        }
    } else {
        // Non-transactional idempotent producer: allocate unique durable producer ID.
        match allocate_producer_id(broker, false).await {
            Ok(pid) => InitProducerIdResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(0)
                .with_producer_id(pid.into())
                .with_producer_epoch(0),
            Err(e) => InitProducerIdResponse::default()
                .with_error_code(e.code())
                .with_producer_id((-1).into())
                .with_producer_epoch(-1),
        }
    }
}

pub async fn handle_add_partitions_to_txn(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: AddPartitionsToTxnRequest,
) -> AddPartitionsToTxnResponse {
    let coord_err = broker.check_is_coordinator().await.err();
    if ctx.api_version >= 4 {
        if let Some(err) = coord_err {
            return AddPartitionsToTxnResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(err.code());
        }
        let mut results_by_txn = Vec::with_capacity(req.transactions.len());
        for txn in req.transactions {
            let tid = txn.transactional_id.as_str();
            let auth_ok = broker.authorize(
                &ctx.principal,
                &ctx.client_host,
                ResourceType::TransactionalId,
                tid,
                AclOperation::Write,
            );
            let mut all_tps = Vec::new();
            for t in &txn.topics {
                for &p in &t.partitions {
                    all_tps.push((t.name.as_str().to_string(), p));
                }
            }
            let status = if !auth_ok {
                Err(ResponseError::TransactionalIdAuthorizationFailed)
            } else {
                broker.txns.add_partitions_to_txn(
                    tid,
                    txn.producer_id.0,
                    txn.producer_epoch,
                    &all_tps,
                    txn.verify_only,
                )
            };
            let status = if status.is_ok() && !txn.verify_only {
                broker.persist_transaction(tid).await
            } else {
                status
            };
            let code = status.err().map(|e| e.code()).unwrap_or(0);
            let topic_results = txn
                .topics
                .into_iter()
                .map(|t| {
                    let parts = t
                        .partitions
                        .into_iter()
                        .map(|p| {
                            AddPartitionsToTxnPartitionResult::default()
                                .with_partition_index(p)
                                .with_partition_error_code(code)
                        })
                        .collect();
                    AddPartitionsToTxnTopicResult::default()
                        .with_name(t.name)
                        .with_results_by_partition(parts)
                })
                .collect();
            results_by_txn.push(
                AddPartitionsToTxnResult::default()
                    .with_transactional_id(txn.transactional_id)
                    .with_topic_results(topic_results),
            );
        }
        AddPartitionsToTxnResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(0)
            .with_results_by_transaction(results_by_txn)
    } else {
        let tid = req.v3_and_below_transactional_id.as_str();
        let auth_ok = broker.authorize(
            &ctx.principal,
            &ctx.client_host,
            ResourceType::TransactionalId,
            tid,
            AclOperation::Write,
        );
        let mut all_tps = Vec::new();
        for t in &req.v3_and_below_topics {
            for &p in &t.partitions {
                all_tps.push((t.name.as_str().to_string(), p));
            }
        }
        let status = if let Some(err) = coord_err {
            Err(err)
        } else if !auth_ok {
            Err(ResponseError::TransactionalIdAuthorizationFailed)
        } else {
            broker.txns.add_partitions_to_txn(
                tid,
                req.v3_and_below_producer_id.0,
                req.v3_and_below_producer_epoch,
                &all_tps,
                false,
            )
        };
        let status = if status.is_ok() {
            broker.persist_transaction(tid).await
        } else {
            status
        };
        let code = status.err().map(|e| e.code()).unwrap_or(0);
        let topic_results = req
            .v3_and_below_topics
            .into_iter()
            .map(|t| {
                let parts = t
                    .partitions
                    .into_iter()
                    .map(|p| {
                        AddPartitionsToTxnPartitionResult::default()
                            .with_partition_index(p)
                            .with_partition_error_code(code)
                    })
                    .collect();
                AddPartitionsToTxnTopicResult::default()
                    .with_name(t.name)
                    .with_results_by_partition(parts)
            })
            .collect();

        AddPartitionsToTxnResponse::default()
            .with_throttle_time_ms(0)
            .with_results_by_topic_v3_and_below(topic_results)
    }
}

pub async fn handle_add_offsets_to_txn(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: AddOffsetsToTxnRequest,
) -> AddOffsetsToTxnResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        return AddOffsetsToTxnResponse::default().with_error_code(err.code());
    }
    let tid = req.transactional_id.as_str();
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::TransactionalId,
        tid,
        AclOperation::Write,
    ) {
        return AddOffsetsToTxnResponse::default()
            .with_error_code(ResponseError::TransactionalIdAuthorizationFailed.code());
    }
    let res = broker.txns.add_offsets_to_txn(
        tid,
        req.producer_id.0,
        req.producer_epoch,
        req.group_id.as_str(),
    );
    let res = if res.is_ok() {
        broker.persist_transaction(tid).await
    } else {
        res
    };
    let code = res.err().map(|e| e.code()).unwrap_or(0);
    AddOffsetsToTxnResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(code)
}

pub async fn handle_txn_offset_commit(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: TxnOffsetCommitRequest,
) -> TxnOffsetCommitResponse {
    let coord_err = broker.check_is_coordinator().await.err();
    let tid = req.transactional_id.as_str();
    let gid = req.group_id.as_str();
    let auth_ok = broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::TransactionalId,
        tid,
        AclOperation::Write,
    ) && broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::Group,
        gid,
        AclOperation::Read,
    );

    let mut staged = Vec::new();
    for t in &req.topics {
        for p in &t.partitions {
            staged.push((
                (t.name.as_str().to_string(), p.partition_index),
                StagedTxnOffset {
                    offset: p.committed_offset,
                    leader_epoch: p.committed_leader_epoch,
                    metadata: p
                        .committed_metadata
                        .as_ref()
                        .map(|s| s.as_str().to_string()),
                },
            ));
        }
    }

    let code = if let Some(err) = coord_err {
        err.code()
    } else if !auth_ok {
        ResponseError::GroupAuthorizationFailed.code()
    } else {
        let res =
            broker
                .txns
                .stage_txn_offsets(tid, gid, req.producer_id.0, req.producer_epoch, staged);
        let res = if res.is_ok() {
            broker.persist_transaction(tid).await
        } else {
            res
        };
        res.err().map(|e| e.code()).unwrap_or(0)
    };

    let topics = req
        .topics
        .into_iter()
        .map(|t| {
            let parts = t
                .partitions
                .into_iter()
                .map(|p| {
                    TxnOffsetCommitResponsePartition::default()
                        .with_partition_index(p.partition_index)
                        .with_error_code(code)
                })
                .collect();
            TxnOffsetCommitResponseTopic::default()
                .with_name(t.name)
                .with_partitions(parts)
        })
        .collect();

    TxnOffsetCommitResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topics)
}

pub async fn handle_end_txn(
    broker: &Arc<BrokerState>,
    ctx: &RequestContext,
    req: EndTxnRequest,
) -> EndTxnResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        return EndTxnResponse::default()
            .with_error_code(err.code())
            .with_producer_id(req.producer_id)
            .with_producer_epoch(req.producer_epoch);
    }
    let tid = req.transactional_id.as_str();
    if !broker.authorize(
        &ctx.principal,
        &ctx.client_host,
        ResourceType::TransactionalId,
        tid,
        AclOperation::Write,
    ) {
        return EndTxnResponse::default()
            .with_error_code(ResponseError::TransactionalIdAuthorizationFailed.code());
    }

    match broker
        .txns
        .begin_end_txn(tid, req.producer_id.0, req.producer_epoch, req.committed)
    {
        Ok(Some(plan)) => {
            if let Err(err) = broker.persist_transaction(tid).await {
                return EndTxnResponse::default()
                    .with_throttle_time_ms(0)
                    .with_error_code(err.code())
                    .with_producer_id(req.producer_id)
                    .with_producer_epoch(req.producer_epoch);
            }
            let code = match broker.execute_end_txn_plan(plan).await {
                Ok(()) => 0,
                Err(err) => err.code(),
            };
            EndTxnResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code)
                .with_producer_id(req.producer_id)
                .with_producer_epoch(req.producer_epoch)
        }
        Ok(None) => {
            let code = match broker.persist_transaction(tid).await {
                Ok(()) => 0,
                Err(err) => err.code(),
            };
            EndTxnResponse::default()
                .with_throttle_time_ms(0)
                .with_error_code(code)
                .with_producer_id(req.producer_id)
                .with_producer_epoch(req.producer_epoch)
        }
        Err(e) => EndTxnResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(e.code())
            .with_producer_id(req.producer_id)
            .with_producer_epoch(req.producer_epoch),
    }
}

pub fn handle_write_txn_markers(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    req: WriteTxnMarkersRequest,
) -> WriteTxnMarkersResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;
    let lease_ok = broker.has_broker_lease();
    let mut results = Vec::with_capacity(req.markers.len());

    for marker in req.markers {
        let mut topic_resps = Vec::with_capacity(marker.topics.len());
        for t in marker.topics {
            let tname = t.name.as_str();
            let tmeta = meta.topics.get(tname);
            let mut part_resps = Vec::with_capacity(t.partition_indexes.len());
            for pid in t.partition_indexes {
                let code = match tmeta.and_then(|tm| tm.partitions.get(&pid)) {
                    None => ResponseError::UnknownTopicOrPartition.code(),
                    Some(pmeta) if pmeta.leader != my_id || !lease_ok => {
                        ResponseError::NotLeaderOrFollower.code()
                    }
                    Some(pmeta) => match broker.open_or_get_log(tname, pid) {
                        Ok(log) => match broker.append_txn_marker_fenced(
                            &log,
                            pmeta.leader_epoch,
                            marker.producer_id.0,
                            marker.producer_epoch,
                            marker.transaction_result,
                            marker.coordinator_epoch,
                            pmeta.isr.len() <= 1,
                        ) {
                            Ok(_) => 0,
                            Err(e) => e.code(),
                        },
                        Err(_) => ResponseError::KafkaStorageError.code(),
                    },
                };
                part_resps.push(
                    WritableTxnMarkerPartitionResult::default()
                        .with_partition_index(pid)
                        .with_error_code(code),
                );
            }
            topic_resps.push(
                WritableTxnMarkerTopicResult::default()
                    .with_name(t.name)
                    .with_partitions(part_resps),
            );
        }
        results.push(
            WritableTxnMarkerResult::default()
                .with_producer_id(marker.producer_id)
                .with_topics(topic_resps),
        );
    }

    WriteTxnMarkersResponse::default().with_markers(results)
}

pub fn handle_describe_producers(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    req: DescribeProducersRequest,
) -> DescribeProducersResponse {
    let meta = broker.metadata_snapshot();
    let my_id = broker.config.broker_id;

    let topics = req
        .topics
        .into_iter()
        .map(|t| {
            let tname = t.name.as_str();
            let tmeta = meta.topics.get(tname);
            let parts = t
                .partition_indexes
                .into_iter()
                .map(|pid| match tmeta.and_then(|tm| tm.partitions.get(&pid)) {
                    None => PartitionResponse::default()
                        .with_partition_index(pid)
                        .with_error_code(ResponseError::UnknownTopicOrPartition.code()),
                    Some(pmeta) if !pmeta.replicas.contains(&my_id) => PartitionResponse::default()
                        .with_partition_index(pid)
                        .with_error_code(ResponseError::NotLeaderOrFollower.code()),
                    Some(_) => match broker.open_or_get_log(tname, pid) {
                        Ok(log) => {
                            let producers = log
                                .describe_producers()
                                .into_iter()
                                .map(|p| {
                                    ProducerState::default()
                                        .with_producer_id(p.producer_id.into())
                                        .with_producer_epoch(p.producer_epoch)
                                        .with_last_sequence(p.last_sequence)
                                        .with_last_timestamp(p.last_timestamp)
                                        .with_coordinator_epoch(p.coordinator_epoch)
                                        .with_current_txn_start_offset(p.current_txn_start_offset)
                                })
                                .collect();
                            PartitionResponse::default()
                                .with_partition_index(pid)
                                .with_error_code(0)
                                .with_active_producers(producers)
                        }
                        Err(_) => PartitionResponse::default()
                            .with_partition_index(pid)
                            .with_error_code(ResponseError::KafkaStorageError.code()),
                    },
                })
                .collect();
            TopicResponse::default()
                .with_name(t.name)
                .with_partitions(parts)
        })
        .collect();

    DescribeProducersResponse::default()
        .with_throttle_time_ms(0)
        .with_topics(topics)
}

pub async fn handle_describe_transactions(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    req: DescribeTransactionsRequest,
) -> DescribeTransactionsResponse {
    if let Err(err) = broker.check_is_coordinator().await {
        let states = req
            .transactional_ids
            .into_iter()
            .map(|tid| {
                DescTxnState::default()
                    .with_error_code(err.code())
                    .with_transactional_id(tid)
            })
            .collect();
        return DescribeTransactionsResponse::default()
            .with_throttle_time_ms(0)
            .with_transaction_states(states);
    }
    let states = req
        .transactional_ids
        .into_iter()
        .map(|tid| match broker.txns.describe_transaction(tid.as_str()) {
            Some(desc) => {
                let mut by_topic: BTreeMap<String, Vec<i32>> = BTreeMap::new();
                for (t, p) in desc.partitions {
                    by_topic.entry(t).or_default().push(p);
                }
                let topics = by_topic
                    .into_iter()
                    .map(|(t, ps)| {
                        DescTxnTopicData::default()
                            .with_topic(TopicName::from(StrBytes::from_string(t)))
                            .with_partitions(ps)
                    })
                    .collect();
                DescTxnState::default()
                    .with_error_code(0)
                    .with_transactional_id(tid)
                    .with_transaction_state(StrBytes::from_string(desc.state))
                    .with_transaction_timeout_ms(desc.txn_timeout_ms)
                    .with_transaction_start_time_ms(desc.txn_start_timestamp_ms)
                    .with_producer_id(desc.producer_id.into())
                    .with_producer_epoch(desc.producer_epoch)
                    .with_topics(topics)
            }
            None => DescTxnState::default()
                .with_error_code(ResponseError::TransactionalIdNotFound.code())
                .with_transactional_id(tid),
        })
        .collect();

    DescribeTransactionsResponse::default()
        .with_throttle_time_ms(0)
        .with_transaction_states(states)
}

pub async fn handle_list_transactions(
    broker: &Arc<BrokerState>,
    _ctx: &RequestContext,
    req: ListTransactionsRequest,
) -> ListTransactionsResponse {
    if broker.check_is_coordinator().await.is_err() {
        return ListTransactionsResponse::default()
            .with_throttle_time_ms(0)
            .with_error_code(0)
            .with_transaction_states(Vec::new());
    }
    let state_filters: Vec<String> = req
        .state_filters
        .iter()
        .map(|s| s.as_str().to_string())
        .collect();
    let pid_filters: Vec<i64> = req.producer_id_filters.iter().map(|p| p.0).collect();

    let states = broker
        .txns
        .list_transactions(&state_filters, &pid_filters)
        .into_iter()
        .map(|s| {
            ListTxnState::default()
                .with_transactional_id(TransactionalId::from(StrBytes::from_string(
                    s.transactional_id,
                )))
                .with_producer_id(s.producer_id.into())
                .with_transaction_state(StrBytes::from_string(s.state))
        })
        .collect();

    ListTransactionsResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(0)
        .with_transaction_states(states)
}
