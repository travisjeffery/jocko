use crate::broker::BrokerState;
use bytes::{BufMut, BytesMut};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::offset_for_leader_epoch_request::{
    OffsetForLeaderPartition, OffsetForLeaderTopic,
};
use kafka_protocol::messages::{
    ApiKey, FetchRequest, FetchResponse, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse,
    RequestHeader, ResponseHeader, TopicName, WriteTxnMarkersRequest, WriteTxnMarkersResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{Duration, sleep, timeout};

/// Send a framed Kafka wire-protocol RPC over TCP and decode its response.
pub async fn send_kafka_rpc<Req, Resp>(
    addr: &str,
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
    client_id: &str,
    req: &Req,
) -> anyhow::Result<Resp>
where
    Req: Encodable + HeaderVersion,
    Resp: Decodable + HeaderVersion,
{
    let mut stream = timeout(Duration::from_secs(5), TcpStream::connect(addr)).await??;
    let _ = stream.set_nodelay(true);

    let header = RequestHeader::default()
        .with_request_api_key(api_key as i16)
        .with_request_api_version(api_version)
        .with_correlation_id(correlation_id)
        .with_client_id(Some(StrBytes::from_string(client_id.to_string())));

    let mut body = BytesMut::new();
    header.encode(&mut body, Req::header_version(api_version))?;
    req.encode(&mut body, api_version)?;

    let mut frame = BytesMut::with_capacity(4 + body.len());
    frame.put_i32(body.len() as i32);
    frame.extend_from_slice(&body);
    stream.write_all(&frame).await?;
    stream.flush().await?;

    let mut len_buf = [0u8; 4];
    timeout(Duration::from_secs(10), stream.read_exact(&mut len_buf)).await??;
    let resp_len = i32::from_be_bytes(len_buf) as usize;
    if resp_len > 128 * 1024 * 1024 {
        anyhow::bail!("inter-broker response too large: {resp_len}");
    }
    let mut resp_buf = vec![0u8; resp_len];
    timeout(Duration::from_secs(10), stream.read_exact(&mut resp_buf)).await??;

    let mut cursor = bytes::Bytes::from(resp_buf);
    let resp_header_ver = if api_key == ApiKey::ApiVersions {
        0
    } else {
        Resp::header_version(api_version)
    };
    let _resp_hdr = ResponseHeader::decode(&mut cursor, resp_header_ver)?;
    let resp = Resp::decode(&mut cursor, api_version)?;
    Ok(resp)
}

/// Forward a `WriteTxnMarkers` RPC to a remote partition leader broker.
pub async fn send_write_txn_markers(
    leader_addr: &str,
    req: &WriteTxnMarkersRequest,
) -> anyhow::Result<WriteTxnMarkersResponse> {
    send_kafka_rpc(
        leader_addr,
        ApiKey::WriteTxnMarkers,
        1,
        1,
        "jocko-txn-coordinator",
        req,
    )
    .await
}

/// Background follower replication loop for a single `(topic, partition)` replica.
///
/// Uses standard Kafka `OffsetForLeaderEpoch` (truncation check on leader change) and
/// `Fetch` (with `replica_id = self.broker_id`) so the leader tracks follower LEO,
/// advances HW, and expands ISR.
pub async fn run_follower_fetcher(
    broker: Arc<BrokerState>,
    topic: String,
    partition: i32,
    leader_id: i32,
    leader_addr: String,
    leader_epoch: i32,
    mut stop_rx: watch::Receiver<bool>,
) {
    let client_id = format!("jocko-replica-{}", broker.config.broker_id);
    let mut corr_id = 1i32;

    // Step 1: Truncation check via OffsetForLeaderEpoch before entering fetch loop.
    if let Ok(log) = broker.open_or_get_log(&topic, partition) {
        let local_leo = log.log_end_offset();
        if local_leo > 0 && leader_epoch > 0 {
            let ofle_req = OffsetForLeaderEpochRequest::default()
                .with_replica_id(broker.config.broker_id.into())
                .with_topics(vec![
                    OffsetForLeaderTopic::default()
                        .with_topic(TopicName::from(StrBytes::from_string(topic.clone())))
                        .with_partitions(vec![
                            OffsetForLeaderPartition::default()
                                .with_partition(partition)
                                .with_current_leader_epoch(leader_epoch)
                                .with_leader_epoch(leader_epoch),
                        ]),
                ]);
            if let Ok(ofle_resp) = send_kafka_rpc::<_, OffsetForLeaderEpochResponse>(
                &leader_addr,
                ApiKey::OffsetForLeaderEpoch,
                3,
                corr_id,
                &client_id,
                &ofle_req,
            )
            .await
            {
                corr_id = corr_id.wrapping_add(1);
                for t in ofle_resp.topics {
                    for p in t.partitions {
                        if p.error_code == 0 && p.end_offset >= 0 && p.end_offset < local_leo {
                            tracing::info!(
                                broker_id = broker.config.broker_id,
                                %topic,
                                partition,
                                from = local_leo,
                                to = p.end_offset,
                                "truncating follower log to match leader epoch end offset"
                            );
                            let _ = log.truncate_to(p.end_offset);
                        }
                    }
                }
            }
        }
    }

    // Step 2: Continuous Kafka Fetch replication loop from partition leader.
    let mut backoff_ms = 50u64;
    loop {
        if *stop_rx.borrow() {
            break;
        }
        let Ok(log) = broker.open_or_get_log(&topic, partition) else {
            tokio::select! {
                _ = stop_rx.changed() => break,
                _ = sleep(Duration::from_millis(200)) => continue,
            }
        };

        let fetch_offset = log.log_end_offset();
        let req = FetchRequest::default()
            .with_replica_id(broker.config.broker_id.into())
            .with_max_wait_ms(250)
            .with_min_bytes(1)
            .with_max_bytes(4 * 1024 * 1024)
            .with_isolation_level(0)
            .with_session_id(0)
            .with_session_epoch(-1)
            .with_topics(vec![
                FetchTopic::default()
                    .with_topic(TopicName::from(StrBytes::from_string(topic.clone())))
                    .with_partitions(vec![
                        FetchPartition::default()
                            .with_partition(partition)
                            .with_current_leader_epoch(leader_epoch)
                            .with_fetch_offset(fetch_offset)
                            .with_log_start_offset(log.log_start_offset())
                            .with_partition_max_bytes(2 * 1024 * 1024),
                    ]),
            ]);

        corr_id = corr_id.wrapping_add(1);
        let rpc_fut = send_kafka_rpc::<_, FetchResponse>(
            &leader_addr,
            ApiKey::Fetch,
            11,
            corr_id,
            &client_id,
            &req,
        );

        let res = tokio::select! {
            _ = stop_rx.changed() => break,
            r = rpc_fut => r,
        };

        match res {
            Ok(resp) => {
                backoff_ms = 50;
                for topic_resp in resp.responses {
                    for part in topic_resp.partitions {
                        if part.error_code != 0 {
                            if part.error_code == 1 {
                                // OFFSET_OUT_OF_RANGE: align follower to leader log_start_offset or truncate.
                                if part.high_watermark >= 0 && part.high_watermark < fetch_offset {
                                    let _ = log.truncate_to(part.high_watermark);
                                }
                            }
                            tokio::select! {
                                _ = stop_rx.changed() => return,
                                _ = sleep(Duration::from_millis(100)) => {}
                            }
                            continue;
                        }
                        if let Some(records) = part.records {
                            if !records.is_empty() {
                                if let Err(e) =
                                    log.append_follower_batches(&records, part.high_watermark)
                                {
                                    tracing::warn!(
                                        broker_id = broker.config.broker_id,
                                        leader_id,
                                        %topic,
                                        partition,
                                        "follower append error: {e}"
                                    );
                                }
                            } else {
                                log.set_high_watermark(part.high_watermark);
                            }
                        } else {
                            log.set_high_watermark(part.high_watermark);
                        }
                    }
                }
            }
            Err(e) => {
                tracing::debug!(
                    broker_id = broker.config.broker_id,
                    leader_id,
                    %topic,
                    partition,
                    "follower fetch from {leader_addr} failed: {e}"
                );
                tokio::select! {
                    _ = stop_rx.changed() => break,
                    _ = sleep(Duration::from_millis(backoff_ms)) => {}
                }
                backoff_ms = (backoff_ms * 2).min(1000);
            }
        }
    }
}
