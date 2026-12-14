use crate::broker::BrokerState;
use bytes::{BufMut, Bytes, BytesMut};
use jocko_security::{SaslClientSession, SaslMechanism, connect_tls};
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::messages::offset_for_leader_epoch_request::{
    OffsetForLeaderPartition, OffsetForLeaderTopic,
};
use kafka_protocol::messages::{
    ApiKey, FetchRequest, FetchResponse, OffsetForLeaderEpochRequest, OffsetForLeaderEpochResponse,
    RequestHeader, ResponseHeader, SaslAuthenticateRequest, SaslAuthenticateResponse,
    SaslHandshakeRequest, SaslHandshakeResponse, TopicName, WriteTxnMarkersRequest,
    WriteTxnMarkersResponse,
};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, StrBytes};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{Duration, sleep, timeout};
use tokio_rustls::client::TlsStream;

enum InterBrokerStream {
    Plain(TcpStream),
    Tls(Box<TlsStream<TcpStream>>),
}

impl AsyncRead for InterBrokerStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for InterBrokerStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

async fn send_kafka_rpc_on_stream<S, Req, Resp>(
    stream: &mut S,
    api_key: ApiKey,
    api_version: i16,
    correlation_id: i32,
    client_id: &str,
    req: &Req,
) -> anyhow::Result<Resp>
where
    S: AsyncRead + AsyncWrite + Unpin,
    Req: Encodable + HeaderVersion,
    Resp: Decodable + HeaderVersion,
{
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

    let mut cursor = Bytes::from(resp_buf);
    let resp_header_ver = if api_key == ApiKey::ApiVersions {
        0
    } else {
        Resp::header_version(api_version)
    };
    let _resp_hdr = ResponseHeader::decode(&mut cursor, resp_header_ver)?;
    let resp = Resp::decode(&mut cursor, api_version)?;
    Ok(resp)
}

fn select_inter_broker_sasl_credentials(
    broker: &BrokerState,
) -> anyhow::Result<(SaslMechanism, String, String)> {
    let config = &broker.config;
    let user = config
        .inter_broker_sasl_user
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("set inter_broker_sasl_user for SASL replication"))?;
    let mech = config
        .inter_broker_sasl_mechanism
        .filter(|m| config.sasl_mechanisms.contains(m))
        .ok_or_else(|| {
            anyhow::anyhow!("set an enabled inter_broker_sasl_mechanism for replication")
        })?;
    let password = config
        .sasl_users
        .get(user)
        .ok_or_else(|| anyhow::anyhow!("replication user not configured in sasl_users"))?;
    Ok((mech, user.clone(), password.clone()))
}

async fn connect_inter_broker(
    broker: &BrokerState,
    addr: &str,
    client_id: &str,
) -> anyhow::Result<InterBrokerStream> {
    let tcp = timeout(Duration::from_secs(5), TcpStream::connect(addr)).await??;
    let _ = tcp.set_nodelay(true);

    let mut stream = if broker.config.security_protocol.uses_tls() {
        let connector = broker
            .tls_connector
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("TLS protocol configured without TLS connector"))?;
        let host = addr.rsplit_once(':').map(|(h, _)| h).unwrap_or(addr);
        let tls = timeout(Duration::from_secs(5), connect_tls(connector, host, tcp)).await??;
        InterBrokerStream::Tls(Box::new(tls))
    } else {
        InterBrokerStream::Plain(tcp)
    };

    if broker.config.security_protocol.requires_sasl() {
        let (mech, user, pass) = select_inter_broker_sasl_credentials(broker)?;
        let hs_req = SaslHandshakeRequest::default()
            .with_mechanism(StrBytes::from_static_str(mech.as_str()));
        let hs_resp: SaslHandshakeResponse =
            send_kafka_rpc_on_stream(&mut stream, ApiKey::SaslHandshake, 1, 1, client_id, &hs_req)
                .await?;
        if hs_resp.error_code != 0 {
            anyhow::bail!(
                "inter-broker SaslHandshake({}) failed with error_code {}",
                mech.as_str(),
                hs_resp.error_code
            );
        }

        let mut client = SaslClientSession::new(mech, user, pass);
        let mut next_bytes = Some(client.initial_response()?);
        let mut corr = 2i32;
        while let Some(auth_bytes) = next_bytes {
            let auth_req =
                SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(auth_bytes));
            let auth_resp: SaslAuthenticateResponse = send_kafka_rpc_on_stream(
                &mut stream,
                ApiKey::SaslAuthenticate,
                2,
                corr,
                client_id,
                &auth_req,
            )
            .await?;
            corr = corr.wrapping_add(1);
            if auth_resp.error_code != 0 {
                anyhow::bail!(
                    "inter-broker SaslAuthenticate({}) failed with error_code {}: {:?}",
                    mech.as_str(),
                    auth_resp.error_code,
                    auth_resp.error_message
                );
            }
            next_bytes = client.step(&auth_resp.auth_bytes)?;
        }
    }

    Ok(stream)
}

/// Send a framed Kafka wire-protocol RPC over plaintext TCP and decode its response.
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
    send_kafka_rpc_on_stream(
        &mut stream,
        api_key,
        api_version,
        correlation_id,
        client_id,
        req,
    )
    .await
}

/// Forward a `WriteTxnMarkers` RPC to a remote partition leader broker using the cluster's
/// configured security protocol (PLAINTEXT, SSL, SASL_PLAINTEXT, or SASL_SSL).
pub async fn send_write_txn_markers(
    broker: &BrokerState,
    leader_addr: &str,
    req: &WriteTxnMarkersRequest,
) -> anyhow::Result<WriteTxnMarkersResponse> {
    let mut stream = connect_inter_broker(broker, leader_addr, "jocko-txn-coordinator").await?;
    send_kafka_rpc_on_stream(
        &mut stream,
        ApiKey::WriteTxnMarkers,
        1,
        10,
        "jocko-txn-coordinator",
        req,
    )
    .await
}

enum OfleResolution {
    Synced,
    NeedNextEpoch(i32),
    Retry,
}

fn apply_ofle_response(
    broker_id: i32,
    topic: &str,
    partition: i32,
    log: &jocko_storage::PartitionLog,
    local_leo: i64,
    follower_query_epoch: i32,
    ofle_resp: OffsetForLeaderEpochResponse,
) -> OfleResolution {
    for t in ofle_resp.topics {
        for p in t.partitions {
            if p.error_code != 0 {
                continue;
            }
            let (truncate_target, next_epoch) = if p.leader_epoch == -1 && p.end_offset == -1 {
                (Some(log.log_start_offset()), None)
            } else if p.leader_epoch < 0 || p.end_offset < 0 {
                continue;
            } else if p.leader_epoch == follower_query_epoch {
                (Some(p.end_offset), None)
            } else if p.leader_epoch < follower_query_epoch {
                let (local_epoch, local_end) = log.offset_for_leader_epoch(p.leader_epoch);
                if local_epoch == p.leader_epoch && local_end >= 0 {
                    (Some(p.end_offset.min(local_end)), None)
                } else if local_epoch < 0 {
                    (Some(log.log_start_offset()), None)
                } else {
                    // Leader has an intermediate epoch absent on the follower
                    // (local_epoch < p.leader_epoch). Truncate what is provably divergent,
                    // then walk down to local_epoch in the next OffsetForLeaderEpoch round.
                    let target = if local_end >= 0 {
                        p.end_offset.min(local_end)
                    } else {
                        p.end_offset
                    };
                    (Some(target), Some(local_epoch))
                }
            } else {
                // Defensive: leader responded with epoch > queried epoch.
                continue;
            };

            if let Some(target) = truncate_target
                && target < local_leo
            {
                tracing::info!(
                    broker_id,
                    %topic,
                    partition,
                    follower_query_epoch,
                    resp_epoch = p.leader_epoch,
                    from = local_leo,
                    to = target,
                    "truncating follower log to match leader epoch end offset"
                );
                if let Err(e) = log.truncate_to(target) {
                    tracing::error!(
                        broker_id,
                        %topic,
                        partition,
                        from = local_leo,
                        to = target,
                        "follower log truncation failed; retrying OffsetForLeaderEpoch: {e}"
                    );
                    return OfleResolution::Retry;
                }
            }
            return match next_epoch {
                Some(ep) => OfleResolution::NeedNextEpoch(ep),
                None => OfleResolution::Synced,
            };
        }
    }
    OfleResolution::Retry
}

/// Background follower replication loop for a single `(topic, partition)` replica.
///
/// Uses standard Kafka `OffsetForLeaderEpoch` (truncation check on leader change) and
/// `Fetch` (with `replica_id = self.broker_id`) over the broker's configured security
/// protocol so the leader tracks follower LEO, advances HW, and expands ISR.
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
    let mut corr_id = 10i32;
    let mut conn: Option<InterBrokerStream> = None;

    // Step 1 + Step 2: Run iterative OffsetForLeaderEpoch truncation before entering
    // steady-state Fetch, retrying on transient RPC/I/O failures and walking down multi-epoch
    // divergences until follower and leader share an exact epoch boundary.
    let mut epoch_synced = false;
    let mut query_epoch: Option<i32> = None;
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

        if conn.is_none() {
            let connect_fut = connect_inter_broker(&broker, &leader_addr, &client_id);
            let connected = tokio::select! {
                _ = stop_rx.changed() => break,
                r = connect_fut => r,
            };
            match connected {
                Ok(s) => {
                    conn = Some(s);
                    backoff_ms = 50;
                }
                Err(e) => {
                    tracing::debug!(
                        broker_id = broker.config.broker_id,
                        leader_id,
                        %topic,
                        partition,
                        "follower connect to {leader_addr} failed: {e}"
                    );
                    tokio::select! {
                        _ = stop_rx.changed() => break,
                        _ = sleep(Duration::from_millis(backoff_ms)) => {}
                    }
                    backoff_ms = (backoff_ms * 2).min(1000);
                    continue;
                }
            }
        }

        if !epoch_synced {
            let local_leo = log.log_end_offset();
            let follower_query_epoch = match query_epoch {
                Some(ep) => ep,
                None => log.offset_for_leader_epoch(i32::MAX).0,
            };
            if local_leo == 0 || follower_query_epoch < 0 {
                epoch_synced = true;
            } else {
                let ofle_req = OffsetForLeaderEpochRequest::default()
                    .with_replica_id(broker.config.broker_id.into())
                    .with_topics(vec![
                        OffsetForLeaderTopic::default()
                            .with_topic(TopicName::from(StrBytes::from_string(topic.clone())))
                            .with_partitions(vec![
                                OffsetForLeaderPartition::default()
                                    .with_partition(partition)
                                    .with_current_leader_epoch(leader_epoch)
                                    .with_leader_epoch(follower_query_epoch),
                            ]),
                    ]);
                let Some(stream) = conn.as_mut() else {
                    continue;
                };
                let ofle_fut = send_kafka_rpc_on_stream::<_, _, OffsetForLeaderEpochResponse>(
                    stream,
                    ApiKey::OffsetForLeaderEpoch,
                    3,
                    corr_id,
                    &client_id,
                    &ofle_req,
                );
                let ofle_res = tokio::select! {
                    _ = stop_rx.changed() => break,
                    r = ofle_fut => r,
                };
                match ofle_res {
                    Ok(ofle_resp) => {
                        corr_id = corr_id.wrapping_add(1);
                        match apply_ofle_response(
                            broker.config.broker_id,
                            &topic,
                            partition,
                            &log,
                            local_leo,
                            follower_query_epoch,
                            ofle_resp,
                        ) {
                            OfleResolution::Synced => {
                                backoff_ms = 50;
                                query_epoch = None;
                                epoch_synced = true;
                            }
                            OfleResolution::NeedNextEpoch(ep) => {
                                backoff_ms = 50;
                                query_epoch = Some(ep);
                                continue;
                            }
                            OfleResolution::Retry => {
                                tokio::select! {
                                    _ = stop_rx.changed() => break,
                                    _ = sleep(Duration::from_millis(backoff_ms)) => {}
                                }
                                backoff_ms = (backoff_ms * 2).min(1000);
                                continue;
                            }
                        }
                    }
                    Err(_) => {
                        conn = None;
                        tokio::select! {
                            _ = stop_rx.changed() => break,
                            _ = sleep(Duration::from_millis(backoff_ms)) => {}
                        }
                        backoff_ms = (backoff_ms * 2).min(1000);
                        continue;
                    }
                }
            }
        }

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
        let stream = conn.as_mut().expect("connection established above");
        let rpc_fut = send_kafka_rpc_on_stream::<_, _, FetchResponse>(
            stream,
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
                conn = None;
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
