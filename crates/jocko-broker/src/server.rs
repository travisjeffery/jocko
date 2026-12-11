use crate::broker::BrokerState;
use crate::handlers::{ConnectionState, DispatchResult, dispatch_request};
use bytes::Bytes;
use jocko_security::{Principal, extract_peer_principal};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;

/// Maximum incoming Kafka wire frame size (128 MiB guard).
const MAX_FRAME_SIZE: usize = 128 * 1024 * 1024;

pub async fn serve_kafka_listener(
    listener: TcpListener,
    tls_acceptor: Option<TlsAcceptor>,
    broker: Arc<BrokerState>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((stream, peer_addr)) = accepted else {
                    continue;
                };
                let _ = stream.set_nodelay(true);
                let broker = Arc::clone(&broker);
                let tls = tls_acceptor.clone();
                let sd = shutdown.clone();
                let client_host = peer_addr.ip().to_string();

                tokio::spawn(async move {
                    broker.metrics.active_connections.inc();
                    if let Some(acceptor) = tls {
                        match acceptor.accept(stream).await {
                            Ok(tls_stream) => {
                                let peer_principal = extract_peer_principal(tls_stream.get_ref().1)
                                    .unwrap_or_else(Principal::anonymous);
                                let authenticated = !broker.config.security_protocol.requires_sasl();
                                let conn = ConnectionState {
                                    client_host,
                                    principal: peer_principal,
                                    authenticated,
                                    sasl_session: None,
                                    sasl_bare_mode: false,
                                };
                                let _ = run_connection(tls_stream, broker.clone(), conn, sd).await;
                            }
                            Err(e) => {
                                tracing::debug!("TLS handshake failed from {client_host}: {e}");
                            }
                        }
                    } else {
                        let authenticated = !broker.config.security_protocol.requires_sasl();
                        let conn = ConnectionState {
                            client_host,
                            principal: Principal::anonymous(),
                            authenticated,
                            sasl_session: None,
                            sasl_bare_mode: false,
                        };
                        let _ = run_connection(stream, broker.clone(), conn, sd).await;
                    }
                    broker.metrics.active_connections.dec();
                });
            }
        }
    }
}

async fn run_connection<S>(
    mut stream: S,
    broker: Arc<BrokerState>,
    mut conn: ConnectionState,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut len_buf = [0u8; 4];
    loop {
        let read_res = tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return Ok(());
                }
                continue;
            }
            r = stream.read_exact(&mut len_buf) => r,
        };
        if let Err(e) = read_res {
            if e.kind() == std::io::ErrorKind::UnexpectedEof {
                return Ok(());
            }
            return Err(e.into());
        }

        let frame_len = i32::from_be_bytes(len_buf);
        if frame_len < 0 || (frame_len as usize) > MAX_FRAME_SIZE {
            anyhow::bail!("invalid Kafka frame length: {frame_len}");
        }

        let mut payload = vec![0u8; frame_len as usize];
        if frame_len > 0 {
            stream.read_exact(&mut payload).await?;
        }

        let frame = match dispatch_request(&broker, &mut conn, Bytes::from(payload)).await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(client_host = %conn.client_host, "kafka dispatch error: {e}");
                return Err(e);
            }
        };
        match frame {
            DispatchResult::Reply(reply) => {
                write_frame(&mut stream, &reply).await?;
            }
            DispatchResult::NoReply => {}
            DispatchResult::CloseWithReply(reply) => {
                let _ = write_frame(&mut stream, &reply).await;
                return Ok(());
            }
        }
    }
}

async fn write_frame<S: AsyncWrite + Unpin>(stream: &mut S, payload: &[u8]) -> anyhow::Result<()> {
    let len =
        i32::try_from(payload.len()).map_err(|_| anyhow::anyhow!("response exceeds i32::MAX"))?;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_all(payload).await?;
    stream.flush().await?;
    Ok(())
}
