use crate::broker::BrokerState;
use crate::handlers::messaging::{FetchWirePlan, FetchWireSegment, SingleFetchWirePlan};
use crate::handlers::{ConnectionState, DispatchResult, dispatch_produce_group, dispatch_request};
use crate::metrics::{ConnectionMetrics, LOCAL_METRICS_FLUSH_INTERVAL};
use bytes::{Buf, BytesMut};
use jocko_security::{Principal, extract_peer_principal};
use kafka_protocol::messages::ApiKey;
use kafka_protocol::protocol::StrBytes;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::server::TlsStream;

/// Maximum incoming Kafka wire frame size (128 MiB guard).
const MAX_FRAME_SIZE: usize = 128 * 1024 * 1024;

/// Initial per-connection read buffer capacity (256 KiB; absorbs an 8-frame 16 KiB Produce pipeline
/// with room to reclaim in place without reallocating).
const READ_BUF_CAPACITY: usize = 256 * 1024;
/// Minimum spare capacity kept before reading from the socket. Kept well below `READ_BUF_CAPACITY`
/// so `BytesMut::reserve` reclaims the backing buffer in place when `refcount == 1`.
const READ_BUF_MIN_SPARE: usize = 144 * 1024;
/// Maximum number of pipelined replies coalesced into a single `write_all` when additional
/// complete frames are already buffered in `read_buf`.
const MAX_COALESCED_REPLIES: usize = 8;
/// Maximum byte length of coalesced pipelined replies before flushing immediately.
const MAX_COALESCED_BYTES: usize = 8 * 1024;

/// Minimum file payload size to use `sendfile()` instead of a single buffered `write_all`.
#[cfg(target_os = "linux")]
const SENDFILE_MIN_BYTES: usize = 4096;

trait FrameTransport: AsyncRead + AsyncWrite + Unpin {
    /// Non-blocking opportunistic drain of any additional bytes already sitting in the kernel
    /// socket buffer so pipelined Produce bursts coalesce into larger `writev` groups with zero wait.
    fn try_read_more(&mut self, _buf: &mut BytesMut) {}

    fn write_framed<'a>(
        &'a mut self,
        framed: &'a [u8],
    ) -> impl Future<Output = anyhow::Result<()>> + Send + 'a;

    fn write_fetch_plan<'a>(
        &'a mut self,
        plan: &'a FetchWirePlan,
    ) -> impl Future<Output = anyhow::Result<()>> + Send + 'a;

    fn write_single_fetch_plan<'a>(
        &'a mut self,
        header_buf: &'a [u8; 256],
        plan: &'a SingleFetchWirePlan,
    ) -> impl Future<Output = anyhow::Result<()>> + Send + 'a;
}

impl FrameTransport for TcpStream {
    #[inline]
    fn try_read_more(&mut self, buf: &mut BytesMut) {
        if buf.capacity() - buf.len() >= 16 * 1024 {
            let _ = self.try_read_buf(buf);
        }
    }

    async fn write_framed(&mut self, framed: &[u8]) -> anyhow::Result<()> {
        self.write_all(framed).await?;
        Ok(())
    }

    async fn write_fetch_plan(&mut self, plan: &FetchWirePlan) -> anyhow::Result<()> {
        #[cfg(target_os = "linux")]
        {
            if plan.file_bytes >= SENDFILE_MIN_BYTES {
                let has_trailing_bytes = matches!(
                    plan.segments.last(),
                    Some(FetchWireSegment::Bytes(b)) if !b.is_empty()
                );
                let last_idx = plan.segments.len().saturating_sub(1);
                for (idx, seg) in plan.segments.iter().enumerate() {
                    match seg {
                        FetchWireSegment::Bytes(b) => {
                            if b.is_empty() {
                                continue;
                            }
                            if idx < last_idx && has_trailing_bytes {
                                send_more_all(self, b).await?;
                            } else {
                                self.write_all(b).await?;
                            }
                        }
                        FetchWireSegment::File(slice) => {
                            if slice.len > 0 {
                                sendfile_all(self, &slice.file, slice.position, slice.len).await?;
                            }
                        }
                    }
                }
                return Ok(());
            }
        }
        let framed = plan.to_framed_bytes()?;
        self.write_all(&framed).await?;
        Ok(())
    }

    async fn write_single_fetch_plan(
        &mut self,
        header_buf: &[u8; 256],
        plan: &SingleFetchWirePlan,
    ) -> anyhow::Result<()> {
        #[cfg(target_os = "linux")]
        {
            if plan.file_slice.len >= SENDFILE_MIN_BYTES {
                const ZERO_TRAILER: [u8; 4] = [0u8; 4];
                send_more_all(self, &header_buf[..plan.header_len]).await?;
                sendfile_all(
                    self,
                    &plan.file_slice.file,
                    plan.file_slice.position,
                    plan.file_slice.len,
                )
                .await?;
                if plan.trailer_len > 0 {
                    self.write_all(&ZERO_TRAILER[..plan.trailer_len]).await?;
                }
                return Ok(());
            }
        }
        let framed = plan.to_framed_bytes(header_buf)?;
        self.write_all(&framed).await?;
        Ok(())
    }
}

impl FrameTransport for TlsStream<TcpStream> {
    async fn write_framed(&mut self, framed: &[u8]) -> anyhow::Result<()> {
        self.write_all(framed).await?;
        self.flush().await?;
        Ok(())
    }

    async fn write_fetch_plan(&mut self, plan: &FetchWirePlan) -> anyhow::Result<()> {
        let framed = plan.to_framed_bytes()?;
        self.write_all(&framed).await?;
        self.flush().await?;
        Ok(())
    }

    async fn write_single_fetch_plan(
        &mut self,
        header_buf: &[u8; 256],
        plan: &SingleFetchWirePlan,
    ) -> anyhow::Result<()> {
        let framed = plan.to_framed_bytes(header_buf)?;
        self.write_all(&framed).await?;
        self.flush().await?;
        Ok(())
    }
}

#[cfg(target_os = "linux")]
async fn send_more_all(stream: &TcpStream, mut data: &[u8]) -> std::io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let fd = stream.as_raw_fd();
    while !data.is_empty() {
        let res = stream.try_io(tokio::io::Interest::WRITABLE, || {
            // SAFETY: `fd` is a valid open socket descriptor borrowed from `stream` and `data`
            // is a valid byte slice for the duration of this call.
            let n = unsafe {
                libc::send(
                    fd,
                    data.as_ptr().cast(),
                    data.len(),
                    libc::MSG_MORE | libc::MSG_NOSIGNAL,
                )
            };
            if n >= 0 {
                Ok(n as usize)
            } else {
                Err(std::io::Error::last_os_error())
            }
        });
        match res {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::WriteZero,
                    "failed to write whole buffer",
                ));
            }
            Ok(n) => data = &data[n..],
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                stream.writable().await?;
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(target_os = "linux")]
async fn sendfile_all(
    stream: &TcpStream,
    file: &std::fs::File,
    mut offset: u64,
    mut remaining: usize,
) -> std::io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let out_fd = stream.as_raw_fd();
    let in_fd = file.as_raw_fd();
    while remaining > 0 {
        let mut off = libc::off_t::try_from(offset).map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "file offset overflow")
        })?;
        let chunk = remaining.min(0x7ffff000);
        let res = stream.try_io(tokio::io::Interest::WRITABLE, || {
            // SAFETY: `out_fd` and `in_fd` are valid open file descriptors borrowed for the
            // duration of this call, and `off` is a valid mutable stack variable.
            let n = unsafe { libc::sendfile(out_fd, in_fd, &mut off, chunk) };
            if n >= 0 {
                Ok(n as usize)
            } else {
                Err(std::io::Error::last_os_error())
            }
        });
        match res {
            Ok(0) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "sendfile reached unexpected EOF",
                ));
            }
            Ok(n) => {
                offset += n as u64;
                remaining -= n;
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                stream.writable().await?;
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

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
                let client_host = StrBytes::from_string(peer_addr.ip().to_string());

                tokio::spawn(async move {
                    broker.metrics.active_connections.inc();
                    if let Some(acceptor) = tls {
                        match acceptor.accept(stream).await {
                            Ok(tls_stream) => {
                                let peer_principal = extract_peer_principal(tls_stream.get_ref().1)
                                    .unwrap_or_else(Principal::anonymous);
                                let authenticated = !broker.config.security_protocol.requires_sasl();
                                let conn = ConnectionState::new(
                                    client_host,
                                    Arc::new(peer_principal),
                                    authenticated,
                                );
                                let _ = run_connection(tls_stream, broker.clone(), conn, sd).await;
                            }
                            Err(e) => {
                                tracing::debug!("TLS handshake failed from {client_host}: {e}");
                            }
                        }
                    } else {
                        let authenticated = !broker.config.security_protocol.requires_sasl();
                        let conn = ConnectionState::new(
                            client_host,
                            Arc::new(Principal::anonymous()),
                            authenticated,
                        );
                        let _ = run_connection(stream, broker.clone(), conn, sd).await;
                    }
                    broker.metrics.active_connections.dec();
                });
            }
        }
    }
}

async fn read_next_frame<S: AsyncRead + Unpin>(
    stream: &mut S,
    buf: &mut BytesMut,
    shutdown: &mut watch::Receiver<bool>,
    conn_metrics: &mut ConnectionMetrics,
    mut metrics_flush_sleep: Pin<&mut tokio::time::Sleep>,
) -> anyhow::Result<Option<BytesMut>> {
    while buf.len() < 4 {
        if buf.capacity() - buf.len() < READ_BUF_MIN_SPARE {
            buf.reserve(READ_BUF_MIN_SPARE);
        }
        let n = tokio::select! {
            biased;
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    return Ok(None);
                }
                continue;
            }
            r = stream.read_buf(buf) => r?,
            _ = &mut metrics_flush_sleep, if conn_metrics.has_pending() => {
                conn_metrics.flush();
                metrics_flush_sleep
                    .as_mut()
                    .reset(tokio::time::Instant::now() + LOCAL_METRICS_FLUSH_INTERVAL);
                continue;
            }
        };
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
        }
    }

    let frame_len = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    if frame_len < 0 || (frame_len as usize) > MAX_FRAME_SIZE {
        anyhow::bail!("invalid Kafka frame length: {frame_len}");
    }
    let frame_len = frame_len as usize;
    let total_needed = 4 + frame_len;
    if buf.len() < total_needed {
        let missing = total_needed - buf.len();
        buf.reserve(missing.max(READ_BUF_MIN_SPARE));
        while buf.len() < total_needed {
            let n = stream.read_buf(buf).await?;
            if n == 0 {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof).into());
            }
        }
    }

    buf.advance(4);
    Ok(Some(buf.split_to(frame_len)))
}

#[inline]
fn has_complete_frame(buf: &BytesMut) -> bool {
    if buf.len() < 4 {
        return false;
    }
    let frame_len = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    frame_len >= 0 && (frame_len as usize) <= MAX_FRAME_SIZE && buf.len() >= 4 + frame_len as usize
}

#[inline]
fn is_produce_frame(frame: &[u8]) -> bool {
    frame.len() >= 8 && i16::from_be_bytes([frame[0], frame[1]]) == ApiKey::Produce as i16
}

#[inline]
fn next_complete_frame_is_produce(buf: &BytesMut) -> bool {
    if buf.len() < 12 {
        return false;
    }
    let frame_len = i32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]]);
    frame_len >= 8
        && (frame_len as usize) <= MAX_FRAME_SIZE
        && buf.len() >= 4 + frame_len as usize
        && i16::from_be_bytes([buf[4], buf[5]]) == ApiKey::Produce as i16
}

async fn run_connection<S>(
    mut stream: S,
    broker: Arc<BrokerState>,
    mut conn: ConnectionState,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()>
where
    S: FrameTransport,
{
    let mut read_buf = BytesMut::with_capacity(READ_BUF_CAPACITY);
    let mut pending_out = BytesMut::with_capacity(1024);
    let mut fetch_hdr_buf = [0u8; 256];
    let mut produce_frames: Vec<BytesMut> = Vec::with_capacity(MAX_COALESCED_REPLIES);
    let mut group_results: Vec<jocko_storage::Result<jocko_storage::AppendResult>> =
        Vec::with_capacity(MAX_COALESCED_REPLIES);
    let mut pending_replies = 0usize;
    let mut conn_metrics = broker.metrics.new_connection_metrics();
    let metrics_flush_sleep = tokio::time::sleep(LOCAL_METRICS_FLUSH_INTERVAL);
    tokio::pin!(metrics_flush_sleep);
    let requires_sasl = broker.config.security_protocol.requires_sasl();
    loop {
        if !pending_out.is_empty() && !has_complete_frame(&read_buf) {
            stream.write_framed(&pending_out).await?;
            pending_out.clear();
            pending_replies = 0;
        }

        let Some(payload) = read_next_frame(
            &mut stream,
            &mut read_buf,
            &mut shutdown,
            &mut conn_metrics,
            metrics_flush_sleep.as_mut(),
        )
        .await?
        else {
            if !pending_out.is_empty() {
                stream.write_framed(&pending_out).await?;
            }
            return Ok(());
        };

        // Group-commit pipelined Produce frames already buffered in `read_buf`.
        if !conn.sasl_bare_mode
            && (!requires_sasl || conn.authenticated)
            && is_produce_frame(&payload)
        {
            // Opportunistically drain any additional Produce frames already in the kernel socket
            // buffer without blocking, maximizing single-lock `writev` group size.
            if read_buf.len() < 128 * 1024 {
                stream.try_read_more(&mut read_buf);
            }
            if next_complete_frame_is_produce(&read_buf) {
                produce_frames.clear();
                produce_frames.push(payload);
                while produce_frames.len() < MAX_COALESCED_REPLIES
                    && next_complete_frame_is_produce(&read_buf)
                {
                    let frame_len =
                        i32::from_be_bytes([read_buf[0], read_buf[1], read_buf[2], read_buf[3]])
                            as usize;
                    read_buf.advance(4);
                    produce_frames.push(read_buf.split_to(frame_len));
                }
                let close_reply = match dispatch_produce_group(
                    &broker,
                    &mut conn,
                    &mut conn_metrics,
                    &mut pending_out,
                    &mut fetch_hdr_buf,
                    &mut produce_frames,
                    &mut group_results,
                )
                .await
                {
                    Ok(r) => r,
                    Err(e) => {
                        tracing::warn!(client_host = %conn.client_host, "kafka dispatch error: {e}");
                        return Err(e);
                    }
                };
                produce_frames.clear();
                if let Some(reply) = close_reply {
                    if !pending_out.is_empty() {
                        let _ = stream.write_framed(&pending_out).await;
                    }
                    let _ = stream.write_framed(&reply).await;
                    return Ok(());
                }
                if !pending_out.is_empty() {
                    stream.write_framed(&pending_out).await?;
                    pending_out.clear();
                    pending_replies = 0;
                }
                continue;
            }
        }

        let frame = match dispatch_request(
            &broker,
            &mut conn,
            &mut conn_metrics,
            &mut pending_out,
            &mut fetch_hdr_buf,
            payload,
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(client_host = %conn.client_host, "kafka dispatch error: {e}");
                return Err(e);
            }
        };
        match frame {
            DispatchResult::Reply(reply) => {
                let more_ready = has_complete_frame(&read_buf);
                if pending_out.is_empty() && !more_ready {
                    stream.write_framed(&reply).await?;
                } else {
                    pending_out.extend_from_slice(&reply);
                    pending_replies += 1;
                    if !more_ready
                        || pending_replies >= MAX_COALESCED_REPLIES
                        || pending_out.len() >= MAX_COALESCED_BYTES
                    {
                        stream.write_framed(&pending_out).await?;
                        pending_out.clear();
                        pending_replies = 0;
                    }
                }
            }
            DispatchResult::ReplyInPendingOut => {
                pending_replies += 1;
                if !has_complete_frame(&read_buf)
                    || pending_replies >= MAX_COALESCED_REPLIES
                    || pending_out.len() >= MAX_COALESCED_BYTES
                {
                    stream.write_framed(&pending_out).await?;
                    pending_out.clear();
                    pending_replies = 0;
                }
            }
            DispatchResult::FetchPlan(plan) => {
                if !pending_out.is_empty() {
                    stream.write_framed(&pending_out).await?;
                    pending_out.clear();
                    pending_replies = 0;
                }
                stream.write_fetch_plan(&plan).await?;
            }
            DispatchResult::FetchFast(plan) => {
                if !pending_out.is_empty() {
                    stream.write_framed(&pending_out).await?;
                    pending_out.clear();
                    pending_replies = 0;
                }
                stream
                    .write_single_fetch_plan(&fetch_hdr_buf, &plan)
                    .await?;
            }
            DispatchResult::NoReply => {}
            DispatchResult::CloseWithReply(reply) => {
                if !pending_out.is_empty() {
                    let _ = stream.write_framed(&pending_out).await;
                }
                let _ = stream.write_framed(&reply).await;
                return Ok(());
            }
        }
    }
}
