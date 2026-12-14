use crate::state::{MetadataCommand, MetadataResponse, RaftPeerNode, TypeConfig};
use crate::storage::MetadataStateMachine;
use openraft::alias::{SnapshotMetaOf, SnapshotOf, VoteOf};
use openraft::error::{ClientWriteError, RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, SnapshotResponse, StreamAppendResult, VoteRequest,
    VoteResponse,
};
use openraft::rt::WatchReceiver;
use openraft::{AnyError, OptionalSend, Raft, Snapshot};
use serde::{Deserialize, Serialize};
use std::future::Future;
use std::io::Cursor;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Duration, timeout};

/// Wire RPC request envelope over Jocko's inter-broker Raft TCP port.
#[derive(Debug, Serialize, Deserialize)]
pub enum RaftRpcRequest {
    AppendEntries(AppendEntriesRequest<TypeConfig>),
    Vote(VoteRequest<TypeConfig>),
    PreVote(VoteRequest<TypeConfig>),
    InstallSnapshot {
        vote: VoteOf<TypeConfig>,
        meta: SnapshotMetaOf<TypeConfig>,
        data: Vec<u8>,
    },
    /// KIP-590 controller request forwarding from a follower broker to the Raft leader.
    ForwardCommand(MetadataCommand),
    /// Dynamic cluster join request from a new broker.
    JoinCluster {
        node_id: u64,
        raft_addr: String,
    },
}

/// Wire RPC response envelope over Jocko's inter-broker Raft TCP port.
#[derive(Debug, Serialize, Deserialize)]
pub enum RaftRpcResponse {
    AppendEntries(StreamAppendResult<TypeConfig>),
    Vote(VoteResponse<TypeConfig>),
    InstallSnapshot(SnapshotResponse<TypeConfig>),
    ForwardOk {
        response: MetadataResponse,
        version: u64,
    },
    ForwardRedirect {
        leader_id: Option<u64>,
        leader_raft_addr: Option<String>,
    },
    JoinOk,
    Error(String),
}

pub async fn send_rpc(addr: &str, req: &RaftRpcRequest) -> Result<RaftRpcResponse, String> {
    let payload = serde_json::to_vec(req).map_err(|e| format!("encode rpc: {e}"))?;
    let mut stream = timeout(Duration::from_secs(5), TcpStream::connect(addr))
        .await
        .map_err(|_| format!("connect timeout to {addr}"))?
        .map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = stream.set_nodelay(true);

    let len = u32::try_from(payload.len()).map_err(|_| "rpc payload too large".to_string())?;
    stream
        .write_all(&len.to_be_bytes())
        .await
        .map_err(|e| format!("write len: {e}"))?;
    stream
        .write_all(&payload)
        .await
        .map_err(|e| format!("write payload: {e}"))?;
    stream.flush().await.map_err(|e| format!("flush: {e}"))?;

    let mut resp_len_buf = [0u8; 4];
    timeout(
        Duration::from_secs(10),
        stream.read_exact(&mut resp_len_buf),
    )
    .await
    .map_err(|_| format!("read timeout from {addr}"))?
    .map_err(|e| format!("read len: {e}"))?;
    let resp_len = u32::from_be_bytes(resp_len_buf) as usize;
    if resp_len > 64 * 1024 * 1024 {
        return Err(format!("rpc response too large: {resp_len}"));
    }
    let mut resp_buf = vec![0u8; resp_len];
    timeout(Duration::from_secs(10), stream.read_exact(&mut resp_buf))
        .await
        .map_err(|_| format!("read body timeout from {addr}"))?
        .map_err(|e| format!("read body: {e}"))?;

    serde_json::from_slice(&resp_buf).map_err(|e| format!("decode rpc response: {e}"))
}

/// Serve incoming Raft & controller-forwarding RPCs on `listener`.
pub async fn serve_raft_rpc(
    listener: TcpListener,
    raft: Raft<TypeConfig, MetadataStateMachine>,
    state_machine: MetadataStateMachine,
    mut shutdown: tokio::sync::watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            accepted = listener.accept() => {
                let Ok((mut stream, _)) = accepted else {
                    continue;
                };
                let _ = stream.set_nodelay(true);
                let raft = raft.clone();
                let sm = state_machine.clone();
                tokio::spawn(async move {
                    let _ = handle_connection(&mut stream, &raft, &sm).await;
                });
            }
        }
    }
}

async fn handle_connection(
    stream: &mut TcpStream,
    raft: &Raft<TypeConfig, MetadataStateMachine>,
    state_machine: &MetadataStateMachine,
) -> anyhow::Result<()> {
    let mut len_buf = [0u8; 4];
    stream.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > 64 * 1024 * 1024 {
        anyhow::bail!("rpc request too large: {len}");
    }
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    let req: RaftRpcRequest = serde_json::from_slice(&buf)?;

    let resp = match req {
        RaftRpcRequest::AppendEntries(rpc) => match raft.append_entries(rpc).await {
            Ok(res) => RaftRpcResponse::AppendEntries(res.map_err(Into::into)),
            Err(e) => RaftRpcResponse::Error(e.to_string()),
        },
        RaftRpcRequest::Vote(rpc) => match raft.vote(rpc).await {
            Ok(res) => RaftRpcResponse::Vote(res),
            Err(e) => RaftRpcResponse::Error(e.to_string()),
        },
        RaftRpcRequest::PreVote(rpc) => match raft.pre_vote(rpc).await {
            Ok(res) => RaftRpcResponse::Vote(res),
            Err(e) => RaftRpcResponse::Error(e.to_string()),
        },
        RaftRpcRequest::InstallSnapshot { vote, meta, data } => {
            let snap = Snapshot {
                meta,
                snapshot: Cursor::new(data),
            };
            match raft.install_full_snapshot(vote, snap).await {
                Ok(res) => RaftRpcResponse::InstallSnapshot(res),
                Err(e) => RaftRpcResponse::Error(e.to_string()),
            }
        }
        RaftRpcRequest::ForwardCommand(cmd) => match raft.client_write(cmd).await {
            Ok(res) => RaftRpcResponse::ForwardOk {
                response: res.data,
                version: state_machine.metadata_snapshot().version,
            },
            Err(e) => {
                if let Some(ClientWriteError::ForwardToLeader(fwd)) = e.api_error() {
                    RaftRpcResponse::ForwardRedirect {
                        leader_id: fwd.leader_id,
                        leader_raft_addr: fwd.leader_node.as_ref().map(|n| n.raft_addr.clone()),
                    }
                } else {
                    RaftRpcResponse::Error(e.to_string())
                }
            }
        },
        RaftRpcRequest::JoinCluster { node_id, raft_addr } => {
            let node = RaftPeerNode { raft_addr };
            match raft.add_learner(node_id, node, true).await {
                Ok(_) => {
                    let metrics = raft.metrics().borrow_watched().clone();
                    let mut voters: std::collections::BTreeSet<u64> =
                        metrics.membership_config.membership().voter_ids().collect();
                    voters.insert(node_id);
                    match raft.change_membership(voters, false).await {
                        Ok(_) => RaftRpcResponse::JoinOk,
                        Err(e) => {
                            if let Some(ClientWriteError::ForwardToLeader(fwd)) = e.api_error() {
                                RaftRpcResponse::ForwardRedirect {
                                    leader_id: fwd.leader_id,
                                    leader_raft_addr: fwd
                                        .leader_node
                                        .as_ref()
                                        .map(|n| n.raft_addr.clone()),
                                }
                            } else {
                                RaftRpcResponse::Error(e.to_string())
                            }
                        }
                    }
                }
                Err(e) => {
                    if let Some(ClientWriteError::ForwardToLeader(fwd)) = e.api_error() {
                        RaftRpcResponse::ForwardRedirect {
                            leader_id: fwd.leader_id,
                            leader_raft_addr: fwd.leader_node.as_ref().map(|n| n.raft_addr.clone()),
                        }
                    } else {
                        RaftRpcResponse::Error(e.to_string())
                    }
                }
            }
        }
    };

    let out = serde_json::to_vec(&resp)?;
    stream.write_all(&(out.len() as u32).to_be_bytes()).await?;
    stream.write_all(&out).await?;
    stream.flush().await?;
    Ok(())
}

/// OpenRaft TCP network factory.
#[derive(Debug, Default, Clone)]
pub struct TcpNetworkFactory;

pub struct TcpNetworkClient {
    target_addr: String,
}

impl RaftNetworkFactory<TypeConfig> for TcpNetworkFactory {
    type Network = TcpNetworkClient;

    async fn new_client(&mut self, _target: u64, node: &RaftPeerNode) -> Self::Network {
        TcpNetworkClient {
            target_addr: node.raft_addr.clone(),
        }
    }
}

impl RaftNetworkV2<TypeConfig> for TcpNetworkClient {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        match send_rpc(&self.target_addr, &RaftRpcRequest::AppendEntries(rpc)).await {
            Ok(RaftRpcResponse::AppendEntries(res)) => Ok(res.map_err(Into::into)),
            Ok(RaftRpcResponse::Error(e)) => {
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(e))))
            }
            Ok(other) => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                format!("unexpected append_entries response: {other:?}"),
            )))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(e)))),
        }
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match send_rpc(&self.target_addr, &RaftRpcRequest::Vote(rpc)).await {
            Ok(RaftRpcResponse::Vote(res)) => Ok(res),
            Ok(RaftRpcResponse::Error(e)) => {
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(e))))
            }
            Ok(other) => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                format!("unexpected vote response: {other:?}"),
            )))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(e)))),
        }
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        match send_rpc(&self.target_addr, &RaftRpcRequest::PreVote(rpc)).await {
            Ok(RaftRpcResponse::Vote(res)) => Ok(res),
            Ok(RaftRpcResponse::Error(e)) => {
                Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(e))))
            }
            Ok(other) => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(
                format!("unexpected pre_vote response: {other:?}"),
            )))),
            Err(e) => Err(RPCError::Unreachable(Unreachable::new(&AnyError::error(e)))),
        }
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, Self::SnapshotData>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let req = RaftRpcRequest::InstallSnapshot {
            vote,
            meta: snapshot.meta,
            data: snapshot.snapshot.into_inner(),
        };
        match send_rpc(&self.target_addr, &req).await {
            Ok(RaftRpcResponse::InstallSnapshot(res)) => Ok(res),
            Ok(RaftRpcResponse::Error(e)) => Err(StreamingError::Unreachable(Unreachable::new(
                &AnyError::error(e),
            ))),
            Ok(other) => Err(StreamingError::Unreachable(Unreachable::new(
                &AnyError::error(format!("unexpected snapshot response: {other:?}")),
            ))),
            Err(e) => Err(StreamingError::Unreachable(Unreachable::new(
                &AnyError::error(e),
            ))),
        }
    }
}
