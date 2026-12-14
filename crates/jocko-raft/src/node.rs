use crate::network::{
    RaftRpcRequest, RaftRpcResponse, TcpNetworkFactory, send_rpc, serve_raft_rpc,
};
use crate::state::{ClusterMetadata, MetadataCommand, MetadataResponse, RaftPeerNode, TypeConfig};
use crate::storage::{FileLogStore, MetadataStateMachine};
use anyhow::{Context, Result, anyhow};
use openraft::Instant as _;
use openraft::error::ClientWriteError;
use openraft::rt::WatchReceiver;
use openraft::{Config, Raft, ReadPolicy, SnapshotPolicy};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::time::{Duration, Instant, sleep};
use uuid::Uuid;

/// Live quorum state returned for Kafka `DescribeQuorum` (API 55) and CLI cluster diagnostics.
#[derive(Debug, Clone)]
pub struct QuorumInfo {
    pub leader_id: i32,
    pub leader_epoch: i32,
    pub high_watermark: i64,
    pub voters: Vec<QuorumReplicaInfo>,
    pub observers: Vec<QuorumReplicaInfo>,
}

#[derive(Debug, Clone)]
pub struct QuorumReplicaInfo {
    pub replica_id: i32,
    pub log_end_offset: i64,
}

/// Configuration for starting an embedded KRaft-style Raft controller node.
#[derive(Debug, Clone)]
pub struct RaftControllerConfig {
    pub node_id: u64,
    pub bind_addr: String,
    pub advertised_addr: Option<String>,
    pub bootstrap: bool,
    /// Optional explicit initial voters map (`node_id -> raft_addr`) for static cluster bootstrap.
    pub initial_voters: BTreeMap<u64, String>,
    /// Optional peer Raft addresses to dynamically join (`--join`).
    pub join_addrs: Vec<String>,
    pub cluster_id: Option<String>,
}

/// Embedded KRaft-style Raft controller managing replicated cluster metadata without ZooKeeper.
#[derive(Clone)]
pub struct RaftController {
    node_id: u64,
    raft_addr: String,
    bound_addr: SocketAddr,
    raft: Raft<TypeConfig, MetadataStateMachine>,
    state_machine: MetadataStateMachine,
    shutdown_tx: Arc<watch::Sender<bool>>,
}

impl RaftController {
    pub async fn start(cfg: RaftControllerConfig, data_dir: &Path) -> Result<Self> {
        let raft_dir = data_dir.join("raft");
        let log_store = FileLogStore::open(&raft_dir).context("open raft log store")?;
        let (state_machine, _rx) =
            MetadataStateMachine::open(&raft_dir).context("open raft state machine")?;

        let listener = TcpListener::bind(&cfg.bind_addr)
            .await
            .with_context(|| format!("bind raft listener at {}", cfg.bind_addr))?;
        let bound_addr = listener.local_addr()?;
        let advertised_addr = cfg
            .advertised_addr
            .clone()
            .unwrap_or_else(|| bound_addr.to_string());

        let raft_cfg = Arc::new(
            Config {
                cluster_name: "jocko".to_string(),
                heartbeat_interval: 100,
                election_timeout_min: 300,
                election_timeout_max: 500,
                snapshot_policy: SnapshotPolicy::LogsSinceLast(500),
                max_in_snapshot_log_to_keep: 100,
                ..Default::default()
            }
            .validate()
            .context("validate openraft config")?,
        );

        let raft = Raft::new(
            cfg.node_id,
            raft_cfg,
            TcpNetworkFactory,
            log_store,
            state_machine.clone(),
        )
        .await
        .context("initialize openraft node")?;

        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        tokio::spawn(serve_raft_rpc(
            listener,
            raft.clone(),
            state_machine.clone(),
            shutdown_rx,
        ));

        let controller = Self {
            node_id: cfg.node_id,
            raft_addr: advertised_addr.clone(),
            bound_addr,
            raft,
            state_machine,
            shutdown_tx: Arc::new(shutdown_tx),
        };

        // Initialize or join cluster.
        let is_initialized = controller.raft.is_initialized().await.unwrap_or(false);

        if !is_initialized {
            if !cfg.initial_voters.is_empty() && cfg.bootstrap {
                let mut members = BTreeMap::new();
                for (id, addr) in &cfg.initial_voters {
                    members.insert(
                        *id,
                        RaftPeerNode {
                            raft_addr: addr.clone(),
                        },
                    );
                }
                members.entry(cfg.node_id).or_insert_with(|| RaftPeerNode {
                    raft_addr: advertised_addr.clone(),
                });
                let _ = controller.raft.initialize(members).await;
            } else if cfg.bootstrap || (cfg.join_addrs.is_empty() && cfg.initial_voters.is_empty())
            {
                let mut members = BTreeMap::new();
                members.insert(
                    cfg.node_id,
                    RaftPeerNode {
                        raft_addr: advertised_addr.clone(),
                    },
                );
                let _ = controller.raft.initialize(members).await;
            } else if !cfg.join_addrs.is_empty() {
                controller.join_peers(&cfg.join_addrs).await?;
            }
        }

        // Wait briefly for leader election and ensure cluster_id is initialized.
        if controller
            .wait_for_leader(Duration::from_secs(10))
            .await
            .is_ok()
            && controller
                .state_machine
                .metadata_snapshot()
                .cluster_id
                .is_empty()
        {
            let cid = cfg.cluster_id.unwrap_or_else(|| Uuid::new_v4().to_string());
            let _ = controller
                .apply(MetadataCommand::InitCluster { cluster_id: cid })
                .await;
        }

        Ok(controller)
    }

    async fn join_peers(&self, seeds: &[String]) -> Result<()> {
        let mut last_err = "no join seeds provided".to_string();
        for _attempt in 0..20 {
            for seed in seeds {
                let mut target = seed.clone();
                for _hop in 0..4 {
                    match send_rpc(
                        &target,
                        &RaftRpcRequest::JoinCluster {
                            node_id: self.node_id,
                            raft_addr: self.raft_addr.clone(),
                        },
                    )
                    .await
                    {
                        Ok(RaftRpcResponse::JoinOk) => return Ok(()),
                        Ok(RaftRpcResponse::ForwardRedirect {
                            leader_raft_addr: Some(addr),
                            ..
                        }) => {
                            target = addr;
                            continue;
                        }
                        Ok(RaftRpcResponse::Error(e)) => {
                            last_err = e;
                            break;
                        }
                        Ok(other) => {
                            last_err = format!("unexpected join response: {other:?}");
                            break;
                        }
                        Err(e) => {
                            last_err = e;
                            break;
                        }
                    }
                }
            }
            sleep(Duration::from_millis(200)).await;
        }
        Err(anyhow!("failed to join raft cluster: {last_err}"))
    }

    /// Apply a `MetadataCommand` through Raft consensus, automatically forwarding to the
    /// current leader if this node is a follower (KIP-590 controller forwarding).
    pub async fn apply(&self, cmd: MetadataCommand) -> Result<MetadataResponse> {
        self.apply_with_timeout(cmd, Duration::from_secs(15)).await
    }

    /// Apply a `MetadataCommand` through Raft consensus with an explicit deadline.
    pub async fn apply_with_timeout(
        &self,
        cmd: MetadataCommand,
        max_wait: Duration,
    ) -> Result<MetadataResponse> {
        let deadline = Instant::now() + max_wait;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(anyhow!("timed out applying metadata command"));
            }
            let write_res =
                match tokio::time::timeout(remaining, self.raft.client_write(cmd.clone())).await {
                    Ok(res) => res,
                    Err(_) => return Err(anyhow!("timed out waiting for raft quorum commit")),
                };
            match write_res {
                Ok(resp) => return Ok(resp.data),
                Err(err) => {
                    if let Some(ClientWriteError::ForwardToLeader(fwd)) = err.api_error()
                        && let Some(leader_node) = &fwd.leader_node
                    {
                        let mut rx = self.state_machine.subscribe();
                        let fwd_rem = deadline.saturating_duration_since(Instant::now());
                        let fwd_res = tokio::time::timeout(
                            fwd_rem,
                            send_rpc(
                                &leader_node.raft_addr,
                                &RaftRpcRequest::ForwardCommand(cmd.clone()),
                            ),
                        )
                        .await;
                        match fwd_res {
                            Ok(Ok(RaftRpcResponse::ForwardOk { response, version })) => {
                                // Wait until the local state machine applies at least `version`.
                                // Fail closed on timeout so callers (e.g. BrokerHeartbeat lease
                                // renewal) never treat stale local metadata as caught up.
                                let wait_dur = deadline
                                    .saturating_duration_since(Instant::now())
                                    .min(Duration::from_secs(2));
                                let synced = tokio::time::timeout(wait_dur, async {
                                    while *rx.borrow() < version {
                                        if rx.changed().await.is_err() {
                                            break;
                                        }
                                    }
                                })
                                .await
                                .is_ok()
                                    && *rx.borrow() >= version;
                                if !synced {
                                    return Err(anyhow!(
                                        "timed out waiting for local state machine to reach version {version}"
                                    ));
                                }
                                return Ok(response);
                            }
                            Ok(Ok(RaftRpcResponse::ForwardRedirect { .. }))
                            | Ok(Err(_))
                            | Err(_) => {
                                if Instant::now() >= deadline {
                                    return Err(anyhow!(
                                        "timed out forwarding metadata command to leader"
                                    ));
                                }
                                sleep(Duration::from_millis(100)).await;
                                continue;
                            }
                            Ok(Ok(RaftRpcResponse::Error(e))) => {
                                return Err(anyhow!("leader rejected metadata command: {e}"));
                            }
                            Ok(Ok(other)) => {
                                return Err(anyhow!("unexpected forward response: {other:?}"));
                            }
                        }
                    }

                    if Instant::now() >= deadline {
                        return Err(anyhow!("raft write failed: {err}"));
                    }
                    sleep(Duration::from_millis(100)).await;
                }
            }
        }
    }

    /// Apply a `MetadataCommand` strictly as the local Raft leader without ever forwarding
    /// to another node. Used for coordinator and controller writes so a deposed leader can
    /// never forward a stale pre-failover snapshot to a newer leader and clobber metadata.
    pub async fn apply_as_leader(
        &self,
        cmd: MetadataCommand,
        max_wait: Duration,
    ) -> Result<MetadataResponse> {
        if self.leader_id() != Some(self.node_id) {
            return Err(anyhow!(
                "not raft leader; refusing to forward leader-only metadata write"
            ));
        }
        match tokio::time::timeout(max_wait, self.raft.client_write(cmd)).await {
            Ok(Ok(resp)) => Ok(resp.data),
            Ok(Err(err)) => {
                if matches!(err.api_error(), Some(ClientWriteError::ForwardToLeader(_))) {
                    return Err(anyhow!("not raft leader (ForwardToLeader)"));
                }
                Err(anyhow!("leader-local raft write failed: {err}"))
            }
            Err(_) => Err(anyhow!(
                "timed out waiting for leader-local raft quorum commit"
            )),
        }
    }

    pub async fn wait_for_leader(&self, max_wait: Duration) -> Result<u64> {
        let deadline = Instant::now() + max_wait;
        loop {
            if let Some(leader) = self.leader_id() {
                return Ok(leader);
            }
            if Instant::now() >= deadline {
                return Err(anyhow!("timed out waiting for raft leader election"));
            }
            sleep(Duration::from_millis(50)).await;
        }
    }

    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    pub fn raft_addr(&self) -> &str {
        &self.raft_addr
    }

    pub fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    /// Returns true if this node is the current Raft leader AND holds a fresh quorum lease
    /// (for multi-voter clusters, a quorum ack within `election_timeout_min`).
    pub fn is_leader(&self) -> bool {
        self.has_quorum_lease()
    }

    /// Returns true if this node is the Raft leader and has a fresh quorum heartbeat lease
    /// (strictly below `election_timeout_min` = 300ms for multi-voter clusters).
    pub fn has_quorum_lease(&self) -> bool {
        let m = self.raft.metrics().borrow_watched().clone();
        if m.current_leader != Some(self.node_id) {
            return false;
        }
        let voter_count = m.membership_config.membership().voter_ids().count();
        if voter_count <= 1 {
            return true;
        }
        m.last_quorum_acked
            .is_some_and(|acked| acked.elapsed() <= Duration::from_millis(280))
    }

    /// Confirm linearizable leadership with a Raft quorum (`ReadIndex`) and ensure all
    /// committed log entries up to the read index have been applied to the local state machine.
    pub async fn ensure_linearizable(&self, max_wait: Duration) -> Result<()> {
        match tokio::time::timeout(
            max_wait,
            self.raft.ensure_linearizable(ReadPolicy::ReadIndex),
        )
        .await
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(anyhow!("linearizable read check failed: {e}")),
            Err(_) => Err(anyhow!("timed out waiting for linearizable quorum read")),
        }
    }

    pub fn leader_id(&self) -> Option<u64> {
        self.raft.metrics().borrow_watched().current_leader
    }

    pub fn current_term(&self) -> u64 {
        self.raft.metrics().borrow_watched().current_term
    }

    pub fn last_log_index(&self) -> u64 {
        self.raft
            .metrics()
            .borrow_watched()
            .last_log_index
            .unwrap_or(0)
    }

    pub fn last_applied_index(&self) -> u64 {
        self.raft
            .metrics()
            .borrow_watched()
            .last_applied
            .map(|id| id.index)
            .unwrap_or(0)
    }

    pub fn quorum_info(&self) -> QuorumInfo {
        let m = self.raft.metrics().borrow_watched().clone();
        let leader_id = m.current_leader.map(|id| id as i32).unwrap_or(-1);
        let leader_epoch = m.current_term as i32;
        let high_watermark = m.last_applied.map(|l| l.index as i64).unwrap_or(0);
        let mut voters = Vec::new();
        let mut observers = Vec::new();

        let voter_ids: std::collections::BTreeSet<u64> =
            m.membership_config.membership().voter_ids().collect();

        for (id, _) in m.membership_config.membership().nodes() {
            let leo = if Some(*id) == m.current_leader {
                m.last_log_index.unwrap_or(0) as i64
            } else {
                m.replication
                    .as_ref()
                    .and_then(|rep| rep.get(id))
                    .and_then(|opt| opt.map(|l| l.index as i64))
                    .unwrap_or(high_watermark)
            };
            let info = QuorumReplicaInfo {
                replica_id: *id as i32,
                log_end_offset: leo,
            };
            if voter_ids.contains(id) {
                voters.push(info);
            } else {
                observers.push(info);
            }
        }

        QuorumInfo {
            leader_id,
            leader_epoch,
            high_watermark,
            voters,
            observers,
        }
    }

    pub fn metadata(&self) -> ClusterMetadata {
        self.state_machine.metadata_snapshot()
    }

    pub fn metadata_arc(&self) -> Arc<ClusterMetadata> {
        self.state_machine.metadata_arc()
    }

    #[inline]
    pub fn metadata_epoch(&self) -> u64 {
        self.state_machine.metadata_epoch()
    }

    pub fn with_metadata<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&ClusterMetadata) -> R,
    {
        self.state_machine.with_metadata(f)
    }

    pub fn subscribe_metadata_changes(&self) -> watch::Receiver<u64> {
        self.state_machine.subscribe()
    }

    pub async fn shutdown(&self) -> Result<()> {
        let _ = self.shutdown_tx.send(true);
        let _ = self.raft.shutdown().await;
        Ok(())
    }
}
