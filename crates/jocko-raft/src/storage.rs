use crate::state::{ClusterMetadata, MetadataResponse, TypeConfig};
use futures::TryStreamExt;
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine, Snapshot, SnapshotMeta,
};
use openraft::{EntryPayload, OptionalSend};
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fmt::Debug;
use std::fs;
use std::io::{self, Cursor, Write};
use std::ops::RangeBounds;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::watch;

#[derive(Debug, Default, Serialize, Deserialize)]
struct PersistedLogState {
    vote: Option<VoteOf<TypeConfig>>,
    committed: Option<LogIdOf<TypeConfig>>,
    last_purged_log_id: Option<LogIdOf<TypeConfig>>,
    entries: BTreeMap<u64, EntryOf<TypeConfig>>,
}

/// Atomically write `bytes` to `path` via `<path>.tmp`, fsyncing both file and parent directory.
fn atomic_write_fsync(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let tmp = path.with_extension("json.tmp");
    {
        let mut f = fs::File::create(&tmp)?;
        f.write_all(bytes)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        fs::File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// Durable file-backed Raft log storage persisted under `<data_dir>/raft/log.json`.
#[derive(Debug, Clone)]
pub struct FileLogStore {
    path: PathBuf,
    inner: Arc<RwLock<PersistedLogState>>,
}

impl FileLogStore {
    pub fn open(raft_dir: &Path) -> io::Result<Self> {
        fs::create_dir_all(raft_dir)?;
        let path = raft_dir.join("log.json");
        let tmp = path.with_extension("json.tmp");
        if tmp.exists() {
            let _ = fs::remove_file(&tmp);
        }
        let state = if path.exists() {
            let data = fs::read(&path)?;
            serde_json::from_slice(&data).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("corrupt raft log store {}: {e}", path.display()),
                )
            })?
        } else {
            PersistedLogState::default()
        };
        Ok(Self {
            path,
            inner: Arc::new(RwLock::new(state)),
        })
    }

    fn persist_locked(path: &Path, state: &PersistedLogState) -> io::Result<()> {
        let bytes = serde_json::to_vec(state).map_err(|e| io::Error::other(e.to_string()))?;
        atomic_write_fsync(path, &bytes)
    }
}

impl RaftLogReader<TypeConfig> for FileLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<EntryOf<TypeConfig>>, io::Error> {
        let g = self.inner.read();
        Ok(g.entries.range(range).map(|(_, v)| v.clone()).collect())
    }

    async fn read_vote(&mut self) -> Result<Option<VoteOf<TypeConfig>>, io::Error> {
        Ok(self.inner.read().vote)
    }
}

impl RaftLogStorage<TypeConfig> for FileLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, io::Error> {
        let g = self.inner.read();
        let last_log_id = g
            .entries
            .iter()
            .next_back()
            .map(|(_, e)| e.log_id())
            .or(g.last_purged_log_id);
        Ok(LogState {
            last_purged_log_id: g.last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<TypeConfig>) -> Result<(), io::Error> {
        let mut g = self.inner.write();
        g.vote = Some(*vote);
        Self::persist_locked(&self.path, &g)
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        let mut g = self.inner.write();
        g.committed = committed;
        Self::persist_locked(&self.path, &g)
    }

    async fn read_committed(&mut self) -> Result<Option<LogIdOf<TypeConfig>>, io::Error> {
        Ok(self.inner.read().committed)
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: IOFlushed<TypeConfig>,
    ) -> Result<(), io::Error>
    where
        I: IntoIterator<Item = EntryOf<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        {
            let mut g = self.inner.write();
            for entry in entries {
                g.entries.insert(entry.log_id().index, entry);
            }
            Self::persist_locked(&self.path, &g)?;
        }
        callback.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(
        &mut self,
        last_log_id: Option<LogIdOf<TypeConfig>>,
    ) -> Result<(), io::Error> {
        let mut g = self.inner.write();
        match last_log_id {
            None => g.entries.clear(),
            Some(lid) => {
                let keys: Vec<u64> = g
                    .entries
                    .range((lid.index + 1)..)
                    .map(|(k, _)| *k)
                    .collect();
                for k in keys {
                    g.entries.remove(&k);
                }
            }
        }
        Self::persist_locked(&self.path, &g)
    }

    async fn purge(&mut self, log_id: LogIdOf<TypeConfig>) -> Result<(), io::Error> {
        let mut g = self.inner.write();
        g.last_purged_log_id = Some(log_id);
        let keys: Vec<u64> = g.entries.range(..=log_id.index).map(|(k, _)| *k).collect();
        for k in keys {
            g.entries.remove(&k);
        }
        Self::persist_locked(&self.path, &g)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedStateMachine {
    last_applied_log: Option<LogIdOf<TypeConfig>>,
    last_membership: StoredMembershipOf<TypeConfig>,
    metadata: ClusterMetadata,
}

#[derive(Debug, Clone)]
struct StoredSnapshot {
    meta: SnapshotMetaOf<TypeConfig>,
    data: Vec<u8>,
}

/// Durable Raft state machine holding the live replicated `ClusterMetadata`.
#[derive(Debug, Clone)]
pub struct MetadataStateMachine {
    raft_dir: PathBuf,
    state: Arc<RwLock<PersistedStateMachine>>,
    metadata_cache: Arc<RwLock<Arc<ClusterMetadata>>>,
    metadata_epoch: Arc<AtomicU64>,
    current_snapshot: Arc<RwLock<Option<StoredSnapshot>>>,
    snapshot_idx: Arc<RwLock<u64>>,
    change_tx: Arc<watch::Sender<u64>>,
}

impl MetadataStateMachine {
    pub fn open(raft_dir: &Path) -> io::Result<(Self, watch::Receiver<u64>)> {
        fs::create_dir_all(raft_dir)?;
        let sm_path = raft_dir.join("state_machine.json");
        let tmp_path = sm_path.with_extension("json.tmp");
        if tmp_path.exists() {
            let _ = fs::remove_file(&tmp_path);
        }
        let persisted = if sm_path.exists() {
            let bytes = fs::read(&sm_path)?;
            serde_json::from_slice(&bytes).map_err(|e| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("corrupt raft state machine {}: {e}", sm_path.display()),
                )
            })?
        } else {
            PersistedStateMachine::default()
        };
        let initial_ver = persisted.metadata.version;
        let cached = Arc::new(persisted.metadata.clone());
        let (tx, rx) = watch::channel(initial_ver);
        Ok((
            Self {
                raft_dir: raft_dir.to_path_buf(),
                state: Arc::new(RwLock::new(persisted)),
                metadata_cache: Arc::new(RwLock::new(cached)),
                metadata_epoch: Arc::new(AtomicU64::new(1)),
                current_snapshot: Arc::new(RwLock::new(None)),
                snapshot_idx: Arc::new(RwLock::new(0)),
                change_tx: Arc::new(tx),
            },
            rx,
        ))
    }

    /// Return a cheap copy-on-write `Arc` snapshot of the current cluster metadata.
    pub fn metadata_arc(&self) -> Arc<ClusterMetadata> {
        Arc::clone(&self.metadata_cache.read())
    }

    /// Monotonic epoch incremented after every `metadata_cache` update.
    /// Callers caching `metadata_arc()` must load `metadata_epoch()` BEFORE calling `metadata_arc()`.
    #[inline]
    pub fn metadata_epoch(&self) -> u64 {
        self.metadata_epoch.load(Ordering::Acquire)
    }

    pub fn metadata_snapshot(&self) -> ClusterMetadata {
        (*self.metadata_cache.read()).as_ref().clone()
    }

    pub fn with_metadata<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&ClusterMetadata) -> R,
    {
        let snap = self.metadata_arc();
        f(&snap)
    }

    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.change_tx.subscribe()
    }

    fn persist_state(&self, state: &PersistedStateMachine) -> io::Result<()> {
        let path = self.raft_dir.join("state_machine.json");
        let bytes = serde_json::to_vec(state).map_err(|e| io::Error::other(e.to_string()))?;
        atomic_write_fsync(&path, &bytes)
    }
}

impl RaftSnapshotBuilder<TypeConfig> for MetadataStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;

    async fn build_snapshot(
        &mut self,
    ) -> Result<SnapshotOf<TypeConfig, Self::SnapshotData>, io::Error> {
        let (last_applied_log, last_membership, data) = {
            let g = self.state.read();
            let data =
                serde_json::to_vec(&g.metadata).map_err(|e| io::Error::other(e.to_string()))?;
            (g.last_applied_log, g.last_membership.clone(), data)
        };
        let _snapshot_idx = {
            let mut idx = self.snapshot_idx.write();
            *idx += 1;
            *idx
        };
        let meta = SnapshotMeta {
            last_log_id: last_applied_log,
            last_membership,
        };
        *self.current_snapshot.write() = Some(StoredSnapshot {
            meta: meta.clone(),
            data: data.clone(),
        });
        Ok(Snapshot {
            meta,
            snapshot: Cursor::new(data),
        })
    }
}

impl RaftStateMachine<TypeConfig> for MetadataStateMachine {
    type SnapshotData = Cursor<Vec<u8>>;
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogIdOf<TypeConfig>>, StoredMembershipOf<TypeConfig>), io::Error> {
        let g = self.state.read();
        Ok((g.last_applied_log, g.last_membership.clone()))
    }

    async fn apply<Strm>(&mut self, mut entries: Strm) -> Result<(), io::Error>
    where
        Strm: futures::Stream<Item = Result<EntryResponder<TypeConfig>, io::Error>>
            + Unpin
            + OptionalSend,
    {
        let mut changed = false;
        let mut new_version = 0u64;
        while let Some((entry, responder)) = entries.try_next().await? {
            let log_id = entry.log_id();
            let resp = {
                let mut g = self.state.write();
                g.last_applied_log = Some(log_id);
                let resp = match entry.payload {
                    EntryPayload::Blank => MetadataResponse::Ok,
                    EntryPayload::Normal(cmd) => {
                        changed = true;
                        g.metadata.apply_command(cmd)
                    }
                    EntryPayload::Membership(mem) => {
                        g.last_membership =
                            StoredMembershipOf::<TypeConfig>::new(Some(log_id), mem);
                        MetadataResponse::Ok
                    }
                };
                new_version = g.metadata.version;
                self.persist_state(&g)?;
                if changed {
                    *self.metadata_cache.write() = Arc::new(g.metadata.clone());
                    self.metadata_epoch.fetch_add(1, Ordering::Release);
                }
                resp
            };
            if let Some(r) = responder {
                r.send(resp);
            }
        }
        if changed {
            let _ = self.change_tx.send(new_version);
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<TypeConfig>,
        snapshot: Self::SnapshotData,
    ) -> Result<(), io::Error> {
        let data = snapshot.into_inner();
        let metadata: ClusterMetadata =
            serde_json::from_slice(&data).map_err(|e| io::Error::other(e.to_string()))?;
        let new_version = metadata.version;
        {
            let mut g = self.state.write();
            g.last_applied_log = meta.last_log_id;
            g.last_membership = meta.last_membership.clone();
            g.metadata = metadata;
            self.persist_state(&g)?;
            *self.metadata_cache.write() = Arc::new(g.metadata.clone());
            self.metadata_epoch.fetch_add(1, Ordering::Release);
        }
        *self.current_snapshot.write() = Some(StoredSnapshot {
            meta: meta.clone(),
            data,
        });
        let _ = self.change_tx.send(new_version);
        Ok(())
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<SnapshotOf<TypeConfig, Self::SnapshotData>>, io::Error> {
        let g = self.current_snapshot.read();
        Ok(g.as_ref().map(|s| Snapshot {
            meta: s.meta.clone(),
            snapshot: Cursor::new(s.data.clone()),
        }))
    }
}
