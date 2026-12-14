use kafka_protocol::error::ResponseError;
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Apache Kafka Transaction Coordinator states (KIP-98).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    Empty,
    Ongoing,
    PrepareCommit,
    PrepareAbort,
    CompleteCommit,
    CompleteAbort,
    Dead,
}

impl TxnState {
    pub fn as_kafka_str(self) -> &'static str {
        match self {
            Self::Empty => "Empty",
            Self::Ongoing => "Ongoing",
            Self::PrepareCommit => "PrepareCommit",
            Self::PrepareAbort => "PrepareAbort",
            Self::CompleteCommit => "CompleteCommit",
            Self::CompleteAbort => "CompleteAbort",
            Self::Dead => "Dead",
        }
    }

    pub fn from_kafka_str(s: &str) -> Self {
        match s {
            "Ongoing" => Self::Ongoing,
            "PrepareCommit" => Self::PrepareCommit,
            "PrepareAbort" => Self::PrepareAbort,
            "CompleteCommit" => Self::CompleteCommit,
            "CompleteAbort" => Self::CompleteAbort,
            "Dead" => Self::Dead,
            _ => Self::Empty,
        }
    }
}

#[derive(Debug, Clone)]
pub struct StagedTxnOffset {
    pub offset: i64,
    pub leader_epoch: i32,
    pub metadata: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TransactionMetadata {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub coordinator_epoch: i32,
    pub txn_timeout_ms: i32,
    pub state: TxnState,
    pub partitions: BTreeSet<(String, i32)>,
    pub groups: BTreeSet<String>,
    /// Offsets staged via `TxnOffsetCommit` — committed atomically on `EndTxn(true)`, dropped on `EndTxn(false)`.
    pub staged_offsets: BTreeMap<String, BTreeMap<(String, i32), StagedTxnOffset>>,
    pub txn_start_timestamp_ms: i64,
    pub last_update_ms: i64,
}

/// Outcome of `InitProducerId` for a transactional producer.
#[derive(Debug, Clone)]
pub struct InitTxnResult {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub coordinator_epoch: i32,
    /// If a previous producer had an ongoing transaction, the broker must write ABORT markers
    /// to these partitions using `(producer_id, prev_epoch)` before accepting new writes.
    pub fenced_abort_plan: Option<EndTxnPlan>,
}

/// Plan returned by `begin_end_txn` instructing the broker which control markers and offsets to write.
#[derive(Debug, Clone)]
pub struct EndTxnPlan {
    pub transactional_id: String,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub coordinator_epoch: i32,
    pub committed: bool,
    pub partitions: Vec<(String, i32)>,
    pub staged_offsets: BTreeMap<String, BTreeMap<(String, i32), StagedTxnOffset>>,
}

/// Summary for `ListTransactions` (API 66).
#[derive(Debug, Clone)]
pub struct TransactionSummary {
    pub transactional_id: String,
    pub producer_id: i64,
    pub state: String,
}

/// Detailed view for `DescribeTransactions` (API 65).
#[derive(Debug, Clone)]
pub struct TransactionDescription {
    pub transactional_id: String,
    pub state: String,
    pub txn_timeout_ms: i32,
    pub txn_start_timestamp_ms: i64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub partitions: Vec<(String, i32)>,
}

/// Thread-safe Apache Kafka Transaction Coordinator (KIP-98 / KIP-360 / KIP-890).
#[derive(Clone)]
pub struct TransactionCoordinator {
    txns: Arc<Mutex<HashMap<String, TransactionMetadata>>>,
    coordinator_epoch: Arc<AtomicI32>,
}

impl Default for TransactionCoordinator {
    fn default() -> Self {
        Self {
            txns: Arc::new(Mutex::new(HashMap::new())),
            coordinator_epoch: Arc::new(AtomicI32::new(1)),
        }
    }
}

impl TransactionCoordinator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Return the current monotonic coordinator epoch.
    pub fn current_coordinator_epoch(&self) -> i32 {
        self.coordinator_epoch.load(Ordering::Acquire).max(1)
    }

    /// Advance the coordinator epoch monotonically (e.g., from the active Raft term on failover).
    pub fn set_coordinator_epoch(&self, epoch: i32) {
        let target = epoch.max(1);
        let mut cur = self.coordinator_epoch.load(Ordering::Acquire);
        while target > cur {
            match self.coordinator_epoch.compare_exchange(
                cur,
                target,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    /// Restore persisted transaction metadata (e.g., on startup from Raft state).
    pub fn restore(&self, meta: TransactionMetadata) {
        self.set_coordinator_epoch(meta.coordinator_epoch);
        self.txns.lock().insert(meta.transactional_id.clone(), meta);
    }

    /// Snapshot a single transaction for Raft replication.
    pub fn snapshot_transaction(&self, transactional_id: &str) -> Option<TransactionMetadata> {
        self.txns.lock().get(transactional_id).cloned()
    }

    /// Replace all in-memory transaction state from Raft metadata on startup or failover,
    /// returning any `PrepareCommit` / `PrepareAbort` plans whose marker writes must be resumed.
    pub fn replace_all(&self, items: Vec<TransactionMetadata>) -> Vec<EndTxnPlan> {
        let cur = self.current_coordinator_epoch();
        self.replace_all_with_epoch(items, cur)
    }

    /// Replace all in-memory transaction state from Raft metadata and advance `coordinator_epoch`
    /// monotonically to at least `min_coordinator_epoch` (and strictly above any persisted epoch
    /// when `min_coordinator_epoch` reflects a new Raft term), returning pending 2PC plans.
    pub fn replace_all_with_epoch(
        &self,
        items: Vec<TransactionMetadata>,
        min_coordinator_epoch: i32,
    ) -> Vec<EndTxnPlan> {
        let max_persisted = items.iter().map(|m| m.coordinator_epoch).max().unwrap_or(0);
        let eff_epoch = min_coordinator_epoch.max(max_persisted).max(1);
        self.set_coordinator_epoch(eff_epoch);
        let eff_epoch = self.current_coordinator_epoch();

        let mut map = self.txns.lock();
        map.clear();
        let mut pending = Vec::new();
        for mut meta in items {
            if meta.coordinator_epoch < eff_epoch {
                meta.coordinator_epoch = eff_epoch;
            }
            if matches!(meta.state, TxnState::PrepareCommit | TxnState::PrepareAbort) {
                let committed = meta.state == TxnState::PrepareCommit;
                pending.push(EndTxnPlan {
                    transactional_id: meta.transactional_id.clone(),
                    producer_id: meta.producer_id,
                    producer_epoch: meta.producer_epoch,
                    coordinator_epoch: meta.coordinator_epoch,
                    committed,
                    partitions: meta.partitions.iter().cloned().collect(),
                    staged_offsets: if committed {
                        meta.staged_offsets.clone()
                    } else {
                        BTreeMap::new()
                    },
                });
            }
            map.insert(meta.transactional_id.clone(), meta);
        }
        pending
    }

    /// Collect transactions stuck in `PrepareCommit` or `PrepareAbort` whose last update was at
    /// least 1 second ago, so the background loop retries unfinished marker writes without racing
    /// an active foreground `EndTxn` RPC.
    pub fn collect_pending_end_txns(&self) -> Vec<EndTxnPlan> {
        let now = now_ms();
        let eff_epoch = self.current_coordinator_epoch();
        let mut map = self.txns.lock();
        let mut pending = Vec::new();
        for txn in map.values_mut() {
            if matches!(txn.state, TxnState::PrepareCommit | TxnState::PrepareAbort)
                && now.saturating_sub(txn.last_update_ms) >= 1_000
            {
                if txn.coordinator_epoch < eff_epoch {
                    txn.coordinator_epoch = eff_epoch;
                }
                let committed = txn.state == TxnState::PrepareCommit;
                pending.push(EndTxnPlan {
                    transactional_id: txn.transactional_id.clone(),
                    producer_id: txn.producer_id,
                    producer_epoch: txn.producer_epoch,
                    coordinator_epoch: txn.coordinator_epoch,
                    committed,
                    partitions: txn.partitions.iter().cloned().collect(),
                    staged_offsets: if committed {
                        txn.staged_offsets.clone()
                    } else {
                        BTreeMap::new()
                    },
                });
            }
        }
        pending
    }

    /// Initialize or fence a transactional producer (`InitProducerId`).
    pub fn init_transactional_producer(
        &self,
        transactional_id: &str,
        txn_timeout_ms: i32,
        req_producer_id: i64,
        req_producer_epoch: i16,
        allocated_pid: impl FnOnce() -> i64,
    ) -> Result<InitTxnResult, ResponseError> {
        if transactional_id.is_empty() {
            return Err(ResponseError::InvalidRequest);
        }
        if txn_timeout_ms <= 0 || txn_timeout_ms > 900_000 {
            return Err(ResponseError::InvalidTransactionTimeout);
        }

        let mut map = self.txns.lock();
        let now = now_ms();

        let coord_epoch = self.current_coordinator_epoch();

        if let Some(existing) = map.get_mut(transactional_id) {
            if matches!(
                existing.state,
                TxnState::PrepareCommit | TxnState::PrepareAbort
            ) {
                return Err(ResponseError::ConcurrentTransactions);
            }

            // KIP-360 epoch bumping: fence mismatched producer id or stale epoch.
            if req_producer_id >= 0
                && (req_producer_id != existing.producer_id
                    || req_producer_epoch < existing.producer_epoch)
            {
                return Err(ResponseError::ProducerFenced);
            }

            if existing.coordinator_epoch < coord_epoch {
                existing.coordinator_epoch = coord_epoch;
            }

            if existing.state == TxnState::Ongoing && !existing.partitions.is_empty() {
                // Keep partitions and producer_epoch intact in PrepareAbort until ABORT markers
                // are durably written; retries and failovers cannot lose the pending abort.
                existing.state = TxnState::PrepareAbort;
                existing.groups.clear();
                existing.staged_offsets.clear();
                existing.last_update_ms = now;
                let plan = EndTxnPlan {
                    transactional_id: existing.transactional_id.clone(),
                    producer_id: existing.producer_id,
                    producer_epoch: existing.producer_epoch,
                    coordinator_epoch: existing.coordinator_epoch,
                    committed: false,
                    partitions: existing.partitions.iter().cloned().collect(),
                    staged_offsets: BTreeMap::new(),
                };
                return Ok(InitTxnResult {
                    producer_id: existing.producer_id,
                    producer_epoch: existing.producer_epoch,
                    coordinator_epoch: existing.coordinator_epoch,
                    fenced_abort_plan: Some(plan),
                });
            }

            if existing.state == TxnState::Ongoing {
                existing.partitions.clear();
                existing.groups.clear();
                existing.staged_offsets.clear();
            }

            if existing.producer_epoch == i16::MAX {
                existing.producer_id = allocated_pid();
                existing.producer_epoch = 0;
            } else {
                existing.producer_epoch += 1;
            }
            existing.txn_timeout_ms = txn_timeout_ms;
            existing.state = TxnState::Empty;
            existing.txn_start_timestamp_ms = -1;
            existing.last_update_ms = now;

            Ok(InitTxnResult {
                producer_id: existing.producer_id,
                producer_epoch: existing.producer_epoch,
                coordinator_epoch: existing.coordinator_epoch,
                fenced_abort_plan: None,
            })
        } else {
            let pid = allocated_pid();
            let meta = TransactionMetadata {
                transactional_id: transactional_id.to_string(),
                producer_id: pid,
                producer_epoch: 0,
                coordinator_epoch: coord_epoch,
                txn_timeout_ms,
                state: TxnState::Empty,
                partitions: BTreeSet::new(),
                groups: BTreeSet::new(),
                staged_offsets: BTreeMap::new(),
                txn_start_timestamp_ms: -1,
                last_update_ms: now,
            };
            map.insert(transactional_id.to_string(), meta);
            Ok(InitTxnResult {
                producer_id: pid,
                producer_epoch: 0,
                coordinator_epoch: coord_epoch,
                fenced_abort_plan: None,
            })
        }
    }

    /// Register partitions in the active transaction (`AddPartitionsToTxn`).
    pub fn add_partitions_to_txn(
        &self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        partitions: &[(String, i32)],
        verify_only: bool,
    ) -> Result<(), ResponseError> {
        let mut map = self.txns.lock();
        let txn = map
            .get_mut(transactional_id)
            .ok_or(ResponseError::TransactionalIdNotFound)?;

        if txn.producer_id != producer_id || txn.producer_epoch != producer_epoch {
            return Err(ResponseError::ProducerFenced);
        }

        if verify_only {
            if txn.state != TxnState::Ongoing {
                return Err(ResponseError::InvalidTxnState);
            }
            for tp in partitions {
                if !txn.partitions.contains(tp) {
                    return Err(ResponseError::InvalidTxnState);
                }
            }
            return Ok(());
        }

        match txn.state {
            TxnState::Empty | TxnState::CompleteCommit | TxnState::CompleteAbort => {
                txn.state = TxnState::Ongoing;
                txn.txn_start_timestamp_ms = now_ms();
                txn.partitions.clear();
                txn.groups.clear();
                txn.staged_offsets.clear();
            }
            TxnState::Ongoing => {}
            TxnState::PrepareCommit | TxnState::PrepareAbort => {
                return Err(ResponseError::ConcurrentTransactions);
            }
            TxnState::Dead => return Err(ResponseError::InvalidTxnState),
        }

        for tp in partitions {
            txn.partitions.insert(tp.clone());
        }
        txn.last_update_ms = now_ms();
        Ok(())
    }

    /// Register a consumer group's offsets into the active transaction (`AddOffsetsToTxn`).
    pub fn add_offsets_to_txn(
        &self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        group_id: &str,
    ) -> Result<(), ResponseError> {
        let mut map = self.txns.lock();
        let txn = map
            .get_mut(transactional_id)
            .ok_or(ResponseError::TransactionalIdNotFound)?;

        if txn.producer_id != producer_id || txn.producer_epoch != producer_epoch {
            return Err(ResponseError::ProducerFenced);
        }

        match txn.state {
            TxnState::Empty | TxnState::CompleteCommit | TxnState::CompleteAbort => {
                txn.state = TxnState::Ongoing;
                txn.txn_start_timestamp_ms = now_ms();
                txn.partitions.clear();
                txn.groups.clear();
                txn.staged_offsets.clear();
            }
            TxnState::Ongoing => {}
            TxnState::PrepareCommit | TxnState::PrepareAbort => {
                return Err(ResponseError::ConcurrentTransactions);
            }
            TxnState::Dead => return Err(ResponseError::InvalidTxnState),
        }

        txn.groups.insert(group_id.to_string());
        txn.last_update_ms = now_ms();
        Ok(())
    }

    /// Stage transactional consumer offset commits (`TxnOffsetCommit`).
    pub fn stage_txn_offsets(
        &self,
        transactional_id: &str,
        group_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        offsets: Vec<((String, i32), StagedTxnOffset)>,
    ) -> Result<(), ResponseError> {
        let mut map = self.txns.lock();
        let txn = map
            .get_mut(transactional_id)
            .ok_or(ResponseError::TransactionalIdNotFound)?;

        if txn.producer_id != producer_id || txn.producer_epoch != producer_epoch {
            return Err(ResponseError::ProducerFenced);
        }
        match txn.state {
            TxnState::Ongoing => {}
            TxnState::PrepareCommit | TxnState::PrepareAbort => {
                return Err(ResponseError::ConcurrentTransactions);
            }
            _ => return Err(ResponseError::InvalidTxnState),
        }

        let group_entry = txn.staged_offsets.entry(group_id.to_string()).or_default();
        for (tp, off) in offsets {
            group_entry.insert(tp, off);
        }
        txn.last_update_ms = now_ms();
        Ok(())
    }

    /// Begin committing or aborting a transaction (`EndTxn`).
    ///
    /// Returns `Ok(Some(plan))` when markers/offsets must be written, or `Ok(None)` if this is
    /// an idempotent retry of an already-completed transaction with the same outcome.
    pub fn begin_end_txn(
        &self,
        transactional_id: &str,
        producer_id: i64,
        producer_epoch: i16,
        committed: bool,
    ) -> Result<Option<EndTxnPlan>, ResponseError> {
        let mut map = self.txns.lock();
        let txn = map
            .get_mut(transactional_id)
            .ok_or(ResponseError::TransactionalIdNotFound)?;

        if txn.producer_id != producer_id || txn.producer_epoch != producer_epoch {
            return Err(ResponseError::ProducerFenced);
        }

        match txn.state {
            TxnState::CompleteCommit if committed => Ok(None),
            TxnState::CompleteAbort if !committed => Ok(None),
            TxnState::PrepareCommit | TxnState::PrepareAbort => {
                Err(ResponseError::ConcurrentTransactions)
            }
            TxnState::Empty if !committed => {
                txn.state = TxnState::CompleteAbort;
                Ok(None)
            }
            TxnState::Ongoing => {
                let eff_epoch = self.current_coordinator_epoch();
                if txn.coordinator_epoch < eff_epoch {
                    txn.coordinator_epoch = eff_epoch;
                }
                txn.state = if committed {
                    TxnState::PrepareCommit
                } else {
                    TxnState::PrepareAbort
                };
                txn.last_update_ms = now_ms();
                let plan = EndTxnPlan {
                    transactional_id: txn.transactional_id.clone(),
                    producer_id: txn.producer_id,
                    producer_epoch: txn.producer_epoch,
                    coordinator_epoch: txn.coordinator_epoch,
                    committed,
                    partitions: txn.partitions.iter().cloned().collect(),
                    staged_offsets: if committed {
                        txn.staged_offsets.clone()
                    } else {
                        BTreeMap::new()
                    },
                };
                Ok(Some(plan))
            }
            _ => Err(ResponseError::InvalidTxnState),
        }
    }

    /// Finalize `EndTxn` after all partition control markers and offsets have been durably written.
    pub fn complete_end_txn(&self, transactional_id: &str, committed: bool) {
        let mut map = self.txns.lock();
        if let Some(txn) = map.get_mut(transactional_id) {
            txn.state = if committed {
                TxnState::CompleteCommit
            } else {
                TxnState::CompleteAbort
            };
            txn.partitions.clear();
            txn.groups.clear();
            txn.staged_offsets.clear();
            txn.txn_start_timestamp_ms = -1;
            txn.last_update_ms = now_ms();
        }
    }

    /// Check whether a consumer group has pending uncommitted transactional offsets
    /// (used for `OffsetFetch` with `require_stable = true`).
    pub fn has_unstable_offsets(&self, group_id: &str) -> bool {
        let map = self.txns.lock();
        map.values().any(|t| {
            matches!(
                t.state,
                TxnState::Ongoing | TxnState::PrepareCommit | TxnState::PrepareAbort
            ) && t.staged_offsets.contains_key(group_id)
        })
    }

    pub fn describe_transaction(&self, transactional_id: &str) -> Option<TransactionDescription> {
        let map = self.txns.lock();
        let t = map.get(transactional_id)?;
        Some(TransactionDescription {
            transactional_id: t.transactional_id.clone(),
            state: t.state.as_kafka_str().to_string(),
            txn_timeout_ms: t.txn_timeout_ms,
            txn_start_timestamp_ms: t.txn_start_timestamp_ms,
            producer_id: t.producer_id,
            producer_epoch: t.producer_epoch,
            partitions: t.partitions.iter().cloned().collect(),
        })
    }

    pub fn list_transactions(
        &self,
        state_filters: &[String],
        pid_filters: &[i64],
    ) -> Vec<TransactionSummary> {
        let map = self.txns.lock();
        map.values()
            .filter(|t| {
                (state_filters.is_empty()
                    || state_filters
                        .iter()
                        .any(|s| s.eq_ignore_ascii_case(t.state.as_kafka_str())))
                    && (pid_filters.is_empty() || pid_filters.contains(&t.producer_id))
            })
            .map(|t| TransactionSummary {
                transactional_id: t.transactional_id.clone(),
                producer_id: t.producer_id,
                state: t.state.as_kafka_str().to_string(),
            })
            .collect()
    }

    /// Find any timed-out ongoing transactions so the broker can automatically abort them.
    pub fn collect_expired_transactions(&self) -> Vec<EndTxnPlan> {
        let now = now_ms();
        let mut map = self.txns.lock();
        let mut expired = Vec::new();
        for txn in map.values_mut() {
            if txn.state == TxnState::Ongoing
                && txn.txn_start_timestamp_ms >= 0
                && now.saturating_sub(txn.txn_start_timestamp_ms) > txn.txn_timeout_ms as i64
            {
                txn.state = TxnState::PrepareAbort;
                txn.last_update_ms = now;
                expired.push(EndTxnPlan {
                    transactional_id: txn.transactional_id.clone(),
                    producer_id: txn.producer_id,
                    producer_epoch: txn.producer_epoch,
                    coordinator_epoch: txn.coordinator_epoch,
                    committed: false,
                    partitions: txn.partitions.iter().cloned().collect(),
                    staged_offsets: BTreeMap::new(),
                });
            }
        }
        expired
    }

    pub fn active_count(&self) -> usize {
        self.txns
            .lock()
            .values()
            .filter(|t| t.state == TxnState::Ongoing)
            .count()
    }
}
