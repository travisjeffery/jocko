use crate::error::{Result, StorageError};
use crate::segment::sync_dir;
use kafka_protocol::records::{NO_PRODUCER_ID, NO_SEQUENCE};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, VecDeque};
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;

/// Maximum sliding window of recent batches per producer for idempotent deduplication
/// (matches Apache Kafka's `ProducerStateEntry.NUM_BATCHES_TO_RETAIN = 5`).
const MAX_RECENT_BATCHES: usize = 5;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct BatchSequenceEntry {
    pub base_sequence: i32,
    pub last_sequence: i32,
    pub base_offset: i64,
    pub last_offset: i64,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProducerEntry {
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub last_timestamp: i64,
    pub coordinator_epoch: i32,
    pub current_txn_start_offset: Option<i64>,
    pub recent_batches: VecDeque<BatchSequenceEntry>,
}

impl ProducerEntry {
    pub fn last_sequence(&self) -> i32 {
        self.recent_batches
            .back()
            .map(|b| b.last_sequence)
            .unwrap_or(NO_SEQUENCE)
    }

    pub fn last_offset(&self) -> i64 {
        self.recent_batches
            .back()
            .map(|b| b.last_offset)
            .unwrap_or(-1)
    }
}

/// Aborted transaction entry returned in `FetchResponse` for `read_committed` consumers.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AbortedTransaction {
    pub producer_id: i64,
    pub first_offset: i64,
    pub last_offset: i64,
}

/// Leader epoch -> start offset entry for `OffsetForLeaderEpoch` and follower truncation.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub struct EpochEntry {
    pub epoch: i32,
    pub start_offset: i64,
}

/// Summary of an active producer returned by `DescribeProducers` (API 61).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ActiveProducerInfo {
    pub producer_id: i64,
    pub producer_epoch: i32,
    pub last_sequence: i32,
    pub last_timestamp: i64,
    pub coordinator_epoch: i32,
    pub current_txn_start_offset: i64,
}

/// Durable per-partition producer, transaction isolation, and leader-epoch state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ProducerStateStore {
    pub producers: BTreeMap<i64, ProducerEntry>,
    pub aborted_transactions: Vec<AbortedTransaction>,
    pub leader_epochs: Vec<EpochEntry>,
    /// Exclusive log offset through which this snapshot covers the commit log.
    /// `None` indicates either no snapshot file or a legacy snapshot written before offset tracking.
    #[serde(default)]
    pub snapshot_offset: Option<i64>,
    /// Durable logical start offset of the partition (advanced by `DeleteRecords` and retention).
    #[serde(default)]
    pub log_start_offset: i64,
    #[serde(skip)]
    active_txn_count: usize,
}

impl ProducerStateStore {
    /// Load `producer-state.json` if present, returning `(store, loaded_from_disk)`.
    pub fn load_with_presence(dir: &Path) -> Result<(Self, bool)> {
        let path = dir.join("producer-state.json");
        if !path.exists() {
            return Ok((Self::default(), false));
        }
        let data = fs::read(&path)?;
        match serde_json::from_slice::<Self>(&data) {
            Ok(mut store) => {
                store.active_txn_count = store
                    .producers
                    .values()
                    .filter(|p| p.current_txn_start_offset.is_some())
                    .count();
                Ok((store, true))
            }
            Err(e) => {
                tracing::warn!("corrupt producer-state.json at {:?}: {e}; rebuilding", path);
                Ok((Self::default(), false))
            }
        }
    }

    pub fn load(dir: &Path) -> Result<Self> {
        Ok(Self::load_with_presence(dir)?.0)
    }

    /// Highest exclusive log offset proved to be reflected in a legacy snapshot written
    /// before `snapshot_offset` existed.
    pub fn max_recorded_offset(&self) -> Option<i64> {
        let mut best: Option<i64> = None;
        let mut consider = |off: i64| {
            best = Some(best.map_or(off, |cur| cur.max(off)));
        };
        for p in self.producers.values() {
            if let Some(last) = p.recent_batches.back()
                && let Some(next) = last.last_offset.checked_add(1)
            {
                consider(next);
            }
            if let Some(start) = p.current_txn_start_offset
                && let Some(next) = start.checked_add(1)
            {
                consider(next);
            }
        }
        for aborted in &self.aborted_transactions {
            if let Some(next) = aborted.last_offset.checked_add(1) {
                consider(next);
            }
        }
        for epoch in &self.leader_epochs {
            consider(epoch.start_offset);
        }
        best
    }

    pub fn persist_at(&mut self, dir: &Path, snapshot_offset: i64) -> Result<()> {
        self.snapshot_offset = Some(snapshot_offset);
        self.persist(dir)
    }

    pub fn persist(&self, dir: &Path) -> Result<()> {
        let tmp = dir.join("producer-state.json.tmp");
        let dst = dir.join("producer-state.json");
        let bytes = serde_json::to_vec(self)
            .map_err(|e| StorageError::Io(std::io::Error::other(e.to_string())))?;
        {
            let mut file = File::create(&tmp)?;
            file.write_all(&bytes)?;
            file.sync_data()?;
        }
        fs::rename(&tmp, &dst)?;
        sync_dir(dir)?;
        Ok(())
    }

    /// Next expected sequence number after `last_seq` with Kafka i32 wraparound (`i32::MAX -> 0`).
    #[inline]
    pub fn next_sequence(last_seq: i32) -> i32 {
        if last_seq == i32::MAX {
            0
        } else {
            last_seq + 1
        }
    }

    /// Validate an incoming client data batch against idempotent sequence/epoch rules.
    ///
    /// Returns:
    /// - `Ok(())` when the batch should be appended.
    /// - `Err(StorageError::DuplicateSequenceNumber { .. })` when this exact batch is already in the 5-batch window.
    /// - `Err(StorageError::InvalidProducerEpoch { .. })` or `OutOfOrderSequenceNumber { .. }` on violation.
    pub fn validate_append(
        &self,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        last_sequence: i32,
    ) -> Result<()> {
        if producer_id == NO_PRODUCER_ID || base_sequence == NO_SEQUENCE {
            return Ok(());
        }
        let Some(entry) = self.producers.get(&producer_id) else {
            // First time seeing this producer ID on this partition.
            // Kafka accepts base_sequence == 0 (or any sequence if producer state was evicted,
            // wait: standard Kafka allows starting a fresh PID at sequence 0; reject non-zero
            // only if we already have an entry, OR if base_sequence < 0).
            if base_sequence < 0 {
                return Err(StorageError::OutOfOrderSequenceNumber {
                    expected: 0,
                    actual: base_sequence,
                });
            }
            return Ok(());
        };

        if producer_epoch < entry.producer_epoch {
            return Err(StorageError::InvalidProducerEpoch {
                current: entry.producer_epoch,
                received: producer_epoch,
            });
        }

        if producer_epoch > entry.producer_epoch {
            // New epoch must start at sequence 0.
            if base_sequence != 0 {
                return Err(StorageError::OutOfOrderSequenceNumber {
                    expected: 0,
                    actual: base_sequence,
                });
            }
            return Ok(());
        }

        // Same epoch: fast-path check for the next expected in-order sequence first,
        // avoiding a 5-entry scan on the common non-duplicate path.
        if let Some(last) = entry.recent_batches.back() {
            let expected = Self::next_sequence(last.last_sequence);
            if base_sequence == expected {
                return Ok(());
            }
            for prev in &entry.recent_batches {
                if prev.base_sequence == base_sequence && prev.last_sequence == last_sequence {
                    return Err(StorageError::DuplicateSequenceNumber {
                        base_offset: prev.base_offset,
                        last_offset: prev.last_offset,
                        timestamp: prev.timestamp,
                    });
                }
            }
            return Err(StorageError::OutOfOrderSequenceNumber {
                expected,
                actual: base_sequence,
            });
        }

        Ok(())
    }

    /// Record a successfully appended data batch in producer state (both leader & follower paths).
    #[allow(clippy::too_many_arguments)]
    pub fn record_data_batch(
        &mut self,
        producer_id: i64,
        producer_epoch: i16,
        base_sequence: i32,
        last_sequence: i32,
        base_offset: i64,
        last_offset: i64,
        timestamp: i64,
        is_transactional: bool,
    ) {
        if producer_id == NO_PRODUCER_ID {
            return;
        }
        let entry = self
            .producers
            .entry(producer_id)
            .or_insert_with(|| ProducerEntry {
                producer_id,
                producer_epoch,
                last_timestamp: timestamp,
                coordinator_epoch: -1,
                current_txn_start_offset: None,
                recent_batches: VecDeque::with_capacity(MAX_RECENT_BATCHES),
            });

        if producer_epoch > entry.producer_epoch {
            entry.producer_epoch = producer_epoch;
            entry.recent_batches.clear();
            if entry.current_txn_start_offset.take().is_some() {
                self.active_txn_count = self.active_txn_count.saturating_sub(1);
            }
        }
        entry.last_timestamp = timestamp;

        if is_transactional && entry.current_txn_start_offset.is_none() {
            entry.current_txn_start_offset = Some(base_offset);
            self.active_txn_count += 1;
        }

        if base_sequence != NO_SEQUENCE {
            if entry.recent_batches.len() == MAX_RECENT_BATCHES {
                entry.recent_batches.pop_front();
            }
            entry.recent_batches.push_back(BatchSequenceEntry {
                base_sequence,
                last_sequence,
                base_offset,
                last_offset,
                timestamp,
            });
        }
    }

    /// Apply a transaction COMMIT or ABORT control marker to producer/transaction state.
    pub fn record_control_batch(
        &mut self,
        producer_id: i64,
        producer_epoch: i16,
        coordinator_epoch: i32,
        marker_offset: i64,
        is_commit: bool,
        timestamp: i64,
    ) {
        let entry = self
            .producers
            .entry(producer_id)
            .or_insert_with(|| ProducerEntry {
                producer_id,
                producer_epoch,
                last_timestamp: timestamp,
                coordinator_epoch,
                current_txn_start_offset: None,
                recent_batches: VecDeque::new(),
            });
        if producer_epoch > entry.producer_epoch {
            entry.producer_epoch = producer_epoch;
            entry.recent_batches.clear();
        }
        entry.coordinator_epoch = coordinator_epoch;
        entry.last_timestamp = timestamp;

        if let Some(first_offset) = entry.current_txn_start_offset.take() {
            self.active_txn_count = self.active_txn_count.saturating_sub(1);
            if !is_commit {
                self.aborted_transactions.push(AbortedTransaction {
                    producer_id,
                    first_offset,
                    last_offset: marker_offset,
                });
            }
        }
    }

    /// Earliest offset of any ongoing (uncommitted) transaction, if any.
    #[inline]
    pub fn first_unstable_offset(&self) -> Option<i64> {
        if self.active_txn_count == 0 {
            return None;
        }
        self.producers
            .values()
            .filter_map(|p| p.current_txn_start_offset)
            .min()
    }

    /// Return aborted transactions overlapping `[fetch_offset, end_offset)`.
    pub fn aborted_transactions_in_range(
        &self,
        fetch_offset: i64,
        end_offset: i64,
    ) -> Vec<AbortedTransaction> {
        self.aborted_transactions
            .iter()
            .filter(|t| t.last_offset >= fetch_offset && t.first_offset < end_offset)
            .cloned()
            .collect()
    }

    /// Record a leader epoch transition at `start_offset`.
    pub fn assign_leader_epoch(&mut self, epoch: i32, start_offset: i64) {
        if epoch < 0 {
            return;
        }
        if let Some(last) = self.leader_epochs.last()
            && last.epoch >= epoch
        {
            return;
        }
        // Remove any epochs starting at or after start_offset (in case of truncation).
        while let Some(last) = self.leader_epochs.last() {
            if last.start_offset >= start_offset {
                self.leader_epochs.pop();
            } else {
                break;
            }
        }
        self.leader_epochs.push(EpochEntry {
            epoch,
            start_offset,
        });
    }

    /// Kafka `OffsetForLeaderEpoch` lookup: returns `(leader_epoch, end_offset)`.
    pub fn end_offset_for_epoch(&self, requested_epoch: i32, log_end_offset: i64) -> (i32, i64) {
        if self.leader_epochs.is_empty() {
            return (-1, -1);
        }
        // Find the largest epoch <= requested_epoch.
        let mut found_idx = None;
        for (i, entry) in self.leader_epochs.iter().enumerate() {
            if entry.epoch <= requested_epoch {
                found_idx = Some(i);
            } else {
                break;
            }
        }
        match found_idx {
            None => (-1, -1),
            Some(idx) => {
                let epoch = self.leader_epochs[idx].epoch;
                let end_offset = if idx + 1 < self.leader_epochs.len() {
                    self.leader_epochs[idx + 1].start_offset
                } else {
                    log_end_offset
                };
                (epoch, end_offset)
            }
        }
    }

    /// Truncate aborted transactions and epoch history above `target_offset`.
    pub fn truncate_to(&mut self, target_offset: i64) {
        self.aborted_transactions
            .retain(|t| t.last_offset < target_offset);
        self.leader_epochs
            .retain(|e| e.start_offset < target_offset);
        for entry in self.producers.values_mut() {
            entry
                .recent_batches
                .retain(|b| b.last_offset < target_offset);
            if let Some(start) = entry.current_txn_start_offset
                && start >= target_offset
            {
                entry.current_txn_start_offset = None;
                self.active_txn_count = self.active_txn_count.saturating_sub(1);
            }
        }
    }

    /// Drop aborted transactions completely below `log_start_offset`.
    pub fn prune_below(&mut self, log_start_offset: i64) {
        self.aborted_transactions
            .retain(|t| t.last_offset >= log_start_offset);
    }

    pub fn active_producers(&self) -> Vec<ActiveProducerInfo> {
        self.producers
            .values()
            .map(|p| ActiveProducerInfo {
                producer_id: p.producer_id,
                producer_epoch: p.producer_epoch as i32,
                last_sequence: p.last_sequence(),
                last_timestamp: p.last_timestamp,
                coordinator_epoch: p.coordinator_epoch,
                current_txn_start_offset: p.current_txn_start_offset.unwrap_or(-1),
            })
            .collect()
    }
}
