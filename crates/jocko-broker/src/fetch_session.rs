use kafka_protocol::error::ResponseError;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FetchPartitionKey {
    pub topic: String,
    pub topic_id: Uuid,
    pub partition: i32,
}

#[derive(Debug, Clone)]
pub struct CachedFetchPartition {
    pub fetch_offset: i64,
    pub current_leader_epoch: i32,
    pub log_start_offset: i64,
    pub partition_max_bytes: i32,
}

struct FetchSession {
    epoch: i32,
    partitions: BTreeMap<FetchPartitionKey, CachedFetchPartition>,
    last_used: Instant,
}

/// Resolved partition fetch plan after applying KIP-227 incremental fetch session state.
#[derive(Debug, Clone)]
pub struct ResolvedFetchSession {
    pub session_id: i32,
    pub is_incremental: bool,
    pub partitions: Vec<(FetchPartitionKey, CachedFetchPartition)>,
}

/// KIP-227 Incremental Fetch Session cache for modern Kafka clients (`librdkafka`, `franz-go`, Java).
pub struct FetchSessionCache {
    next_id: AtomicI32,
    sessions: Mutex<HashMap<i32, FetchSession>>,
    max_sessions: usize,
    ttl: Duration,
}

impl Default for FetchSessionCache {
    fn default() -> Self {
        Self::new(1000, Duration::from_secs(300))
    }
}

impl FetchSessionCache {
    pub fn new(max_sessions: usize, ttl: Duration) -> Self {
        Self {
            next_id: AtomicI32::new(1),
            sessions: Mutex::new(HashMap::new()),
            max_sessions,
            ttl,
        }
    }

    /// Resolve an incoming `FetchRequest`'s session state and return the full effective
    /// list of topic-partitions to fetch (or a Kafka session error).
    pub fn process(
        &self,
        session_id: i32,
        session_epoch: i32,
        requested: Vec<(FetchPartitionKey, CachedFetchPartition)>,
        forgotten: &[FetchPartitionKey],
    ) -> Result<ResolvedFetchSession, ResponseError> {
        // Epoch -1 (FINAL_EPOCH) and session_id 0 => sessionless fetch (legacy or single-shot).
        if session_id == 0 && session_epoch < 0 {
            return Ok(ResolvedFetchSession {
                session_id: 0,
                is_incremental: false,
                partitions: requested,
            });
        }

        let mut sessions = self.sessions.lock();
        let now = Instant::now();
        sessions.retain(|_, s| now.duration_since(s.last_used) < self.ttl);

        // Close an existing session if session_epoch == -1 with a valid session_id.
        if session_epoch < 0 {
            sessions.remove(&session_id);
            return Ok(ResolvedFetchSession {
                session_id: 0,
                is_incremental: false,
                partitions: requested,
            });
        }

        // Initial session creation (`session_epoch == 0`).
        if session_epoch == 0 {
            if session_id > 0 {
                sessions.remove(&session_id);
            }
            if sessions.len() >= self.max_sessions
                && let Some(oldest_id) = sessions
                    .iter()
                    .min_by_key(|(_, s)| s.last_used)
                    .map(|(id, _)| *id)
            {
                sessions.remove(&oldest_id);
            }
            let new_id = self.next_id.fetch_add(1, Ordering::Relaxed).max(1);
            let mut map = BTreeMap::new();
            for (k, v) in &requested {
                map.insert(k.clone(), v.clone());
            }
            sessions.insert(
                new_id,
                FetchSession {
                    epoch: 1,
                    partitions: map,
                    last_used: now,
                },
            );
            return Ok(ResolvedFetchSession {
                session_id: new_id,
                is_incremental: false,
                partitions: requested,
            });
        }

        // Incremental fetch (`session_id > 0` and `session_epoch > 0`).
        let Some(sess) = sessions.get_mut(&session_id) else {
            return Err(ResponseError::FetchSessionIdNotFound);
        };
        if sess.epoch != session_epoch {
            return Err(ResponseError::InvalidFetchSessionEpoch);
        }

        // Apply forgotten partitions and updated partitions.
        for f in forgotten {
            sess.partitions.remove(f);
        }
        for (k, v) in requested {
            sess.partitions.insert(k, v);
        }

        // Advance session epoch (wraps from i32::MAX back to 1 per KIP-227).
        sess.epoch = if sess.epoch == i32::MAX {
            1
        } else {
            sess.epoch + 1
        };
        sess.last_used = now;

        let all = sess
            .partitions
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();

        Ok(ResolvedFetchSession {
            session_id,
            is_incremental: true,
            partitions: all,
        })
    }
}
