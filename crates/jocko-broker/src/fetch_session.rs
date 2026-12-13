use dashmap::DashMap;
use kafka_protocol::error::ResponseError;
use kafka_protocol::protocol::StrBytes;
use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FetchPartitionKey {
    pub topic: StrBytes,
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
    partitions: Vec<(FetchPartitionKey, CachedFetchPartition)>,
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
    sessions: DashMap<i32, FetchSession>,
    max_sessions: usize,
    ttl: Duration,
    created_at: Instant,
    last_prune_ms: AtomicU64,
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
            sessions: DashMap::new(),
            max_sessions,
            ttl,
            created_at: Instant::now(),
            last_prune_ms: AtomicU64::new(0),
        }
    }

    fn maybe_prune_expired(&self, now: Instant) {
        let now_ms = now.duration_since(self.created_at).as_millis() as u64;
        let prev = self.last_prune_ms.load(Ordering::Relaxed);
        if now_ms.saturating_sub(prev) < 30_000 {
            return;
        }
        if self
            .last_prune_ms
            .compare_exchange(prev, now_ms, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            self.sessions
                .retain(|_, s| now.duration_since(s.last_used) < self.ttl);
        }
    }

    /// Zero-allocation fast path for single-partition incremental fetch sessions (`session_epoch > 0`,
    /// empty `forgotten`). Returns `Some(Ok(()))` when the session holds exactly this one partition
    /// and was updated in place; returns `Some(Err(err))` on session error; returns `None` when the
    /// session has multiple partitions or a different partition so the caller falls back to `process`.
    pub fn try_update_single_incremental(
        &self,
        session_id: i32,
        session_epoch: i32,
        topic_name: &str,
        topic_id: Uuid,
        partition: i32,
        part: &CachedFetchPartition,
    ) -> Option<Result<(), ResponseError>> {
        let now = Instant::now();
        self.maybe_prune_expired(now);
        let expired = {
            let Some(mut sess) = self.sessions.get_mut(&session_id) else {
                return Some(Err(ResponseError::FetchSessionIdNotFound));
            };
            if now.duration_since(sess.last_used) >= self.ttl {
                true
            } else {
                if sess.epoch != session_epoch {
                    return Some(Err(ResponseError::InvalidFetchSessionEpoch));
                }
                if sess.partitions.len() != 1 {
                    return None;
                }
                let (ref existing_key, ref mut existing_part) = sess.partitions[0];
                if existing_key.partition != partition
                    || existing_key.topic_id != topic_id
                    || existing_key.topic.as_str() != topic_name
                {
                    return None;
                }
                *existing_part = part.clone();
                sess.epoch = if sess.epoch == i32::MAX {
                    1
                } else {
                    sess.epoch + 1
                };
                sess.last_used = now;
                return Some(Ok(()));
            }
        };
        if expired {
            self.sessions.remove(&session_id);
        }
        Some(Err(ResponseError::FetchSessionIdNotFound))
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

        // Close an existing session if session_epoch == -1 with a valid session_id.
        if session_epoch < 0 {
            self.sessions.remove(&session_id);
            return Ok(ResolvedFetchSession {
                session_id: 0,
                is_incremental: false,
                partitions: requested,
            });
        }

        let now = Instant::now();

        // Initial session creation (`session_epoch == 0`).
        if session_epoch == 0 {
            if session_id > 0 {
                self.sessions.remove(&session_id);
            }
            if self.sessions.len() >= self.max_sessions {
                self.sessions
                    .retain(|_, s| now.duration_since(s.last_used) < self.ttl);
                if self.sessions.len() >= self.max_sessions
                    && let Some(oldest_id) = self
                        .sessions
                        .iter()
                        .min_by_key(|entry| entry.value().last_used)
                        .map(|entry| *entry.key())
                {
                    self.sessions.remove(&oldest_id);
                }
            }
            let new_id = self.next_id.fetch_add(1, Ordering::Relaxed).max(1);
            self.sessions.insert(
                new_id,
                FetchSession {
                    epoch: 1,
                    partitions: requested.clone(),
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
        self.maybe_prune_expired(now);

        let expired = {
            let Some(mut sess) = self.sessions.get_mut(&session_id) else {
                return Err(ResponseError::FetchSessionIdNotFound);
            };
            if now.duration_since(sess.last_used) >= self.ttl {
                true
            } else {
                if sess.epoch != session_epoch {
                    return Err(ResponseError::InvalidFetchSessionEpoch);
                }

                // Apply forgotten partitions and updated partitions.
                if !forgotten.is_empty() {
                    sess.partitions.retain(|(k, _)| !forgotten.contains(k));
                }
                for (k, v) in requested {
                    if let Some((_, existing)) = sess.partitions.iter_mut().find(|(ek, _)| ek == &k)
                    {
                        *existing = v;
                    } else {
                        sess.partitions.push((k, v));
                    }
                }

                // Advance session epoch (wraps from i32::MAX back to 1 per KIP-227).
                sess.epoch = if sess.epoch == i32::MAX {
                    1
                } else {
                    sess.epoch + 1
                };
                sess.last_used = now;

                return Ok(ResolvedFetchSession {
                    session_id,
                    is_incremental: true,
                    partitions: sess.partitions.clone(),
                });
            }
        };

        if expired {
            self.sessions.remove(&session_id);
        }
        Err(ResponseError::FetchSessionIdNotFound)
    }
}
