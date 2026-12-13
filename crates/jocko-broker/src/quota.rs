use jocko_raft::ClientQuotaRecord;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::time::Instant;

struct RateWindow {
    window_start: Instant,
    bytes: f64,
}

/// Token-window client quota evaluator for `producer_byte_rate` and `consumer_byte_rate`
/// (Apache Kafka KIP-546 / KIP-55).
#[derive(Default)]
pub struct QuotaManager {
    windows: Mutex<HashMap<(String, String), RateWindow>>,
}

impl QuotaManager {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record `bytes` transferred by `(user, client_id)` for `quota_key`
    /// (`"producer_byte_rate"` or `"consumer_byte_rate"`), returning `throttle_time_ms`.
    pub fn record_and_throttle(
        &self,
        quotas: &[ClientQuotaRecord],
        user: &str,
        client_id: &str,
        quota_key: &str,
        bytes: usize,
    ) -> i32 {
        if quotas.is_empty() {
            return 0;
        }
        let Some(limit_bps) = resolve_quota_limit(quotas, user, client_id, quota_key) else {
            return 0;
        };
        if limit_bps <= 0.0 {
            return 0;
        }

        let key = (format!("{user}:{client_id}"), quota_key.to_string());
        let mut windows = self.windows.lock();
        let now = Instant::now();
        let win = windows.entry(key).or_insert(RateWindow {
            window_start: now,
            bytes: 0.0,
        });

        let elapsed = now.duration_since(win.window_start).as_secs_f64();
        if elapsed >= 1.0 {
            win.window_start = now;
            win.bytes = bytes as f64;
        } else {
            win.bytes += bytes as f64;
        }

        let rate = win.bytes / elapsed.max(0.1);
        if rate > limit_bps {
            let excess_secs = (win.bytes - limit_bps) / limit_bps;
            (excess_secs * 1000.0).clamp(1.0, 30_000.0) as i32
        } else {
            0
        }
    }
}

/// Apache Kafka quota precedence:
/// `(user, client-id)` > `(user, <default>)` > `(user)` > `(<default>, client-id)` > `(<default>)` > `(client-id)` > `(<default client-id>)`.
fn resolve_quota_limit(
    quotas: &[ClientQuotaRecord],
    user: &str,
    client_id: &str,
    quota_key: &str,
) -> Option<f64> {
    let mut best: Option<(u8, f64)> = None;
    for q in quotas {
        let Some(&val) = q.values.get(quota_key) else {
            continue;
        };
        let u_match = match q.entity.get("user") {
            None => Some(0u8),
            Some(None) => Some(1u8),
            Some(Some(name)) if name == user => Some(3u8),
            Some(Some(_)) => None,
        };
        let c_match = match q.entity.get("client-id") {
            None => Some(0u8),
            Some(None) => Some(1u8),
            Some(Some(cid)) if cid == client_id => Some(2u8),
            Some(Some(_)) => None,
        };
        if let (Some(u), Some(c)) = (u_match, c_match) {
            let score = u * 4 + c;
            if score > 0 && best.map(|(s, _)| score > s).unwrap_or(true) {
                best = Some((score, val));
            }
        }
    }
    best.map(|(_, v)| v)
}
