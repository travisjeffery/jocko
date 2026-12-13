use kafka_protocol::messages::ApiKey;
use prometheus::local::LocalHistogram;
use prometheus::{
    Encoder, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts,
    Registry, TextEncoder,
};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

/// Flush threshold for connection-local hot-path counters and histograms.
const LOCAL_METRICS_FLUSH_BATCH: u32 = 64;

/// Maximum interval before flushing buffered connection-local metrics on low-rate or idle sockets.
pub const LOCAL_METRICS_FLUSH_INTERVAL: Duration = Duration::from_millis(250);

/// Per-connection uncontended metrics accumulator for hot Produce/Fetch RPCs.
///
/// Batches atomic counter increments and histogram `f64` CAS updates across `LOCAL_METRICS_FLUSH_BATCH`
/// requests and flushes periodically (`LOCAL_METRICS_FLUSH_INTERVAL`), on idle connection waits,
/// on non-hot admin requests, and on `Drop`.
pub struct ConnectionMetrics {
    global: BrokerMetrics,
    pending_hot: u32,
    last_flush: Instant,
    produce_ok: u64,
    produce_err: u64,
    produce_records: u64,
    produce_bytes: u64,
    produce_duration: LocalHistogram,
    fetch_ok: u64,
    fetch_err: u64,
    fetch_bytes: u64,
    fetch_duration: LocalHistogram,
}

impl ConnectionMetrics {
    pub fn new(global: BrokerMetrics) -> Self {
        let produce_duration = global.produce_handles.duration.local();
        let fetch_duration = global.fetch_handles.duration.local();
        Self {
            global,
            pending_hot: 0,
            last_flush: Instant::now(),
            produce_ok: 0,
            produce_err: 0,
            produce_records: 0,
            produce_bytes: 0,
            produce_duration,
            fetch_ok: 0,
            fetch_err: 0,
            fetch_bytes: 0,
            fetch_duration,
        }
    }

    #[inline]
    pub fn has_pending(&self) -> bool {
        self.pending_hot > 0
    }

    #[inline]
    pub fn record_produce(
        &mut self,
        ok: bool,
        duration_secs: f64,
        records: u64,
        bytes: u64,
        now: Instant,
    ) {
        if ok {
            self.produce_ok += 1;
        } else {
            self.produce_err += 1;
        }
        self.produce_records += records;
        self.produce_bytes += bytes;
        self.produce_duration.observe(duration_secs);
        self.pending_hot += 1;
        if self.pending_hot >= LOCAL_METRICS_FLUSH_BATCH
            || now.saturating_duration_since(self.last_flush) >= LOCAL_METRICS_FLUSH_INTERVAL
        {
            self.flush_at(now);
        }
    }

    #[inline]
    pub fn record_produce_batch(
        &mut self,
        count: usize,
        avg_duration_secs: f64,
        records: u64,
        bytes: u64,
        now: Instant,
    ) {
        self.produce_ok += count as u64;
        self.produce_records += records;
        self.produce_bytes += bytes;
        for _ in 0..count {
            self.produce_duration.observe(avg_duration_secs);
        }
        self.pending_hot += count as u32;
        if self.pending_hot >= LOCAL_METRICS_FLUSH_BATCH
            || now.saturating_duration_since(self.last_flush) >= LOCAL_METRICS_FLUSH_INTERVAL
        {
            self.flush_at(now);
        }
    }

    #[inline]
    pub fn record_fetch(&mut self, ok: bool, duration_secs: f64, bytes: u64, now: Instant) {
        if ok {
            self.fetch_ok += 1;
        } else {
            self.fetch_err += 1;
        }
        self.fetch_bytes += bytes;
        self.fetch_duration.observe(duration_secs);
        self.pending_hot += 1;
        if self.pending_hot >= LOCAL_METRICS_FLUSH_BATCH
            || now.saturating_duration_since(self.last_flush) >= LOCAL_METRICS_FLUSH_INTERVAL
        {
            self.flush_at(now);
        }
    }

    #[inline]
    pub fn record_other(&mut self, api_key: ApiKey, ok: bool, duration_secs: f64) {
        if self.pending_hot > 0 {
            self.flush();
        }
        self.global.record_request(api_key, ok, duration_secs);
    }

    pub fn flush(&mut self) {
        if self.pending_hot == 0 {
            return;
        }
        self.flush_at(Instant::now());
    }

    fn flush_at(&mut self, now: Instant) {
        if self.pending_hot == 0 {
            return;
        }
        if self.produce_ok > 0 || self.produce_err > 0 {
            if self.produce_ok > 0 {
                self.global.produce_handles.ok.inc_by(self.produce_ok);
                self.produce_ok = 0;
            }
            if self.produce_err > 0 {
                self.global.produce_handles.err.inc_by(self.produce_err);
                self.produce_err = 0;
            }
            if self.produce_records > 0 {
                self.global
                    .produce_records_total
                    .inc_by(self.produce_records);
                self.produce_records = 0;
            }
            if self.produce_bytes > 0 {
                self.global.produce_bytes_total.inc_by(self.produce_bytes);
                self.produce_bytes = 0;
            }
            self.produce_duration.flush();
        }

        if self.fetch_ok > 0 || self.fetch_err > 0 {
            if self.fetch_ok > 0 {
                self.global.fetch_handles.ok.inc_by(self.fetch_ok);
                self.fetch_ok = 0;
            }
            if self.fetch_err > 0 {
                self.global.fetch_handles.err.inc_by(self.fetch_err);
                self.fetch_err = 0;
            }
            if self.fetch_bytes > 0 {
                self.global.fetch_bytes_total.inc_by(self.fetch_bytes);
                self.fetch_bytes = 0;
            }
            self.fetch_duration.flush();
        }

        self.pending_hot = 0;
        self.last_flush = now;
    }
}

impl Drop for ConnectionMetrics {
    fn drop(&mut self) {
        self.flush();
    }
}

#[derive(Clone)]
struct ApiMetricHandles {
    ok: IntCounter,
    err: IntCounter,
    duration: Histogram,
}

impl ApiMetricHandles {
    fn resolve(
        requests_total: &IntCounterVec,
        request_duration_seconds: &HistogramVec,
        label: &str,
    ) -> Self {
        Self {
            ok: requests_total.with_label_values(&[label, "ok"]),
            err: requests_total.with_label_values(&[label, "err"]),
            duration: request_duration_seconds.with_label_values(&[label]),
        }
    }

    #[inline]
    fn record(&self, ok: bool, duration_secs: f64) {
        if ok {
            self.ok.inc();
        } else {
            self.err.inc();
        }
        self.duration.observe(duration_secs);
    }
}

/// Prometheus metrics registry for a Jocko broker instance.
#[derive(Clone)]
pub struct BrokerMetrics {
    registry: Arc<Registry>,
    pub requests_total: IntCounterVec,
    pub request_duration_seconds: HistogramVec,
    pub produce_records_total: IntCounter,
    pub produce_bytes_total: IntCounter,
    pub fetch_bytes_total: IntCounter,
    pub active_connections: IntGauge,
    pub topics_count: IntGauge,
    pub partitions_count: IntGauge,
    pub under_replicated_partitions: IntGauge,
    pub consumer_groups_count: IntGauge,
    pub active_transactions_count: IntGauge,
    pub raft_term: IntGauge,
    pub raft_is_leader: IntGauge,
    produce_handles: ApiMetricHandles,
    fetch_handles: ApiMetricHandles,
    metadata_handles: ApiMetricHandles,
    list_offsets_handles: ApiMetricHandles,
    offset_commit_handles: ApiMetricHandles,
    offset_fetch_handles: ApiMetricHandles,
    heartbeat_handles: ApiMetricHandles,
    api_versions_handles: ApiMetricHandles,
}

impl Default for BrokerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

impl BrokerMetrics {
    pub fn new() -> Self {
        let registry = Registry::new();

        let requests_total = IntCounterVec::new(
            Opts::new(
                "jocko_requests_total",
                "Total Kafka protocol requests handled",
            ),
            &["api", "status"],
        )
        .expect("requests_total metric");
        let request_duration_seconds = HistogramVec::new(
            HistogramOpts::new(
                "jocko_request_duration_seconds",
                "Kafka request handling duration in seconds",
            ),
            &["api"],
        )
        .expect("request_duration_seconds metric");
        let produce_records_total = IntCounter::new(
            "jocko_produce_records_total",
            "Total records appended via Produce",
        )
        .expect("produce_records_total");
        let produce_bytes_total = IntCounter::new(
            "jocko_produce_bytes_total",
            "Total bytes appended via Produce",
        )
        .expect("produce_bytes_total");
        let fetch_bytes_total = IntCounter::new(
            "jocko_fetch_bytes_total",
            "Total record bytes served via Fetch",
        )
        .expect("fetch_bytes_total");
        let active_connections = IntGauge::new(
            "jocko_active_connections",
            "Current active client TCP/TLS connections",
        )
        .expect("active_connections");
        let topics_count = IntGauge::new("jocko_topics_count", "Number of topics in cluster")
            .expect("topics_count");
        let partitions_count = IntGauge::new(
            "jocko_partitions_count",
            "Number of local partition replicas hosted",
        )
        .expect("partitions_count");
        let under_replicated_partitions = IntGauge::new(
            "jocko_under_replicated_partitions",
            "Number of leader partitions with ISR < replicas",
        )
        .expect("under_replicated_partitions");
        let consumer_groups_count = IntGauge::new(
            "jocko_consumer_groups_count",
            "Number of active consumer groups",
        )
        .expect("consumer_groups_count");
        let active_transactions_count = IntGauge::new(
            "jocko_active_transactions_count",
            "Number of ongoing transactions",
        )
        .expect("active_transactions_count");
        let raft_term =
            IntGauge::new("jocko_raft_term", "Current Raft consensus term").expect("raft_term");
        let raft_is_leader = IntGauge::new(
            "jocko_raft_is_leader",
            "1 if this broker is the active Raft controller leader, 0 otherwise",
        )
        .expect("raft_is_leader");

        let _ = registry.register(Box::new(requests_total.clone()));
        let _ = registry.register(Box::new(request_duration_seconds.clone()));
        let _ = registry.register(Box::new(produce_records_total.clone()));
        let _ = registry.register(Box::new(produce_bytes_total.clone()));
        let _ = registry.register(Box::new(fetch_bytes_total.clone()));
        let _ = registry.register(Box::new(active_connections.clone()));
        let _ = registry.register(Box::new(topics_count.clone()));
        let _ = registry.register(Box::new(partitions_count.clone()));
        let _ = registry.register(Box::new(under_replicated_partitions.clone()));
        let _ = registry.register(Box::new(consumer_groups_count.clone()));
        let _ = registry.register(Box::new(active_transactions_count.clone()));
        let _ = registry.register(Box::new(raft_term.clone()));
        let _ = registry.register(Box::new(raft_is_leader.clone()));

        let produce_handles =
            ApiMetricHandles::resolve(&requests_total, &request_duration_seconds, "Produce");
        let fetch_handles =
            ApiMetricHandles::resolve(&requests_total, &request_duration_seconds, "Fetch");
        let metadata_handles =
            ApiMetricHandles::resolve(&requests_total, &request_duration_seconds, "Metadata");
        let list_offsets_handles =
            ApiMetricHandles::resolve(&requests_total, &request_duration_seconds, "ListOffsets");
        let offset_commit_handles =
            ApiMetricHandles::resolve(&requests_total, &request_duration_seconds, "OffsetCommit");
        let offset_fetch_handles =
            ApiMetricHandles::resolve(&requests_total, &request_duration_seconds, "OffsetFetch");
        let heartbeat_handles =
            ApiMetricHandles::resolve(&requests_total, &request_duration_seconds, "Heartbeat");
        let api_versions_handles =
            ApiMetricHandles::resolve(&requests_total, &request_duration_seconds, "ApiVersions");

        Self {
            registry: Arc::new(registry),
            requests_total,
            request_duration_seconds,
            produce_records_total,
            produce_bytes_total,
            fetch_bytes_total,
            active_connections,
            topics_count,
            partitions_count,
            under_replicated_partitions,
            consumer_groups_count,
            active_transactions_count,
            raft_term,
            raft_is_leader,
            produce_handles,
            fetch_handles,
            metadata_handles,
            list_offsets_handles,
            offset_commit_handles,
            offset_fetch_handles,
            heartbeat_handles,
            api_versions_handles,
        }
    }

    pub fn new_connection_metrics(&self) -> ConnectionMetrics {
        ConnectionMetrics::new(self.clone())
    }

    /// Record request count and latency without formatting or label-map locking on hot APIs.
    #[inline]
    pub fn record_request(&self, api_key: ApiKey, ok: bool, duration_secs: f64) {
        match api_key {
            ApiKey::Produce => self.produce_handles.record(ok, duration_secs),
            ApiKey::Fetch => self.fetch_handles.record(ok, duration_secs),
            ApiKey::Metadata => self.metadata_handles.record(ok, duration_secs),
            ApiKey::ListOffsets => self.list_offsets_handles.record(ok, duration_secs),
            ApiKey::OffsetCommit => self.offset_commit_handles.record(ok, duration_secs),
            ApiKey::OffsetFetch => self.offset_fetch_handles.record(ok, duration_secs),
            ApiKey::Heartbeat => self.heartbeat_handles.record(ok, duration_secs),
            ApiKey::ApiVersions => self.api_versions_handles.record(ok, duration_secs),
            other => {
                let api_label = format!("{other:?}");
                let status = if ok { "ok" } else { "err" };
                self.requests_total
                    .with_label_values(&[&api_label, status])
                    .inc();
                self.request_duration_seconds
                    .with_label_values(&[&api_label])
                    .observe(duration_secs);
            }
        }
    }

    pub fn render_prometheus(&self) -> String {
        let mut buf = Vec::new();
        let encoder = TextEncoder::new();
        let families = self.registry.gather();
        let _ = encoder.encode(&families, &mut buf);
        String::from_utf8_lossy(&buf).into_owned()
    }
}

/// Snapshot passed to the lightweight HTTP `/healthz`, `/readyz`, and `/metrics` server.
pub type HealthProvider = Arc<dyn Fn() -> serde_json::Value + Send + Sync>;

pub async fn serve_metrics_http(
    listener: TcpListener,
    metrics: BrokerMetrics,
    health: HealthProvider,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    break;
                }
            }
            res = listener.accept() => {
                let Ok((mut stream, _)) = res else { continue };
                let metrics = metrics.clone();
                let health = Arc::clone(&health);
                tokio::spawn(async move {
                    let mut req_buf = [0u8; 2048];
                    let Ok(n) = stream.read(&mut req_buf).await else { return };
                    if n == 0 { return; }
                    let req = String::from_utf8_lossy(&req_buf[..n]);
                    let first_line = req.lines().next().unwrap_or("");
                    let path = first_line.split_whitespace().nth(1).unwrap_or("/");

                    let (status, content_type, body) = match path {
                        "/metrics" => (
                            "200 OK",
                            "text/plain; version=0.0.4; charset=utf-8",
                            metrics.render_prometheus(),
                        ),
                        "/healthz" | "/readyz" => {
                            let v = health();
                            ("200 OK", "application/json", v.to_string())
                        }
                        _ => (
                            "404 Not Found",
                            "text/plain",
                            "endpoints: /metrics, /healthz, /readyz\n".to_string(),
                        ),
                    };

                    let resp = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.flush().await;
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_metrics_flushes_on_interval_without_hitting_batch_limit() {
        let metrics = BrokerMetrics::new();
        let mut conn = metrics.new_connection_metrics();
        let t0 = Instant::now();

        conn.record_produce(true, 0.001, 10, 1024, t0);
        assert!(conn.has_pending());
        assert_eq!(metrics.produce_records_total.get(), 0);

        let t1 = t0 + LOCAL_METRICS_FLUSH_INTERVAL;
        conn.record_produce(true, 0.001, 5, 512, t1);
        assert!(!conn.has_pending());
        assert_eq!(metrics.produce_records_total.get(), 15);
        assert_eq!(metrics.produce_bytes_total.get(), 1536);
        assert_eq!(metrics.produce_handles.ok.get(), 2);
    }
}
