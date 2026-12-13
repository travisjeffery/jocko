use kafka_protocol::messages::ApiKey;
use prometheus::{
    Encoder, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGauge, Opts,
    Registry, TextEncoder,
};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::watch;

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
