# Building, Running, and Configuring Jocko

## Building from Source

### Prerequisites
- Rust toolchain **1.88+** (Edition 2024)
- Running the full `cargo test --workspace` suite also compiles `rdkafka`/`librdkafka` for Kafka client compatibility tests, which requires:
  - Debian/Ubuntu: `cmake pkg-config libssl-dev libsasl2-dev libzstd-dev liblz4-dev`
  - Arch Linux: `cmake pkgconf openssl cyrus-sasl zstd lz4`
  - macOS: `brew install cmake pkg-config openssl zstd lz4`
- Building the `jocko` broker binary itself (`cargo build --release -p jocko`) requires only a C compiler and produces a standalone binary with no external OpenSSL or SASL runtime dependencies.

### Build Commands

```bash
# Release binary at target/release/jocko
cargo build --release -p jocko

# Run full workspace unit, cluster, and Kafka client compatibility test suite
cargo test --workspace

# Format & lint
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
```

## Quick Start (Single Broker)

Start a single-node Jocko broker:

```bash
jocko broker --id 1 --data-dir /tmp/jocko --bootstrap
```

By default it listens on:
- `0.0.0.0:9092` — Kafka wire protocol
- `127.0.0.1:9093` — Embedded Raft controller RPC
- `0.0.0.0:9095` — HTTP Prometheus `/metrics`, `/healthz`, `/readyz`

Use the built-in CLI (or any Kafka client) to create a topic, produce, and consume:

```bash
jocko topic create --topic events --partitions 3 --replication-factor 1
jocko produce --topic events --key user-1 --value "hello jocko"
jocko consume --topic events --from-beginning --max-messages 1
jocko cluster describe
jocko cluster quorum
```

## Multi-Broker Cluster (3 Nodes, No ZooKeeper)

Start node 1 as the bootstrap Raft node, then join nodes 2 and 3 via `--join`:

```bash
# Node 1 (bootstrap)
jocko broker \
  --id 1 \
  --data-dir /tmp/jocko-1 \
  --broker-addr 127.0.0.1:9092 \
  --raft-addr 127.0.0.1:9093 \
  --metrics-addr 127.0.0.1:9095 \
  --bootstrap

# Node 2
jocko broker \
  --id 2 \
  --data-dir /tmp/jocko-2 \
  --broker-addr 127.0.0.1:9192 \
  --raft-addr 127.0.0.1:9193 \
  --metrics-addr 127.0.0.1:9195 \
  --join 127.0.0.1:9093

# Node 3
jocko broker \
  --id 3 \
  --data-dir /tmp/jocko-3 \
  --broker-addr 127.0.0.1:9292 \
  --raft-addr 127.0.0.1:9293 \
  --metrics-addr 127.0.0.1:9295 \
  --join 127.0.0.1:9093
```

Create a replicated topic and verify leadership/ISR:

```bash
jocko topic create --broker-addr 127.0.0.1:9092 --topic orders --partitions 3 --replication-factor 3
jocko topic describe --broker-addr 127.0.0.1:9092 --topic orders
```

For Docker Compose, see [`docker-compose.yml`](../docker-compose.yml) and [`_examples/cluster/README.md`](../_examples/cluster/README.md).

## Run with Docker (Published Image)

Prebuilt multi-arch (`linux/amd64`, `linux/arm64`) images are published to the GitHub Container Registry. Stable releases publish versioned tags (`v0.3.0`, `0.3.0`, `0.3`) and `latest`:

```bash
docker pull ghcr.io/travisjeffery/jocko:v0.3.0
# or
docker pull ghcr.io/travisjeffery/jocko:latest
```

The image entrypoint is `jocko` with default command `broker --data-dir /var/lib/jocko --bootstrap`. It exposes `9092` (Kafka wire protocol), `9093` (embedded Raft RPC), and `9095` (HTTP `/metrics`, `/healthz`, `/readyz`) and declares the data volume `/var/lib/jocko`.

Run a single broker, publishing the Kafka and metrics ports and persisting data in a named volume. Set `--advertised-addr` to an address your Kafka clients can reach (for clients on the Docker host, the published `127.0.0.1:9092` below):

```bash
docker run -d --name jocko \
  -p 9092:9092 -p 9095:9095 \
  -v jocko-data:/var/lib/jocko \
  ghcr.io/travisjeffery/jocko:v0.3.0 \
  broker --id 1 --data-dir /var/lib/jocko \
  --broker-addr 0.0.0.0:9092 \
  --advertised-addr 127.0.0.1:9092 \
  --metrics-addr 0.0.0.0:9095 \
  --bootstrap

curl http://127.0.0.1:9095/readyz
docker exec jocko jocko topic create --topic events --partitions 3
docker exec jocko jocko produce --topic events --key k1 --value "hello from jocko"
docker exec jocko jocko consume --topic events --from-beginning --max-messages 1
```

To stop and remove the container and its named volume:

```bash
docker rm -f jocko
docker volume rm jocko-data
```

To run the 3-node cluster from [`docker-compose.yml`](../docker-compose.yml) with the published image instead of building from source, save this as `docker-compose.override.yml` next to `docker-compose.yml` (Compose merges it automatically) and start with `--no-build`:

```yaml
services:
  jocko-1:
    image: ghcr.io/travisjeffery/jocko:v0.3.0
  jocko-2:
    image: ghcr.io/travisjeffery/jocko:v0.3.0
  jocko-3:
    image: ghcr.io/travisjeffery/jocko:v0.3.0
```

```bash
docker compose pull
docker compose up -d --no-build
curl http://127.0.0.1:9095/healthz
docker compose down -v
```

Without the override, `docker compose up --build` builds `travisjeffery/jocko:latest` from the repository [`Dockerfile`](../Dockerfile) as before.

## Configuration

Jocko can be configured via a TOML file (`--config path/to/jocko.toml`), environment variables, and CLI flags. Precedence is: **CLI flags > environment variables > TOML file > built-in defaults**.

See [`config.example.toml`](../config.example.toml) for a complete, documented configuration file.

### Broker Flags & Environment Variables

| CLI Flag | Environment Variable | Default | Description |
|---|---|---|---|
| `--config <PATH>` | `JOCKO_CONFIG` | — | Path to TOML configuration file |
| `--id <INT>` | `JOCKO_BROKER_ID` | `1` | Unique positive broker ID |
| `--broker-addr <ADDR>` | `JOCKO_BROKER_ADDR` | `0.0.0.0:9092` | Kafka wire-protocol bind address |
| `--advertised-addr <ADDR>` | `JOCKO_ADVERTISED_ADDR` | resolved `broker_addr` | Address advertised to Kafka clients |
| `--raft-addr <ADDR>` | `JOCKO_RAFT_ADDR` | `127.0.0.1:9093` | Embedded Raft RPC bind address |
| `--advertised-raft-addr <ADDR>` | `JOCKO_ADVERTISED_RAFT_ADDR` | resolved `raft_addr` | Raft address advertised to peers |
| `--metrics-addr <ADDR>` | `JOCKO_METRICS_ADDR` | `0.0.0.0:9095` | HTTP metrics/health bind address (empty disables) |
| `--data-dir <DIR>` | `JOCKO_DATA_DIR` | `/tmp/jocko` | Directory for commit logs and Raft state |
| `--rack <STRING>` | `JOCKO_RACK` | — | Optional rack label for rack-aware replica placement |
| `--cluster-id <STRING>` | `JOCKO_CLUSTER_ID` | auto UUID | Explicit cluster identifier |
| `--bootstrap` | — | `true` (unless `--join` is set) | Bootstrap a fresh Raft quorum |
| `--join <ADDR>` | — | `[]` | Peer Raft address to join (repeatable) |
| `--voter <ID=ADDR>` | — | `{}` | Static initial Raft voters (repeatable) |
| `--security-protocol <PROTO>` | `JOCKO_SECURITY_PROTOCOL` | `PLAINTEXT` | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT`, `SASL_SSL` |
| `--tls-cert <PATH>` | — | — | Server certificate PEM path |
| `--tls-key <PATH>` | — | — | Server private key PEM path |
| `--tls-client-ca <PATH>` | — | — | Client CA PEM path for mTLS |
| `--tls-require-client-auth` | — | `false` | Require verified client certs when CA is set |
| `--sasl-user <USER:PASS>` | — | `[]` | Static SASL bootstrap credential (repeatable) |
| `--enable-acls` | — | `false` | Enforce Kafka ACLs |
| `--super-user <PRINCIPAL>` | — | `[]` | Super user bypassing ACLs, e.g. `User:admin` (repeatable) |
| `--default-partitions <INT>` | — | `1` | Default partitions for auto-created topics |
| `--default-replication-factor <INT>` | — | `1` | Default RF for auto-created topics |
| `--no-auto-create-topics` | — | `false` | Disable topic auto-creation on `Metadata` |
| `--retention-disk-percent <FLOAT>` | — | disabled | Smart disk-usage retention limit (`1..=99`) |
| `--log-level <LEVEL>` | `JOCKO_LOG_LEVEL` | `info` | `trace`, `debug`, `info`, `warn`, `error` |
| `--log-format <FMT>` | `JOCKO_LOG_FORMAT` | `text` | `text` or `json` |

### Smart Disk-Percentage Retention

In addition to standard Kafka `retention.ms` and `retention.bytes`, Jocko supports `retention.disk.percent` (both globally via `--retention-disk-percent` / `default_log_config.retention_disk_percent` and per-topic via Kafka topic configs):

```bash
jocko topic create \
  --topic clickstream \
  --partitions 6 \
  --config retention.disk.percent=80
```

During periodic log maintenance, Jocko checks filesystem utilization on `--data-dir` via `statvfs` and prunes the oldest closed segments whenever disk usage exceeds the configured threshold.

### Topic Configurations Supported

Per-topic overrides via `CreateTopics`, `AlterConfigs`, `IncrementalAlterConfigs`, or `jocko config alter`:

- `cleanup.policy`: `delete`, `compact`, `compact,delete`
- `compression.type`: `producer`, `uncompressed`, `gzip`, `snappy`, `lz4`, `zstd`
- `message.timestamp.type`: `CreateTime`, `LogAppendTime`
- `segment.bytes`, `segment.ms`, `index.interval.bytes`
- `retention.bytes`, `retention.ms`, `retention.disk.percent`
- `max.message.bytes`
- `delete.retention.ms`, `min.compaction.lag.ms`
- `min.insync.replicas`, `unclean.leader.election.enable`
- `flush.messages`, `flush.ms`

### Broker version compatibility

The Kafka client version is independent of the Jocko storage and Raft formats.
These suites run one Jocko build across the cluster. The coordinator now writes
Raft commands for group snapshots that older builds do not understand. Mixed-
version clusters and in-place downgrades are not tested; keep a restorable
backup before upgrading existing data directories.

## Security Setup Examples

For a multi-broker SASL cluster, set `inter_broker_sasl_user` and
`inter_broker_sasl_mechanism` in TOML, and configure that dedicated account in
`sasl_users` on each broker. Replication does not fall back to a client account.
Use `SASL_SSL` to protect credentials in transit. For TLS peers, certificates
must match their advertised hosts. ACLs on mTLS use the certificate subject
(e.g. `User:CN=systemtest`), not the bare common name. If upgrading from a
build that used the bare CN, provision matching subject-DN ACLs, super-user
entries and user quotas before switching brokers; SASL usernames are unchanged.

### SASL_SSL with SCRAM-SHA-256 and ACLs

```bash
jocko broker \
  --id 1 \
  --data-dir /var/lib/jocko \
  --bootstrap \
  --security-protocol SASL_SSL \
  --tls-cert /etc/jocko/server.crt \
  --tls-key /etc/jocko/server.key \
  --sasl-user admin:supersecret \
  --enable-acls \
  --super-user User:admin
```

Dynamic SCRAM users can also be provisioned at runtime using Kafka's `AlterUserScramCredentials` API (replicated across all brokers via Raft).

## CLI Subcommands Reference

| Command | Examples |
|---|---|
| `jocko broker` | Run a broker node (`--config`, `--bootstrap`, `--join`, security flags) |
| `jocko topic` | `create`, `list`, `describe`, `delete`, `alter-partitions` |
| `jocko produce` | Produce `--value` or stdin lines with `--key`, `--partition`, `--compression` |
| `jocko consume` | Consume from `--from-beginning` or `--offset`, with optional `--max-messages` |
| `jocko group` | `list`, `describe`, `offsets`, `delete` |
| `jocko config` | `describe`, `alter` (`--set k=v`, `--delete k`) for topics or brokers |
| `jocko acl` | `create`, `list`, `delete` |
| `jocko cluster` | `describe`, `quorum` |

## Observability & Prometheus Metrics

When `--metrics-addr` is enabled (default `0.0.0.0:9095`):

- `GET /healthz` and `GET /readyz`: JSON broker health summary (`status`, `broker_id`, `cluster_id`, `controller_id`, `raft_term`, `topics`, `live_brokers`).
- `GET /metrics`: Prometheus text exposition format including:
  - `jocko_requests_total{api,status}`
  - `jocko_request_duration_seconds{api}`
  - `jocko_produce_records_total`, `jocko_produce_bytes_total`, `jocko_fetch_bytes_total`
  - `jocko_active_connections`
  - `jocko_topics_count`, `jocko_partitions_count`, `jocko_under_replicated_partitions`
  - `jocko_consumer_groups_count`, `jocko_active_transactions_count`
  - `jocko_raft_term`, `jocko_raft_is_leader`
