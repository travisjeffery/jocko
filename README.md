# Jocko

[![CI](https://github.com/travisjeffery/jocko/actions/workflows/ci.yml/badge.svg)](https://github.com/travisjeffery/jocko/actions/workflows/ci.yml)

Kafka-compatible distributed commit log broker in Rust — single binary, zero ZooKeeper.

## Goals

- Implement a Kafka-compatible broker in Rust
- Wire-protocol compatible with Apache Kafka so standard Kafka clients (`librdkafka`, `rskafka`, `franz-go`, `kafka-clients`, `kcat`, etc.) work out of the box
- Distribute a single standalone binary with no JVM and no ZooKeeper
- Embedded Raft consensus (`openraft`) for cluster metadata and automatic leader failover
- Smarter operational defaults, including disk-percentage retention (`retention.disk.percent`) alongside time and byte retention
- Clean, modular workspace architecture that is easy to read, test, and extend

## Feature Highlights

- **51 Apache Kafka wire-protocol APIs** (`Produce`, `Fetch`, `ListOffsets`, `Metadata`, `OffsetForLeaderEpoch`, `ApiVersions`, Classic & KIP-848 Consumer Groups, EOS Transactions, Topic/Partition/Config/Quota/Reassignment Admin, SASL, ACLs, SCRAM, Quorum & Cluster introspection)
- **Durable commit log engine**: RecordBatch v2 (plus v0/v1 upconversion), CRC32C checks, zero-decompression passthrough, `none`/`gzip`/`snappy`/`lz4`/`zstd`, sparse `.index`/`.timeindex`, crash recovery, `retention.ms`, `retention.bytes`, `retention.disk.percent`, and key-based log compaction
- **Replication & failover**: Embedded Raft controller with KIP-590 request forwarding, dynamic node join (`--join`), leader/follower log replication, ISR tracking, `acks=0/1/all`, `min.insync.replicas`, and automatic leader failover
- **Consumer groups**: Classic protocol (with static membership KIP-345 & KIP-394) and KIP-848 server-side cooperative rebalancing (`uniform` & `range` assignors), with Raft-persisted offsets
- **Exactly-once semantics (EOS)**: Idempotent producer sequence deduplication, epoch fencing, multi-partition transactions, `TxnOffsetCommit`, `COMMIT`/`ABORT` control batches, and `read_committed` isolation
- **Security**: TLS/mTLS (`rustls`), SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), dynamic Raft-replicated SCRAM credentials, `StandardAuthorizer`-compatible ACLs, and per-user/client-id throughput quotas
- **Observability & CLI**: Built-in Prometheus `/metrics`, `/healthz`, `/readyz`, structured logs, and admin/produce/consume CLI in the same binary

See the full **[Apache Kafka Compatibility Matrix](docs/compatibility.md)**, **[Benchmarks](docs/benchmarks.md)**, **[Configuration & Operations Guide](docs/configuration.md)**, and **[Using Jocko from Go](docs/using-from-go.md)**.

## Performance & Benchmarks

Jocko ships a reproducible container harness (`bench/`) comparing Jocko against pinned **Apache Kafka 4.0.2** using Apache Kafka's official `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh`. These numbers measure a controlled single-node harness, not production cluster performance — read the caveats below and in **[docs/benchmarks.md](docs/benchmarks.md)** before quoting any figure.

**Test setup (`2026-12-13`, Jocko commit `8b15e99bd9c038a337a79f4e4f011d0b8e4d9cb6`):** Linux `x86_64` host (32 CPUs, load average about 2.4–3.5); single-node `RF=1`, 3 partitions, no compression; one broker running at a time on a private container network, each broker limited to **4 CPUs** and **4 GiB memory** (swap disabled) with `tmpfs` data storage; `0 ms` initial group rebalance delay on both brokers; median of **3 repeats** of **200,000 records** per cell (by end-to-end `Records/s`) after a discarded **20,000-record** warmup, with a fresh consumer group per consume repeat.

### Produce

| Record size | acks | System | Records/s | MB/s | Avg ms | p50 ms | p99 ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Jocko | 576,369 | 54.97 | 0.86 | 0 | 9 |
| 100 B | 1 | Apache Kafka 4.0.2 | 554,017 | 52.84 | 5.28 | 3 | 23 |
| 100 B | all | Jocko | 471,698 | 44.98 | 0.28 | 0 | 2 |
| 100 B | all | Apache Kafka 4.0.2 | 441,501 | 42.10 | 1.02 | 1 | 4 |
| 1024 B | 1 | Jocko | 285,714 | 279.02 | 3.13 | 0 | 25 |
| 1024 B | 1 | Apache Kafka 4.0.2 | 188,324 | 183.91 | 80.22 | 76 | 161 |
| 1024 B | all | Jocko | 262,467 | 256.32 | 0.20 | 0 | 2 |
| 1024 B | all | Apache Kafka 4.0.2 | 179,051 | 174.85 | 71.78 | 59 | 206 |

### Consume

Each consume cell reads 200,000 records from the topic populated by the corresponding `(Record size, acks)` produce cell. `Records/s` and `MB/s` are end-to-end (including group join and rebalance in `Rebal ms`), while `Fetch Rec/s` and `Fetch MB/s` measure steady-state fetch throughput excluding rebalance (`kafka-consumer-perf-test.sh` reports throughput only).

| Record size | acks | System | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms |
| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 100 B | 1 | Jocko | 636,054 | 60.66 | 1,372,308 | 130.87 | 169 |
| 100 B | 1 | Apache Kafka 4.0.2 | 616,695 | 58.81 | 1,293,071 | 123.32 | 170 |
| 100 B | all | Jocko | 669,294 | 63.83 | 1,419,284 | 135.35 | 158 |
| 100 B | all | Apache Kafka 4.0.2 | 615,849 | 58.73 | 1,325,503 | 126.41 | 174 |
| 1024 B | 1 | Jocko | 524,414 | 512.12 | 906,452 | 885.21 | 161 |
| 1024 B | 1 | Apache Kafka 4.0.2 | 475,069 | 463.93 | 792,407 | 773.84 | 169 |
| 1024 B | all | Jocko | 529,241 | 516.84 | 909,332 | 888.02 | 158 |
| 1024 B | all | Apache Kafka 4.0.2 | 493,830 | 482.26 | 860,494 | 840.33 | 173 |

### Key Caveats

- **Single-node, `RF=1`:** Measures a single broker's hot path rather than replication, failover, or multi-broker scaling; with one replica, `acks=all` only waits for the leader.
- **`tmpfs` storage:** Removes disk and `fsync` cost; real disks change throughput and latency, especially for `acks=all`.
- **Loopback bridge network:** The load generator shares the same host and private bridge network as the broker rather than a datacenter network.
- **Rebalance overhead on short 100 B consume runs:** On 200,000-record 100 B runs, one-time group rebalance (about 158–174 ms with `0 ms` initial rebalance delay) is comparable to the fetch duration (~113–158 ms); use `Fetch Rec/s` and `Fetch MB/s` for steady-state fetch throughput.

See **[docs/benchmarks.md#caveats](docs/benchmarks.md#caveats)** for run-to-run variance, producer defaults, and full caveats.

### Reproduce Locally

```bash
# Run the full Jocko vs Apache Kafka 4.0.2 benchmark matrix (requires Docker or compatible runtime)
make bench

# Run host-side parser and harness unit tests (no containers)
make bench-test
```

See **[docs/benchmarks.md](docs/benchmarks.md)** for methodology, smoke-run flags, and container sizing options.

## Architecture & Workspace Layout

```text
├── Cargo.toml
├── config.example.toml         annotated TOML broker config
├── docs/
│   ├── benchmarks.md           Jocko vs Apache Kafka benchmark methodology, results & caveats
│   ├── compatibility.md        Kafka wire-protocol & feature parity matrix
│   ├── configuration.md        build, CLI, config, clustering & security guide
│   └── using-from-go.md        using Rust Jocko from Go (service, subprocess, FFI)
├── bench/                      reproducible produce/consume benchmark harness vs Apache Kafka
├── _examples/
│   ├── cluster/                local & Docker Compose 3-node cluster guide
│   └── clients/                Kafka client usage examples
├── charts/
│   └── jocko/                  Helm chart for a Kubernetes StatefulSet cluster
└── crates/
    ├── jocko-storage/          commit log segments, indexes, compression, retention, compaction
    ├── jocko-raft/             embedded OpenRaft controller & replicated cluster metadata
    ├── jocko-security/         TLS/mTLS, SASL PLAIN/SCRAM, StandardAuthorizer ACLs
    ├── jocko-coordinator/      classic & KIP-848 consumer group + transaction coordinators
    ├── jocko-broker/           Kafka wire-protocol server, 51 API handlers, replication, quotas, metrics
    └── jocko/                  single-binary CLI (broker, topic, produce, consume, group, config, acl, cluster)
```

## Installation

### Prebuilt Binaries (GitHub Releases)

Prebuilt standalone binaries are published on [GitHub Releases](https://github.com/travisjeffery/jocko/releases) for `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`, and `aarch64-apple-darwin`, along with `SHA256SUMS` (see [CHANGELOG.md](CHANGELOG.md) for release notes):

```bash
VERSION=v0.3.0
TARGET=x86_64-unknown-linux-gnu # or aarch64-unknown-linux-gnu, aarch64-apple-darwin
BASE_URL="https://github.com/travisjeffery/jocko/releases/download/${VERSION}"

curl -fsSLO "${BASE_URL}/jocko-${VERSION}-${TARGET}.tar.gz"
curl -fsSLO "${BASE_URL}/SHA256SUMS"

# Verify checksum (Linux)
grep -F "jocko-${VERSION}-${TARGET}.tar.gz" SHA256SUMS | sha256sum -c -
# Verify checksum (macOS)
# grep -F "jocko-${VERSION}-${TARGET}.tar.gz" SHA256SUMS | shasum -a 256 -c -

tar -xzf "jocko-${VERSION}-${TARGET}.tar.gz"
install -m 755 "jocko-${VERSION}-${TARGET}/jocko" /usr/local/bin/jocko
jocko --version
```

### Container Image (GHCR)

Multi-architecture container images (`linux/amd64`, `linux/arm64`) are published to the GitHub Container Registry. Stable releases publish versioned tags (`v0.3.0`, `0.3.0`, `0.3`) and `latest`:

```bash
docker pull ghcr.io/travisjeffery/jocko:v0.3.0
# or
docker pull ghcr.io/travisjeffery/jocko:latest
```

The image entrypoint is `jocko` with default command `broker --data-dir /var/lib/jocko --bootstrap`; it exposes `9092` (Kafka), `9093` (Raft), and `9095` (metrics/health) and stores data in the `/var/lib/jocko` volume. Run a single broker with persistent storage and an `--advertised-addr` your Kafka clients can reach:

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
```

See [docs/configuration.md](docs/configuration.md#run-with-docker-published-image) for container produce/consume and cleanup commands.

## Quick Start

### Build from Source

```bash
git clone https://github.com/travisjeffery/jocko.git
cd jocko
cargo build --release -p jocko
```

### Run a Single Broker

```bash
./target/release/jocko broker --id 1 --data-dir /tmp/jocko --bootstrap
```

In another terminal:

```bash
./target/release/jocko topic create --topic events --partitions 3
./target/release/jocko produce --topic events --key k1 --value "hello from jocko"
./target/release/jocko consume --topic events --from-beginning --max-messages 1
```

### Run a 3-Node Cluster with Docker Compose

The repository [`docker-compose.yml`](docker-compose.yml) builds the image from source:

```bash
docker compose up --build
```

To run the same 3-node cluster from the published image instead, save this as `docker-compose.override.yml` next to `docker-compose.yml` (Compose merges it automatically) and start with `--no-build`:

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
```

Or build the standalone container image yourself:

```bash
docker build -t travisjeffery/jocko:latest .
```

### Run a 3-Node Cluster on Kubernetes with Helm

```bash
helm install jocko charts/jocko --namespace jocko --create-namespace
helm test jocko -n jocko
```

The chart runs the brokers as a StatefulSet with a headless service for
Raft peer discovery, per-pod PVCs, and health probes. See the
[chart README](charts/jocko/README.md) for client addressing, scaling,
and persistence notes.

## Using from Go

Jocko speaks the standard Apache Kafka wire protocol, so Go applications can use the Rust broker without a JVM or ZooKeeper:

- **Separate service or sidecar (recommended):** run the standalone `jocko` binary or Docker/Compose image and connect with `franz-go`, `segmentio/kafka-go`, `confluent-kafka-go`, or `IBM/sarama`.
- **Embedded subprocess / test harness:** launch `jocko broker` from Go via `os/exec` (zero `cgo`) with a temporary data directory, `/readyz` polling, and graceful `SIGINT`/`SIGTERM` shutdown.
- **In-process FFI & legacy Go bridge:** see the guide for the C-ABI FFI wrapper pattern over `jocko-broker` / `jocko-storage` and for pinning the final Go commit (`15b2579`, immediately before PR #190 / `68b707f`) while migrating.

See **[docs/using-from-go.md](docs/using-from-go.md)** for full examples and trade-offs.

## Testing

```bash
# Unit tests, 3-node Raft replication/failover tests, protocol parity tests,
# CLI end-to-end tests, and real librdkafka + rskafka client compatibility tests
cargo test --workspace
```

See [docs/configuration.md](docs/configuration.md#prerequisites) for the system packages needed to compile the `rdkafka` compatibility test harness.

## Reading

- [Building Distributed Services with Go](https://pragprog.com/titles/tjgo/distributed-services-with-go/) — original PragProg book inspired by building Jocko
- [How Jocko's built-in service discovery and consensus works](https://medium.com/the-hoard/building-a-kafka-that-doesnt-depend-on-zookeeper-2c4701b6e961)
- [How Jocko's (and Kafka's) storage internals work](https://medium.com/the-hoard/how-kafkas-storage-internals-work-3a29b02e026)

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup, linting, testing, and pull request guidelines.

## License

Jocko is under the MIT license, see [LICENSE](LICENSE) for details.

---

- [travisjeffery.com](https://travisjeffery.com)
- GitHub [@travisjeffery](https://github.com/travisjeffery)
