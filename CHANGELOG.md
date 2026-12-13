# Changelog

All notable changes to Jocko are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.0] - 2026-12-13

Performance, recovery, Kubernetes deployment, Windows storage support, and
reproducible benchmarking release following `v0.2.0`.

### Performance

- **Consume and produce hot-path optimizations** (#202, #203):
  - Added zero-copy Linux `sendfile()` streaming for plaintext `FetchResponse`
    (v4–v17), single-`pread` segment read slices with in-memory batch spans,
    lock-free `PartitionLog::read`, zero-allocation single-partition `Fetch`
    fast paths, sharded `FetchSessionCache` with in-place KIP-227 session
    updates, and `O(1)` `first_unstable_offset`.
  - Added in-place zero-copy `Produce` batch patching with lock-free parallel
    CRC32C outside the partition write lock, pipelined single-partition group
    commit with vectored `writev` (with tightened `prev.base_sequence >= 0`
    continuation validation in #203), Kafka-style `ProducerStateStore`
    snapshots on roll/flush, buffered `.index`/`.timeindex` appends,
    copy-on-write `Arc<ClusterMetadata>`, per-connection metadata/log caches
    and batched Prometheus metrics, and thin LTO (`lto = "thin"`,
    `codegen-units = 1`) in the release profile.
  - **Verified benchmark highlights** (single-node RF=1, 4 CPUs / 4 GiB /
    tmpfs vs pinned Apache Kafka 4.0.2, median of 3 runs; see
    [`docs/benchmarks.md`](docs/benchmarks.md) for the full table, methodology,
    and caveats): Jocko leads Apache Kafka 4.0.2 across all **8/8** benchmark
    cells (100 B and 1024 B records at `acks=1` and `acks=all`), with up to
    **+51.7%** higher produce throughput on 1024 B `acks=1` (`285,714` vs
    `188,324` records/s; `279.02` vs `183.91` MB/s; `25 ms` vs `161 ms` p99),
    **+46.6%** higher produce throughput and **`2 ms` vs `206 ms` p99 latency**
    on 1024 B `acks=all` (`262,467` vs `179,051` records/s; `0.20 ms` vs
    `71.78 ms` avg), `576,369` vs `554,017` records/s on 100 B `acks=1`
    (`9 ms` vs `23 ms` p99), `471,698` vs `441,501` records/s on 100 B
    `acks=all` (`2 ms` vs `4 ms` p99), and higher end-to-end
    (`524,414`–`669,294` vs `475,069`–`616,695` records/s) and steady-state
    fetch throughput (`906,452`–`1,419,284` vs `792,407`–`1,325,503` records/s)
    on all 4 consume cells.
- **Fast closed-segment recovery** (#198): Writes a CRC32C-verified `.recovery`
  checkpoint sidecar on `Segment::flush` so reopen skips full-body segment
  scans and CRC-validates only the tail from the last indexed position; closed
  segments without a usable checkpoint recover via a fixed-size batch-header
  walk (`pread` on Unix) accepting compaction offset gaps, with full-scan
  fallback on any mismatch or corruption.

### Added

- **Reproducible benchmark harness vs Apache Kafka 4.0.2** (#200): Added
  `bench/` (`make bench`, `make bench-test`) and
  [`docs/benchmarks.md`](docs/benchmarks.md) comparing Jocko against pinned
  single-node KRaft Apache Kafka 4.0.2 under equal container limits using
  upstream `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh`.
- **Three-broker Kubernetes Helm chart** (#201): Added `charts/jocko/` for
  deploying a three-broker StatefulSet cluster (`OrderedReady`, headless
  Service for Raft peer discovery and per-pod advertised DNS, client bootstrap
  Service, per-pod PVCs, `/healthz`/`/readyz` probes, `PodDisruptionBudget`,
  `helm test` hook, JSON schema validation, and chart lint/render CI). Updated
  chart `appVersion` to `0.3.0`.
- **Windows support for `jocko-storage`** (#199): Implemented
  `disk_usage_percent` on Windows via `GetDiskFreeSpaceExW` (keeping Unix
  `statvfs` under `cfg(unix)` and returning `None` on other platforms), with
  unit tests and a `windows-latest` CI job for `jocko-storage`.

### Documentation

- **Published container image documentation** (#197): Documented pulling and
  running the multi-architecture GHCR image (`ghcr.io/travisjeffery/jocko`)
  for single-broker runs, 3-node Docker Compose overrides, and Go sidecar
  setups across `README.md`, [`docs/configuration.md`](docs/configuration.md),
  and [`docs/using-from-go.md`](docs/using-from-go.md), and updated pinned
  release examples to `v0.3.0`.

## [0.2.0] - 2026-12-11

First pre-1.0 release of the Rust rewrite of Jocko — a single-binary,
ZooKeeper-free Apache Kafka–compatible distributed commit log broker and CLI.

### Highlights

- **Single standalone binary & modular Rust workspace**: Rebuilt Jocko in Rust
  (Edition 2024, MSRV 1.88) across `jocko-storage`, `jocko-raft`,
  `jocko-security`, `jocko-coordinator`, `jocko-broker`, and the `jocko` CLI
  binary (`broker`, `topic`, `produce`, `consume`, `group`, `config`, `acl`,
  `cluster`) with no JVM, ZooKeeper, OpenSSL, or SASL runtime dependencies.
- **51 Apache Kafka wire-protocol APIs**: Advertised via `ApiVersions` (key `18`)
  covering produce/fetch, offsets, metadata, classic & KIP-848 consumer groups,
  transactions, topic/partition/config/quota/reassignment admin, SASL, ACLs,
  SCRAM credentials, and quorum/cluster introspection.
- **Durable commit log engine**: RecordBatch v2 (with v0/v1 upconversion),
  CRC32C verification, zero-decompression passthrough, all five Kafka
  compression codecs (`none`, `gzip`, `snappy`, `lz4`, `zstd`), sparse `.index`
  and `.timeindex` lookups, crash recovery, time/size/disk-percentage retention
  (`retention.ms`, `retention.bytes`, `retention.disk.percent`), and key-based
  log compaction (`cleanup.policy=compact` / `compact,delete`).
- **ZooKeeper-free clustering & replication**: Embedded OpenRaft controller
  with KIP-590 controller request forwarding, dynamic node join (`--join`),
  leader/follower log replication (`OffsetForLeaderEpoch` + `Fetch`), ISR
  tracking, `acks=0`/`1`/`all`, `min.insync.replicas`, preferred/automatic
  leader failover, and KIP-455 two-phase partition reassignment.
- **Consumer groups**: Classic protocol (`JoinGroup`/`SyncGroup`/`Heartbeat`/
  `LeaveGroup`, KIP-394 `MEMBER_ID_REQUIRED`, KIP-345 static membership fencing)
  and KIP-848 server-side cooperative rebalancing (`uniform` and `range`
  assignors), with Raft-persisted committed offsets.
- **Idempotent & transactional messaging (EOS)**: 5-batch sliding sequence
  window, epoch fencing, `InitProducerId`, `AddPartitionsToTxn`,
  `AddOffsetsToTxn`, `TxnOffsetCommit`, `EndTxn`, `WriteTxnMarkers`,
  `COMMIT`/`ABORT` control batches, `read_committed` LSO clamping, and
  `require_stable` offset fetches.
- **Security & governance**: TLS/mTLS (`rustls`), SASL `PLAIN`,
  `SCRAM-SHA-256`, and `SCRAM-SHA-512` (with dynamic Raft-replicated SCRAM
  credentials), `StandardAuthorizer`-compatible ACLs, and per-user/client-id
  producer/consumer byte-rate quotas.
- **Observability**: Built-in Prometheus `/metrics` endpoint, JSON `/healthz`
  and `/readyz` endpoints, and structured `text`/`json` logging.
- **Distribution**: Prebuilt release archives (`x86_64-unknown-linux-gnu`,
  `aarch64-unknown-linux-gnu`, `aarch64-apple-darwin`) with `SHA256SUMS` and
  multi-architecture container images (`linux/amd64`, `linux/arm64`) published
  to `ghcr.io/travisjeffery/jocko`.

### Verified Apache Kafka 4.0.2 Compatibility

Results below reflect the pinned `docker.io/apache/kafka:4.0.2` client image
and Apache Kafka 4.0.2 Ducktape test suite documented in
[`docs/compatibility.md`](docs/compatibility.md) (not an exhaustive Kafka
compatibility claim):

- **Apache Kafka 4.0.2 CLI & verifiable clients (`make kafka-cli-compat`)**:
  **18 passed, 0 failed, 1 skipped** (19 cases). `kafka-client-quotas.sh` is
  skipped because that script is absent from the pinned upstream image; client
  and user quotas are verified in a separate passing case via
  `kafka-configs.sh`.
- **Apache Kafka 4.0.2 Ducktape system tests (`make ducktape-compat`)**:
  **80 passed, 12 failed** across compression, consumer groups, log compaction,
  quotas, partition reassignment, replication, TLS/SASL/ACL security,
  transactions, and supplemental delete-records/single-listener ACL tests. All
  12 failures are the two-voter permanent broker-loss variants of
  `OffsetValidationTest.test_broker_failure`, where stopping one of two
  combined broker/Raft voters leaves the survivor without a quorum majority.
- **Opt-in three-voter broker-failure matrix (`make ducktape-three-voter`)**:
  **25 passed, 4 failed** across 2 full 12-case matrix runs (11/12 passed each;
  zero `SETUP INVALID`) plus 5 repeats of the KIP-848 clean-shutdown,
  no-autocommit case (3/5 passed). All 16 classic-protocol runs and all 12
  hard-loss (`SIGKILL`) runs (including all 4 KIP-848 `SIGKILL` runs) passed;
  all 4 failures were the same intermittent KIP-848 rebalance assertion under
  `SIGTERM`.
- **Client integration tests (`cargo test --workspace`)**: End-to-end coverage
  with `librdkafka` (`rdkafka 0.40`), `rskafka 0.6`, and direct wire-protocol
  replication/failover suites.

### Known Limitations (Pre-1.0)

Consistent with [`docs/compatibility.md`](docs/compatibility.md):

- **Coordinator snapshot durability**: Classic/KIP-848 consumer group snapshots
  and transaction coordinator state (`TransactionRecord`) are replicated via
  Raft and hydrated on controller startup/failover, but snapshot
  `raft.apply(...)` errors are ignored rather than surfaced to client RPCs, and
  if transaction marker delivery exhausts its retry budget the coordinator still
  completes the transaction. Do not rely on EOS atomicity across prolonged
  outages or quorum loss.
- **Intermittent KIP-848 rebalance defect**: Under `group.protocol=consumer`
  with clean broker shutdown (`SIGTERM`), Jocko's KIP-848 coordinator can assign
  a partition to a new member before the prior owner finishes revoking it while
  reporting the group as `Stable`, intermittently triggering an extra rebalance.
- **Quorum sizing for permanent node loss**: Because each broker participates
  in the embedded Raft controller quorum, a two-voter cluster loses majority if
  one node stops permanently; run at least three voters to survive permanent
  broker loss.
- **`ListPartitionReassignments` filtering**: Ignores request topic/partition
  filters and returns all ongoing reassignments.
- **`DescribeTopicPartitions` pagination**: Ignores `cursor` and
  `response_partition_limit`, returning all requested partitions in a single
  response with no `next_cursor`.
- **Out of scope / untested**: Single Kafka client listener per broker, local
  single-directory storage (no JBOD `AlterReplicaLogDirs` or KIP-405 Tiered
  Storage), no SASL GSSAPI/Kerberos or OAUTHBEARER, no Delegation Tokens, no
  KIP-932 Share Groups, and no mixed-version clusters or in-place downgrades.

### Upgrading from Legacy Go Jocko

This release replaces the legacy Go implementation with the Rust broker (from
PR #190, commit `68b707f`). Projects that previously imported Go packages from
`github.com/travisjeffery/jocko` (`jocko`, `commitlog`, `protocol`) can
temporarily pin the final Go commit **`15b2579`**
(`15b2579397035e5b41f87bb7a8828eff921a9d86`) while migrating to the Rust broker
and standard Go Kafka clients (see [`docs/using-from-go.md`](docs/using-from-go.md)):

```bash
go get github.com/travisjeffery/jocko@15b2579
```

[Unreleased]: https://github.com/travisjeffery/jocko/compare/v0.3.0...HEAD
[0.3.0]: https://github.com/travisjeffery/jocko/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/travisjeffery/jocko/compare/0.0.1...v0.2.0
