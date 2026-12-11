# Apache Kafka Feature & Protocol Compatibility Matrix

Jocko is a single-binary, ZooKeeper-free Kafka-compatible broker written in Rust. It speaks the standard Apache Kafka binary wire protocol so existing Kafka clients, admin tools, and CLIs work out of the box.

## Wire Protocol API Support (51 APIs)

Advertised via `ApiVersions` (API key `18`), matching [`crates/jocko-broker/src/protocol_versions.rs`](../crates/jocko-broker/src/protocol_versions.rs):

| API Key | Name | Versions | Notes |
|---:|---|---|---|
| `0` | `Produce` | `3–13` | `acks=0`, `acks=1`, `acks=-1`/`all`; ISR high-watermark wait; `min.insync.replicas`; RecordBatch v2 & legacy v0/v1 upconversion; idempotent & transactional batches |
| `1` | `Fetch` | `4–17` | Topic name and `topic_id` (v13+); Fetch Purgatory long-polling (`max_wait_ms`/`min_bytes`); `read_uncommitted` & `read_committed` (LSO + `aborted_transactions`); follower replication fetches; KIP-227 Incremental Fetch Sessions |
| `2` | `ListOffsets` | `1–9` | Earliest (`-2`), latest (`-1`), max-timestamp (`-3`), timestamp lookup via `.timeindex`, `read_committed` LSO clamping |
| `3` | `Metadata` | `0–12` | Broker discovery, controller ID, topic UUIDs, partition leaders/epochs/replicas/ISR/offline replicas, optional auto-topic creation, ACL filtering |
| `8` | `OffsetCommit` | `2–9` | Durable Raft-backed consumer group offset commits with leader epoch and metadata |
| `9` | `OffsetFetch` | `1–9` | Single-group and multi-group (v8+) offset fetches, `require_stable` transaction barrier |
| `10` | `FindCoordinator` | `0–6` | Group and transaction coordinator lookup (single key and batched v4+) |
| `11` | `JoinGroup` | `0–9` | Classic consumer group protocol, KIP-394 `MEMBER_ID_REQUIRED`, KIP-345 static `group_instance_id` fencing |
| `12` | `Heartbeat` | `0–4` | Session keepalive, generation validation, rebalance signaling |
| `13` | `LeaveGroup` | `0–5` | Single-member and batched v3+ leave |
| `14` | `SyncGroup` | `0–5` | Assignment distribution from group leader to followers |
| `15` | `DescribeGroups` | `0–5` | Group state, protocol type/name, member metadata & assignments |
| `16` | `ListGroups` | `0–5` | Cluster group enumeration with state and type filtering |
| `17` | `SaslHandshake` | `0–1` | Mechanism negotiation (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), bare (v0) & framed (v1) auth |
| `18` | `ApiVersions` | `0–4` | Negotiates supported API ranges; KIP-511 unsupported-version v0 fallback |
| `19` | `CreateTopics` | `2–7` | Partition count, replication factor, custom assignments, per-topic configs, `validate_only`, rack-aware placement |
| `20` | `DeleteTopics` | `1–6` | Deletion by topic name or UUID, local log cleanup |
| `21` | `DeleteRecords` | `0–2` | Advances partition log start offset and purges eligible closed segments |
| `22` | `InitProducerId` | `0–5` | Monotonic Raft-allocated producer IDs, transactional ID registration, KIP-360 epoch bump & fencing |
| `23` | `OffsetForLeaderEpoch` | `2–4` | Leader-epoch history lookup for follower truncation and consumer divergence checks |
| `24` | `AddPartitionsToTxn` | `0–5` | Registers topic-partitions in active transactions (v0–3 and v4+ batched) |
| `25` | `AddOffsetsToTxn` | `0–4` | Registers consumer group offset commits in a consume-transform-produce transaction |
| `26` | `EndTxn` | `0–4` | Two-phase commit/abort: writes `COMMIT`/`ABORT` control batches, finalizes/discards staged group offsets |
| `27` | `WriteTxnMarkers` | `1` | Appends transactional `COMMIT`/`ABORT` control batches directly to partition logs |
| `28` | `TxnOffsetCommit` | `0–4` | Stages consumer offsets atomically with an active transaction |
| `29` | `DescribeAcls` | `1–3` | Filter-based ACL listing (`Literal`, `Prefixed`, `Match`, `Any`) |
| `30` | `CreateAcls` | `1–3` | Creates Raft-replicated ACL bindings |
| `31` | `DeleteAcls` | `1–3` | Filter-based ACL removal |
| `32` | `DescribeConfigs` | `1–4` | Topic and broker configuration inspection |
| `33` | `AlterConfigs` | `0–2` | Full replacement of topic/broker dynamic configs with `validate_only` |
| `34` | `DescribeLogDirs` | `1–4` | Reports on-disk segment byte usage per partition replica |
| `36` | `SaslAuthenticate` | `0–2` | Framed SASL authentication exchanges (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`) |
| `37` | `CreatePartitions` | `0–3` | Online partition expansion with automatic replica placement and Raft replication |
| `42` | `DeleteGroups` | `0–2` | Removes inactive consumer groups and their committed offsets |
| `43` | `ElectLeaders` | `0–2` | Preferred and unclean partition leader election |
| `44` | `IncrementalAlterConfigs` | `0–1` | `SET`, `DELETE`, `APPEND`, `SUBTRACT` dynamic config updates |
| `45` | `AlterPartitionReassignments` | `0–1` | Online partition replica reassignment (applied immediately; cancelling returns `NO_REASSIGNMENT_IN_PROGRESS` because no reassignment is left pending) |
| `46` | `ListPartitionReassignments` | `0` | Inspects active partition reassignments |
| `47` | `OffsetDelete` | `0` | Deletes committed offsets for specific topic-partitions of a group |
| `48` | `DescribeClientQuotas` | `0–1` | Queries per-user and per-client-id throughput quotas |
| `49` | `AlterClientQuotas` | `0–1` | Creates/updates/removes producer and consumer byte-rate quotas |
| `50` | `DescribeUserScramCredentials` | `0` | Lists dynamic SCRAM credentials (mechanism & iterations) |
| `51` | `AlterUserScramCredentials` | `0` | Upserts/deletes `SCRAM-SHA-256` and `SCRAM-SHA-512` credentials via Raft |
| `55` | `DescribeQuorum` | `0–2` | Reports embedded Raft controller leader, epoch/term, voters, and observers |
| `60` | `DescribeCluster` | `0–1` | Reports cluster ID, controller ID, and live brokers |
| `61` | `DescribeProducers` | `0` | Inspects active idempotent/transactional producer states on a partition |
| `65` | `DescribeTransactions` | `0` | Inspects active transaction state, producer ID/epoch, and enrolled partitions |
| `66` | `ListTransactions` | `0–1` | Lists transactions with state and producer ID filters |
| `68` | `ConsumerGroupHeartbeat` | `0–1` | KIP-848 next-gen consumer group protocol with server-side `uniform` and `range` assignors and cooperative reconciliation |
| `69` | `ConsumerGroupDescribe` | `0–1` | Introspects KIP-848 consumer group epochs, members, and target/current assignments |
| `75` | `DescribeTopicPartitions` | `0` | Topic-partition metadata listing (returns all requested partitions in one response; `cursor` and `response_partition_limit` are ignored) |

## Feature Parity Overview

### Storage & Commit Log (`jocko-storage`)
- **Wire format**: Kafka RecordBatch v2 (`magic = 2`), CRC32C checksum verification, legacy MessageSet v0/v1 automatic upconversion.
- **Fast path**: Zero-decompression append when topic uses `compression.type=producer` and `message.timestamp.type=CreateTime` (patches base offset and partition leader epoch, which sit outside the CRC32C-covered region; `LogAppendTime` topics also rewrite timestamps and recompute CRC32C).
- **Compression codecs**: `none`/`uncompressed`, `gzip`, `snappy`, `lz4`, `zstd` (producer passthrough or broker-side recompression).
- **Timestamps**: `CreateTime` and `LogAppendTime`, sparse `.index` (offset → position) and `.timeindex` (timestamp → offset) with binary search.
- **Durability & recovery**: Crash recovery truncating partial trailing batches, and a per-partition `producer-state.json` snapshot persisting producer sequence/epoch state, aborted-transaction index, and leader-epoch history.
- **Retention**: Time-based (`retention.ms`), size-based (`retention.bytes`), and Jocko's smart disk-utilization retention (`retention.disk.percent`, pruning oldest closed segments when filesystem usage exceeds the configured threshold).
- **Log compaction**: `cleanup.policy=compact` and `cleanup.policy=compact,delete`, retaining the latest value per key, honoring `min.compaction.lag.ms`, and expiring null-value tombstones after `delete.retention.ms`.

### Clustering, Consensus & Replication (`jocko-raft`, `jocko-broker`)
- **Zero ZooKeeper**: Embedded Raft controller (`openraft`) replicating broker registrations, topics, partitions, leaders, epochs, ISR, configs, ACLs, SCRAM credentials, quotas, producer ID allocation, and committed consumer offsets. Transaction coordinator state is held in memory (see Known Differences).
- **Controller request forwarding**: KIP-590 style forwarding of metadata mutations from follower brokers to the active Raft controller leader.
- **Dynamic membership**: New brokers join an existing cluster via `--join <peer-raft-addr>` (added as Raft learner then promoted to voter).
- **Data replication**: Followers replicate partition logs from leaders using Kafka `OffsetForLeaderEpoch` (truncation on divergence) and `Fetch` requests; leaders track follower progress, advance high watermark, expand/shrink ISR (`replica.lag.time.max.ms`), enforce `min.insync.replicas` for `acks=all`, and automatically elect new leaders on broker failure.

### Consumer Groups (`jocko-coordinator`)
- **Classic protocol**: Full `JoinGroup` / `SyncGroup` / `Heartbeat` / `LeaveGroup` state machine, KIP-394 `MEMBER_ID_REQUIRED`, KIP-345 static membership (`group_instance_id`) fencing, initial rebalance delay, and session timeout expiry.
- **KIP-848 protocol**: `ConsumerGroupHeartbeat` and `ConsumerGroupDescribe` with server-side `uniform` and `range` assignors and cooperative partition revocation/reconciliation.
- **Durable offsets**: Committed offsets are persisted in Raft metadata and survive full broker restarts.

### Idempotent & Transactional Messaging (`jocko-coordinator`, `jocko-storage`)
- **Idempotence**: 5-batch sliding sequence window per producer ID detecting duplicates (`OutOfOrderSequenceNumber` / duplicate ack) and fencing stale producer epochs (`ProducerFenced`).
- **Transactions (EOS)**: `InitProducerId`, `AddPartitionsToTxn`, `AddOffsetsToTxn`, `TxnOffsetCommit`, `EndTxn`, `WriteTxnMarkers`, `COMMIT`/`ABORT` control batches, `read_committed` LSO clamping & `aborted_transactions` response lists, `require_stable` offset fetches, and automatic abort on transaction timeout.

### Security & Governance (`jocko-security`)
- **Transport security**: `PLAINTEXT`, `SSL` (TLS 1.2/1.3 via `rustls` + `ring`, optional/required mTLS with X.509 CN principal extraction), `SASL_PLAINTEXT`, `SASL_SSL`.
- **Authentication**: SASL `PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512` (RFC 5802 / RFC 7677) with constant-time verification and dynamic Raft-replicated SCRAM credentials (`DescribeUserScramCredentials` / `AlterUserScramCredentials`).
- **Authorization**: Kafka `StandardAuthorizer`-compatible ACL evaluation (`Literal` and `Prefixed` patterns, explicit `Deny` overrides `Allow`, super-user bypass, implied `Describe`/`DescribeConfigs`, `allow_everyone_if_no_acl_found`).
- **Quotas**: Per-user and per-client-id `producer_byte_rate` and `consumer_byte_rate` token-window throttling (`throttle_time_ms`).

### Observability & Operations
- **Metrics**: Prometheus `/metrics` endpoint (`jocko_requests_total`, `jocko_request_duration_seconds`, produce/fetch byte & record counters, connections, topics, partitions, URPs, consumer groups, active transactions, Raft term & leadership).
- **Health**: JSON `/healthz` and `/readyz` endpoints.
- **Logging**: Structured `tracing` output (`text` or `json`).
- **Single-binary CLI**: `jocko broker`, `topic`, `produce`, `consume`, `group`, `config`, `acl`, `cluster`.

## Verified Kafka Client Compatibility

Automated integration tests in [`crates/jocko-broker/tests/`](../crates/jocko-broker/tests/) verify live end-to-end behavior against:
- **`librdkafka` (`rdkafka 0.40`)**: AdminClient topic creation/deletion, idempotent Zstd producer, classic consumer group rebalance & sync offset commits, broker restart offset resumption, transactional EOS commit & abort with `isolation.level=read_committed`, `SASL_PLAINTEXT` (`PLAIN`), and `SASL_SSL` (`SCRAM-SHA-256` with server certificate verification).
- **`rskafka 0.6`**: Topic creation, all 5 compression codecs (`none`, `gzip`, `snappy`, `lz4`, `zstd`), `ListOffsets`, and `Fetch`.
- **Direct Kafka wire-protocol test suite**: All major protocol flows, Fetch Purgatory, KIP-227 Incremental Fetch Sessions, TLS listener, ACL enforcement, dynamic SCRAM admin, quotas, quorum/cluster introspection, and 3-broker Raft replication + leader failover.

## Known Differences & Non-Goals

To keep Jocko simple to operate as a single binary, the following Apache Kafka features are intentionally out of scope or differ:

| Area | Status / Difference |
|---|---|
| **Metadata Raft transport** | Jocko runs an embedded `openraft` consensus cluster over its own Raft RPC port (`--raft-addr`) rather than Kafka's KRaft `__cluster_metadata` snapshot wire protocol; Kafka clients still inspect quorum state via `DescribeQuorum` and `DescribeCluster`. |
| **SASL GSSAPI (Kerberos) & OAUTHBEARER** | Not implemented (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, and mTLS are supported). |
| **Delegation Tokens** | Not implemented. |
| **Share Groups (KIP-932 / Queues for Kafka)** | Not implemented. |
| **Tiered Storage (KIP-405)** | Not implemented; storage is local disk with segment retention and `retention.disk.percent`. |
| **JBOD multi-log-dir movement** | Single `--data-dir` per broker (`AlterReplicaLogDirs` not implemented). |
| **Kafka Connect / MirrorMaker / Streams runtime** | External client frameworks can connect to Jocko over the Kafka protocol, but Jocko does not embed Connect or Streams worker runtimes. |
| **Transaction coordinator durability** | Transaction coordinator state (transactional ID → producer ID/epoch, ongoing transaction partitions, staged `TxnOffsetCommit` offsets) lives in memory on the coordinator broker and is not replicated through Raft. A coordinator restart or controller failover loses in-flight transactions; clients recover by calling `InitProducerId` again. Already-written `COMMIT`/`ABORT` markers, partition data, and committed offsets are durable. |
| **Partition reassignment** | `AlterPartitionReassignments` applies the new replica set immediately rather than staging `adding`/`removing` replicas, so there is nothing to cancel and `ListPartitionReassignments` normally reports no ongoing reassignments. |
| **`DescribeTopicPartitions` pagination** | `cursor` and `response_partition_limit` are ignored; all requested partitions are returned in a single response with no `next_cursor`. |
| **Multi-listener / separate advertised listener maps** | Single Kafka client listener per broker (configured via `--broker-addr`, `--advertised-addr`, and `--security-protocol`). |
