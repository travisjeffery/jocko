# Apache Kafka Feature & Protocol Compatibility Matrix

Jocko is a single-binary, ZooKeeper-free broker written in Rust. The API table describes its Kafka wire handlers; the [CLI](#apache-kafka-402-command-line-tools) and [Ducktape](#apache-kafka-ducktape-system-tests) results below describe what was actually tested.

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
| `45` | `AlterPartitionReassignments` | `0–1` | KIP-455 two-phase online partition replica reassignment (completes immediately if all target replicas are already in ISR, otherwise tracks `adding_replicas`/`removing_replicas` until ISR catch-up) and cancellation of in-progress reassignments |
| `46` | `ListPartitionReassignments` | `0` | Lists ongoing partition reassignments (returns all active reassignments; topic/partition filters are ignored) |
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
- **Zero ZooKeeper**: Embedded Raft controller (`openraft`) replicating broker registrations, topics, partitions, leaders, epochs, ISR, configs, ACLs, SCRAM credentials, quotas, producer ID allocation, committed consumer offsets, classic/KIP-848 consumer group snapshots, and transaction coordinator state (best-effort snapshot writes; see Known Differences and Durability limit below).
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
- **Transport security**: `PLAINTEXT`, `SSL` (TLS 1.2/1.3 via `rustls` + `ring`, optional/required mTLS with X.509 subject DN principals), `SASL_PLAINTEXT`, `SASL_SSL`.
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

### Apache Kafka 4.0.2 command-line tools

Run `make kafka-cli-compat` with Python 3.10+ and Docker Compose v2. The
suite creates three Jocko brokers on a private network, waits for all three to
report the same controller, runs the Java tools, then removes its containers
and data. To capture the individual results, add
`CLI_ARGS="--report-json /tmp/kafka-cli-results.json"`. A failed assertion
makes the target (and the PR check) fail.

Observed: **18 passed, 0 failed, 1 skipped** (19 cases across the tools below).
“Consumer” in the result column means KIP-848 (`group.protocol=consumer`).

Official client image (multi-platform index):
`docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f`.

| Tool (in `/opt/kafka/bin`) | Result | Observed outcome |
|---|---|---|
| kafka-topics.sh | PASS | Created 3 partitions at RF 3, described leaders/ISR/config, expanded to 6, deleted. |
| kafka-configs.sh | PASS | Added and removed topic overrides; read broker 1's configuration. |
| kafka-consumer-groups.sh | PASS classic; PASS consumer | Observed committed offsets and zero lag, verified a live member's 3-partition assignment, reset and deleted offsets and groups. |
| kafka-acls.sh | PASS | Added, listed and removed literal and prefixed ACLs. |
| kafka-delete-records.sh | PASS | Low watermark advanced to 10; earliest offset 10; consumed offsets 10–19. |
| kafka-leader-election.sh | PASS | Preferred election after replica reorder; verified broker 2 led the partition. |
| kafka-reassign-partitions.sh | PASS | Expanded RF 2→3; verified replica order and full ISR on both partitions. |
| kafka-log-dirs.sh | PASS | All three brokers returned log directories; found the expected partitions and nonzero bytes. |
| kafka-metadata-quorum.sh | PASS | Status and replication output identified one leader and two followers. |
| kafka-transactions.sh | PASS | Listed/described a transaction, queried producer state on leader and follower, searched for hanging transactions, consumed 60 committed records. |
| kafka-client-quotas.sh | SKIP | No such executable in the pinned image. The separate quota test **passed** using the official `kafka-configs.sh` client/user quota commands. |
| kafka-verifiable-producer.sh | PASS | 150 distinct values acknowledged with `acks=all` across all three partitions. |
| kafka-verifiable-consumer.sh | PASS classic; PASS consumer | Each group consumed exactly those 150 values and committed offsets. |
| kafka-producer-perf-test.sh | PASS | 1,000 LZ4 records acknowledged. |
| kafka-consumer-perf-test.sh | PASS classic; PASS consumer | Each group consumed 1,000 records. These are correctness checks, not throughput benchmarks; see [benchmarks.md](benchmarks.md) for the benchmark harness. |

### Apache Kafka Ducktape system tests

Run `make ducktape-compat` (manual; not a push check). The driver and SSH workers
run only inside Compose, without privileged containers, host mounts or published
ports. The harness uses Ducktape 0.12.0 and the test code from Apache Kafka
[4.0.2 at 5d0fe56](https://github.com/apache/kafka/tree/5d0fe56677f97d9525843963f1ffe329d2b69433/tests/kafkatest).
The client binaries come from the same image as the CLI tests. JockoService
starts the Rust broker with an embedded controller rather than starting JVM
brokers or separate KRaft controllers. It maps the tests' broker property
overrides to TOML, checks `/readyz`, and samples `/metrics` instead of broker
JMX. The quota cases retain their client-side measurements and assertions.

For a single suite: `make ducktape-compat DUCKTAPE_ARGS="--suite replication --report-json /tmp/replication.json"`.
The runner also accepts an upstream `--spec` and a JSON `--parameters` object.
The runner selects upstream scenarios rather than every permutation: plaintext
and SASL_SSL replication; client and broker bounces with Kafka's original
transaction protocol (`use_transactions_v2=False`); and RF 3 reassignment
from offset zero. No result is claimed for other permutations.

**Two-broker failure:** `OffsetValidationTest.test_broker_failure` stops one of
two brokers. Kafka's test has an independent controller; here those brokers
are also the two Raft voters. The survivor lacks a majority. The resulting
consumption timeouts are failures for this topology; adding a third broker in
the adapter would change the test. They are distinct from the three-broker
replication tests and from restarting a broker in a rolling bounce.

The opt-in [three-voter target](#three-voter-broker-failure-opt-in) runs the
same 12 cases with a third broker as a separately reported topology; it does
not change these results.

No upstream `delete_records_test.py` exists in this source tree; the runner
includes a supplemental low-watermark test. Upstream `authorizer_test.py`
requires separate SSL/SASL listeners and GSSAPI; the single-listener ACL tests
are supplemental, not passes for that upstream method.

**Durability limit:** passing the transaction bounce cases does not establish
exactly-once behavior during prolonged outages. If marker delivery exhausts its
retry budget, the coordinator can still complete the transaction; failed Raft
snapshot writes are not consistently reported back to clients. Do not rely on
these tests as evidence that committed offsets and markers are atomic in that
failure mode.

Excluded: multi-listener rolling security upgrades, KRaft snapshot internals,
Kerberos/GSSAPI and OAUTHBEARER, delegation tokens, JBOD, tiered storage,
share groups, and JMX-only tests.

**Observed Ducktape results (Kafka 4.0.2): 80 passed, 12 failed.** All 12
failures are variants of the two-voter permanent broker loss case: 11 timed
out waiting for consumption and one KIP-848/autocommit consumer timed out
during shutdown. The full method hit the 30-minute harness limit; the final
two variants were run individually. The target still exits nonzero on failures.

The table records the last completed result per selected case during this change. The quorum and coordinator fields name upstream test parameters, not separate Jocko implementations. This is not an exhaustive Kafka compatibility claim.

| Suite | Passed | Failed | Scope |
|---|---:|---:|---|
| `compression_test` | 1 | 0 | upstream |
| `consumer_test` | 54 | 12 | upstream |
| `delete_records_test` | 1 | 0 | supplemental |
| `log_compaction_test` | 1 | 0 | upstream |
| `quota_test` | 7 | 0 | upstream |
| `reassign_partitions_test` | 3 | 0 | upstream |
| `replication_test` | 5 | 0 | upstream |
| `security_test` | 2 | 0 | upstream |
| `single_listener_security_test` | 2 | 0 | supplemental |
| `transactions_test` | 4 | 0 | upstream |

<details>
<summary>Individual Ducktape methods and parameters</summary>


**compression_test**

| Method | Parameters | Result |
|---|---|---|
| `test_compressed_topic` | `compression_types=snappy,gzip,lz4,zstd,none; metadata_quorum=isolated` | PASS |

**consumer_test**

| Method | Parameters | Result |
|---|---|---|
| `test_broker_failure` | `clean_shutdown=no; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=no` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=no; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=no; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=no; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=no` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=no; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=no; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=yes; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=no` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=yes; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=yes; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=yes; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=no` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=yes; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | FAIL — timed out waiting for consumption |
| `test_broker_failure` | `clean_shutdown=yes; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | FAIL — consumer process did not stop before the deadline |
| `test_broker_rolling_bounce` | `metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_broker_rolling_bounce` | `metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_broker_rolling_bounce` | `metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_consumer_bounce` | `clean_shutdown=yes; bounce_mode=all; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_consumer_bounce` | `clean_shutdown=yes; bounce_mode=all; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_consumer_bounce` | `clean_shutdown=yes; bounce_mode=all; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_consumer_bounce` | `clean_shutdown=yes; bounce_mode=rolling; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_consumer_bounce` | `clean_shutdown=yes; bounce_mode=rolling; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_consumer_bounce` | `clean_shutdown=yes; bounce_mode=rolling; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_consumer_failure` | `clean_shutdown=yes; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_consumer_failure` | `clean_shutdown=yes; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_consumer_failure` | `clean_shutdown=yes; enable_autocommit=no; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_consumer_failure` | `clean_shutdown=yes; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_consumer_failure` | `clean_shutdown=yes; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_consumer_failure` | `clean_shutdown=yes; enable_autocommit=yes; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=1; fencing_stage=all; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=1; fencing_stage=all; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=1; fencing_stage=all; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=1; fencing_stage=stable; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=1; fencing_stage=stable; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=1; fencing_stage=stable; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=2; fencing_stage=all; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=2; fencing_stage=all; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=2; fencing_stage=all; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=2; fencing_stage=stable; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=2; fencing_stage=stable; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_fencing_static_consumer` | `num_conflict_consumers=2; fencing_stage=stable; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_group_consumption` | `metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_group_consumption` | `metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_group_consumption` | `metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_static_consumer_bounce_with_eager_assignment` | `clean_shutdown=yes; static_membership=no; bounce_mode=all; num_bounces=5; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_static_consumer_bounce_with_eager_assignment` | `clean_shutdown=yes; static_membership=no; bounce_mode=all; num_bounces=5; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_static_consumer_bounce_with_eager_assignment` | `clean_shutdown=yes; static_membership=no; bounce_mode=rolling; num_bounces=5; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_static_consumer_bounce_with_eager_assignment` | `clean_shutdown=yes; static_membership=no; bounce_mode=rolling; num_bounces=5; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_static_consumer_bounce_with_eager_assignment` | `clean_shutdown=yes; static_membership=yes; bounce_mode=all; num_bounces=5; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_static_consumer_bounce_with_eager_assignment` | `clean_shutdown=yes; static_membership=yes; bounce_mode=all; num_bounces=5; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_static_consumer_bounce_with_eager_assignment` | `clean_shutdown=yes; static_membership=yes; bounce_mode=rolling; num_bounces=5; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_static_consumer_bounce_with_eager_assignment` | `clean_shutdown=yes; static_membership=yes; bounce_mode=rolling; num_bounces=5; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_static_consumer_persisted_after_rejoin` | `bounce_mode=all; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_static_consumer_persisted_after_rejoin` | `bounce_mode=all; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_static_consumer_persisted_after_rejoin` | `bounce_mode=all; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_static_consumer_persisted_after_rejoin` | `bounce_mode=rolling; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_static_consumer_persisted_after_rejoin` | `bounce_mode=rolling; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_static_consumer_persisted_after_rejoin` | `bounce_mode=rolling; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_valid_assignment` | `assignment_strategy=CooperativeStickyAssignor; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_valid_assignment` | `assignment_strategy=CooperativeStickyAssignor; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_valid_assignment` | `assignment_strategy=RangeAssignor; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_valid_assignment` | `assignment_strategy=RangeAssignor; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_valid_assignment` | `assignment_strategy=RoundRobinAssignor; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_valid_assignment` | `assignment_strategy=RoundRobinAssignor; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_valid_assignment` | `assignment_strategy=StickyAssignor; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_valid_assignment` | `assignment_strategy=StickyAssignor; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=classic` | PASS |
| `test_valid_assignment` | `metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer; group_remote_assignor=range` | PASS |
| `test_valid_assignment` | `metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer; group_remote_assignor=uniform` | PASS |

**delete_records_test**

| Method | Parameters | Result |
|---|---|---|
| `test_low_watermark` | `default` | PASS |

**log_compaction_test**

| Method | Parameters | Result |
|---|---|---|
| `test_log_compaction` | `metadata_quorum=isolated` | PASS |

**quota_test**

| Method | Parameters | Result |
|---|---|---|
| `test_quota` | `quota_type=(user, client-id); override_quota=no; metadata_quorum=isolated` | PASS |
| `test_quota` | `quota_type=(user, client-id); override_quota=yes; metadata_quorum=isolated` | PASS |
| `test_quota` | `quota_type=client-id; consumer_num=2; metadata_quorum=isolated` | PASS |
| `test_quota` | `quota_type=client-id; override_quota=no; metadata_quorum=isolated` | PASS |
| `test_quota` | `quota_type=client-id; override_quota=yes; metadata_quorum=isolated` | PASS |
| `test_quota` | `quota_type=user; override_quota=no; metadata_quorum=isolated` | PASS |
| `test_quota` | `quota_type=user; override_quota=yes; metadata_quorum=isolated` | PASS |

**reassign_partitions_test**

| Method | Parameters | Result |
|---|---|---|
| `test_reassign_partitions` | `bounce_brokers=no; reassign_from_offset_zero=yes; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_reassign_partitions` | `bounce_brokers=no; reassign_from_offset_zero=yes; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |
| `test_reassign_partitions` | `bounce_brokers=yes; reassign_from_offset_zero=yes; metadata_quorum=isolated; use_new_coordinator=no` | PASS |

**replication_test**

| Method | Parameters | Result |
|---|---|---|
| `test_replication_with_broker_failure` | `failure_mode=clean_bounce; security_protocol=PLAINTEXT; broker_type=leader; enable_idempotence=yes; metadata_quorum=isolated` | PASS |
| `test_replication_with_broker_failure` | `failure_mode=clean_shutdown; security_protocol=PLAINTEXT; broker_type=leader; enable_idempotence=yes; metadata_quorum=isolated` | PASS |
| `test_replication_with_broker_failure` | `failure_mode=hard_bounce; security_protocol=PLAINTEXT; broker_type=leader; enable_idempotence=yes; metadata_quorum=isolated` | PASS |
| `test_replication_with_broker_failure` | `failure_mode=hard_bounce; security_protocol=SASL_SSL; broker_type=leader; client_sasl_mechanism=PLAIN; interbroker_sasl_mechanism=PLAIN; metadata_quorum=isolated` | PASS |
| `test_replication_with_broker_failure` | `failure_mode=hard_shutdown; security_protocol=PLAINTEXT; broker_type=leader; enable_idempotence=yes; metadata_quorum=isolated` | PASS |

**security_test**

| Method | Parameters | Result |
|---|---|---|
| `test_client_ssl_endpoint_validation_failure` | `security_protocol=SSL; interbroker_security_protocol=PLAINTEXT; metadata_quorum=isolated; use_new_coordinator=no` | PASS |
| `test_client_ssl_endpoint_validation_failure` | `security_protocol=SSL; interbroker_security_protocol=PLAINTEXT; metadata_quorum=isolated; use_new_coordinator=yes; group_protocol=consumer` | PASS |

**single_listener_security_test**

| Method | Parameters | Result |
|---|---|---|
| `test_single_listener_acl_enforcement` | `security_protocol=SASL_PLAINTEXT; sasl_mechanism=PLAIN; metadata_quorum=combined` | PASS |
| `test_single_listener_acl_enforcement` | `security_protocol=SASL_SSL; sasl_mechanism=SCRAM-SHA-256; metadata_quorum=combined` | PASS |

**transactions_test**

| Method | Parameters | Result |
|---|---|---|
| `test_transactions` | `failure_mode=clean_bounce; bounce_target=brokers; check_order=yes; use_group_metadata=yes; metadata_quorum=combined; use_new_coordinator=no; use_transactions_v2=no` | PASS |
| `test_transactions` | `failure_mode=clean_bounce; bounce_target=clients; check_order=yes; use_group_metadata=yes; metadata_quorum=combined; use_new_coordinator=no; use_transactions_v2=no` | PASS |
| `test_transactions` | `failure_mode=hard_bounce; bounce_target=brokers; check_order=no; use_group_metadata=yes; metadata_quorum=combined; use_new_coordinator=yes; group_protocol=consumer; use_transactions_v2=no` | PASS |
| `test_transactions` | `failure_mode=hard_bounce; bounce_target=clients; check_order=no; use_group_metadata=yes; metadata_quorum=combined; use_new_coordinator=yes; group_protocol=consumer; use_transactions_v2=no` | PASS |

</details>

#### Three-voter broker failure (opt-in)

`make ducktape-three-voter` runs the same 12 upstream `test_broker_failure`
cases on three brokers instead of two, so losing one broker leaves a Raft
majority. It is a separate target, not part of `make ducktape-compat`, and its
results are not included in the totals above.

[`three_voter.py`](../compat/ducktape/jocko_ducktape/three_voter.py) changes
only the topology:

- three Jocko nodes, each a broker and a Raft voter, instead of two;
- the test topic keeps one partition with replication factor 2, assigned to
  brokers 1 and 2, so the broker the test stops (`kafka.nodes[0]`, broker 1)
  holds a replica, as both brokers do in the original.

The test method, workload, message counts, timeouts and assertions are
upstream's. Each case stops broker 1 for good, with the upstream signal:
`SIGKILL` when `clean_shutdown` is false and `SIGTERM` when it is true. Jocko
handles `SIGTERM` with a controlled shutdown that tries to move the partition
leadership it holds to another in-sync replica before exiting, so the clean
cases are not hard kills.
The old/new coordinator parameter is a Kafka broker setting with no Jocko
equivalent (Jocko has one group coordinator); those rows differ only in the
client's group protocol.

Immediately before the signal, a probe runs the official
`kafka-metadata-quorum.sh`, `kafka-topics.sh` and `kafka-consumer-groups.sh`
and reads `/readyz` on each broker. Unless the quorum has exactly voters 1, 2
and 3 and no observers, every broker reports three live brokers, and the
partition has two replicas that are both in the ISR, including broker 1, the
probe does not send the signal and reports SETUP INVALID, which is not a broker
result. These checks delay the signal by 2–3 seconds. After the signal, the
probe records when the broker process exits, `/readyz` changes on every broker
(polled every 0.5 seconds), the same tool output about every 5 seconds, and the
consumer counters the test asserts on. The report adds the verifiable
consumers' partition callbacks. Each case starts on newly created containers,
each limited to 2 CPUs, 2 GiB of memory and 2,048 processes (the Ducktape
driver gets 4 CPUs and 4 GiB).

To reproduce:

```sh
make ducktape-three-voter DUCKTAPE_ARGS="--evidence-dir /tmp/three-voter"
```

The runner prints the per-case table and writes it to the evidence directory as
`three_voter_matrix.md` and `three_voter_matrix.json`, next to each case's
Ducktape results. To run one case, use `python3 compat/ducktape/run.py
--topology three_voter --resource-limits --spec <spec> --parameters '<json>'`.
`make ducktape-harness-test` runs the unit tests for the case selection and
evidence parsing; it needs no containers.

**Observed (Kafka 4.0.2): each of two full matrix runs had 11 passes and 1
failure, and no case was SETUP INVALID.** All 16 classic-protocol runs and all
4 KIP-848 runs with `SIGKILL` passed. Each run's failure was a different
KIP-848 case with `SIGTERM`, so the clean-shutdown, no-autocommit, KIP-848 case
was run five more times on new clusters: 3 passed and 2 failed.

| Signal | Autocommit | Coordinator / group protocol | Run 1 | Run 2 | Two brokers (above) |
|---|---|---|---|---|---|
| `SIGKILL` | no | old / classic | PASS | PASS | FAIL |
| `SIGKILL` | no | new / classic | PASS | PASS | FAIL |
| `SIGKILL` | no | new / consumer | PASS | PASS | FAIL |
| `SIGKILL` | yes | old / classic | PASS | PASS | FAIL |
| `SIGKILL` | yes | new / classic | PASS | PASS | FAIL |
| `SIGKILL` | yes | new / consumer | PASS | PASS | FAIL |
| `SIGTERM` | no | old / classic | PASS | PASS | FAIL |
| `SIGTERM` | no | new / classic | PASS | PASS | FAIL |
| `SIGTERM` | no | new / consumer | FAIL — rebalance | PASS | FAIL |
| `SIGTERM` | yes | old / classic | PASS | PASS | FAIL |
| `SIGTERM` | yes | new / classic | PASS | PASS | FAIL |
| `SIGTERM` | yes | new / consumer | PASS | FAIL — rebalance | FAIL |

In all 29 runs, the probe found voters 1, 2 and 3 with no observers before the
signal, broker 1 as controller, partition leader and group coordinator, and
ISR 1, 2. Broker 1 was never restarted. Afterwards broker 2 led the partition
with ISR 2, broker 2 or 3 was controller and group coordinator, and the voter
set still listed broker 1, with two of its three voters running.

- **`SIGKILL`:** the survivors elected a new controller about 1.6 seconds after
  the signal and removed broker 1 from the live set after its 6-second session
  timeout. The consumers received the 1,000 new records the test waits for in
  5.7–12.9 seconds.
- **`SIGTERM`:** broker 1 logged a graceful shutdown and exited within 0.4
  seconds, the survivors reported two live brokers within 0.6 seconds and a new
  controller 1.6–2.1 seconds after the signal, and the consumers received the
  1,000 new records in 1.7–3.1 seconds.

The upstream limit for those records is 35 seconds. Every run that reached the
final assertions passed them: position equal to records consumed and, without
autocommit, last committed offset equal to position.

**KIP-848 failures:** all four failures (two in the full runs, two in the
repeats) are the same upstream assertion, "Broker failure should not cause a
rebalance". Losing the broker does not cause them. With one partition and three
members, Jocko's KIP-848 coordinator gives the partition to the first member to
join and sometimes moves it to another member once the rest have joined. In the
four failures, the new owner was given the partition about 5 seconds before the
previous owner finished revoking it. In the three failures where the probe
captured `kafka-consumer-groups.sh --describe --members --verbose` (run 1
predates it), that output already showed the new owner holding the partition
and the group as Stable during this time. Kafka's coordinator does not give a
partition to a member while another member still owns it, and reports the group
as reconciling until every member has caught up. The test waits for a Stable
group with a valid assignment, then sends the signal. When the signal arrives
before the move completes, the late assignment callback raises the rebalance
count. In five passing runs the same move finished about 5 seconds after the
group formed, before the signal. In one passing repeat it came after the signal
but did not raise the counter, which is the highest number of assignment
callbacks any one consumer has received. This is a Jocko KIP-848 coordinator
defect, not a quorum or failover result.

**Compared with two brokers:** with two voters, all 12 cases fail. Eleven time
out waiting for consumption and one consumer does not stop in time, because
the surviving broker has no Raft majority. With three voters, those same
assertions passed in every run that reached them. The only failure was the
KIP-848 rebalance assertion described above. The two-broker results stand as
recorded; the three-voter results are consistent with their timeouts coming
from the lost metadata majority.

<details>
<summary>Run 2, per case</summary>

Process exit is the time from the signal until the broker process was gone.
Consumed at signal is how many records the consumers had consumed when the
signal was sent. Partition moves are assignment callbacks for the partition
after the signal, before the consumers were stopped. Rebalances is the
upstream counter before the signal and after the consumption wait. "Not
reached" means the test stopped at an earlier assertion.

| Signal | Autocommit | Coordinator / protocol | Result | Time (s) | Voters | Controller | Leader / ISR | Group coordinator | Process exit (s) | Consumed at signal | Partition moves (s) | Rebalances | 1,000 consumed (s) | stop_all (s) | Position = consumed (= last commit) |
|---|---|---|---|---:|---|---|---|---|---:|---:|---|---|---:|---:|---|
| `SIGKILL` | no | old / classic | PASS | 26.4 | 1,2,3 | 1 → 3 | 1 / 1,2 → 2 / 2 | 1 → 3 | 0.1 | 2567 | none | 1 → 1 | 6.4 | 1.4 | 5855 = 5855 = 5855 |
| `SIGKILL` | no | new / classic | PASS | 25.0 | 1,2,3 | 1 → 2 | 1 / 1,2 → 2 / 2 | 1 → 2 | 0.1 | 2555 | none | 1 → 1 | 6.1 | 1.4 | 6179 = 6179 = 6179 |
| `SIGKILL` | no | new / consumer | PASS | 37.9 | 1,2,3 | 1 → 3 | 1 / 1,2 → 2 / 2 | 1 → 3 | 0.1 | 5114 | none | 1 → 1 | 12.9 | 1.7 | 11638 = 11638 = 11638 |
| `SIGKILL` | yes | old / classic | PASS | 25.1 | 1,2,3 | 1 → 3 | 1 / 1,2 → 2 / 2 | 1 → 3 | 0.1 | 2527 | none | 1 → 1 | 5.7 | 1.5 | 5730 = 5730 |
| `SIGKILL` | yes | new / classic | PASS | 25.2 | 1,2,3 | 1 → 3 | 1 / 1,2 → 2 / 2 | 1 → 3 | 0.1 | 2503 | none | 1 → 1 | 6.3 | 1.4 | 5744 = 5744 |
| `SIGKILL` | yes | new / consumer | PASS | 36.0 | 1,2,3 | 1 → 3 | 1 / 1,2 → 2 / 2 | 1 → 3 | 0.1 | 6841 | none | 2 → 2 | 7.6 | 1.4 | 10706 = 10706 |
| `SIGTERM` | no | old / classic | PASS | 22.6 | 1,2,3 | 1 → 3 | 1 / 1,2 → 2 / 2 | 1 → 3 | 0.3 | 2802 | none | 1 → 1 | 2.1 | 1.4 | 4455 = 4455 = 4455 |
| `SIGTERM` | no | new / classic | PASS | 22.2 | 1,2,3 | 1 → 3 | 1 / 1,2 → 2 / 2 | 1 → 3 | 0.1 | 2893 | none | 1 → 1 | 2.1 | 1.4 | 4543 = 4543 = 4543 |
| `SIGTERM` | no | new / consumer | PASS | 30.3 | 1,2,3 | 1 → 2 | 1 / 1,2 → 2 / 2 | 1 → 2 | 0.3 | 6932 | none | 2 → 2 | 2.2 | 1.4 | 8392 = 8392 = 8392 |
| `SIGTERM` | yes | old / classic | PASS | 21.6 | 1,2,3 | 1 → 2 | 1 / 1,2 → 2 / 2 | 1 → 2 | 0.3 | 2537 | none | 1 → 1 | 2.1 | 1.3 | 4139 = 4139 |
| `SIGTERM` | yes | new / classic | PASS | 21.1 | 1,2,3 | 1 → 2 | 1 / 1,2 → 2 / 2 | 1 → 2 | 0.3 | 2580 | none | 1 → 1 | 2.1 | 1.4 | 3712 = 3712 |
| `SIGTERM` | yes | new / consumer | FAIL — rebalance | 29.7 | 1,2,3 | 1 → 3 | 1 / 1,2 → 2 / 2 | 1 → 3 | 0.3 | 500 | +0.7 | 1 → 2 | 2.5 | – | not reached |

</details>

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
| **Coordinator snapshot durability** | Classic/KIP-848 consumer group snapshots and transaction coordinator state (`TransactionRecord`) are replicated via Raft and hydrated on controller startup/failover (resuming `PrepareCommit`/`PrepareAbort` marker writes). However, snapshot `raft.apply(...)` errors are ignored rather than surfaced to client RPCs, and if marker delivery exhausts its retry budget the coordinator still completes the transaction — so atomicity is not guaranteed during prolonged outages or quorum loss. |
| **`ListPartitionReassignments` filtering** | `AlterPartitionReassignments` supports KIP-455 two-phase reassignment and cancellation, while `ListPartitionReassignments` ignores request topic/partition filters and returns all ongoing reassignments. |
| **`DescribeTopicPartitions` pagination** | `cursor` and `response_partition_limit` are ignored; all requested partitions are returned in a single response with no `next_cursor`. |
| **Multi-listener / separate advertised listener maps** | Single Kafka client listener per broker (configured via `--broker-addr`, `--advertised-addr`, and `--security-protocol`). |
