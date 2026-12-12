# Benchmarks

This page describes the reproducible produce and consume benchmark that
compares Jocko with Apache Kafka. It is a benchmark harness, not a claim
about production performance. Read the caveats before quoting any number.

## How to run

Docker (or a compatible runtime) is the only host requirement.

```sh
make bench
```

That builds the Jocko image from the current checkout, pulls the pinned
Apache Kafka image, and runs the full matrix. Results land in
`bench/results/<timestamp>/` as `results.json` (every repeat),
`results.md` (median table) and one raw text file per run.

Useful variations:

```sh
# Quicker smoke run
make bench BENCH_ARGS="--num-records 20000 --repeats 1"

# One system only, larger records, more records
make bench BENCH_ARGS="--systems kafka --record-sizes 1024,10240 --num-records 1000000"

# Parser unit tests, no containers
make bench-test
```

Broker container limits default to 4 CPUs and 4 GiB of memory for both
systems; override with `BENCH_CPUS` and `BENCH_MEM`.

## Method

- Both brokers are driven by the same Apache Kafka client tools,
  `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh`, from a
  load-generator container. No client is hand-written for either system.
- Kafka is the pinned image
  `docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f`,
  run as a single KRaft node with upstream defaults other than the
  single-node replication settings in `bench/compose.yml`.
- Jocko is built from the current checkout with the repository
  `Dockerfile` and run as a single node with default settings.
- One broker runs at a time. Each broker gets equal CPU and memory
  limits and a tmpfs data directory, and all containers share one
  private network with no published ports.
- Matrix: record sizes 100 B and 1024 B, `acks=1` and `acks=all`,
  3 partitions, replication factor 1, no compression, producer defaults
  otherwise (batch size, linger and buffer memory from the tool).
- Each cell runs a discarded 20,000-record warmup, then three measured
  runs of 200,000 records. The table reports the median run by
  records per second. Consume reads 200,000 records with a fresh group
  per repeat. The consumer tool reports throughput only, so latency
  columns are produce latency.

## Results, 2026-12-12

Host: Linux x86_64, 32 CPUs, shared host (other work was running; load
average was about 7). Jocko source:
`efbd1aaff6847d7343ceb3f696e5b983b1b310b4` (v0.2.0). Broker limits:
4 CPUs and 4 GiB each, tmpfs data.

| System | Phase | Record size | acks | Records/s | MB/s | Avg ms | p50 ms | p99 ms |
|---|---|---:|---|---:|---:|---:|---:|---:|
| Jocko | produce | 100 B | 1 | 588,235 | 56.10 | 0.64 | 0 | 11 |
| Jocko | consume | 100 B | 1 | 504,166 | 48.08 | - | - | - |
| Jocko | produce | 100 B | all | 571,429 | 54.50 | 0.71 | 0 | 7 |
| Jocko | consume | 100 B | all | 515,722 | 49.18 | - | - | - |
| Jocko | produce | 1024 B | 1 | 284,900 | 278.22 | 2.39 | 0 | 24 |
| Jocko | consume | 1024 B | 1 | 365,420 | 356.86 | - | - | - |
| Jocko | produce | 1024 B | all | 258,064 | 252.02 | 0.46 | 0 | 2 |
| Jocko | consume | 1024 B | all | 349,035 | 340.85 | - | - | - |
| Apache Kafka 4.0.2 | produce | 100 B | 1 | 476,190 | 45.41 | 15.87 | 11 | 39 |
| Apache Kafka 4.0.2 | consume | 100 B | 1 | 603,485 | 57.55 | - | - | - |
| Apache Kafka 4.0.2 | produce | 100 B | all | 441,501 | 42.10 | 0.81 | 1 | 5 |
| Apache Kafka 4.0.2 | consume | 100 B | all | 608,900 | 58.07 | - | - | - |
| Apache Kafka 4.0.2 | produce | 1024 B | 1 | 162,075 | 158.28 | 107.61 | 135 | 165 |
| Apache Kafka 4.0.2 | consume | 1024 B | 1 | 479,610 | 468.37 | - | - | - |
| Apache Kafka 4.0.2 | produce | 1024 B | all | 232,829 | 227.37 | 18.72 | 17 | 56 |
| Apache Kafka 4.0.2 | consume | 1024 B | all | 480,492 | 469.23 | - | - | - |

## Caveats

- Single node, replication factor 1. This measures a broker's hot path,
  not replication, failover, cross-rack traffic or multi-broker
  scaling. With one replica, `acks=all` only waits for the leader.
- tmpfs storage removes disk and fsync cost. Real disks will change
  both throughput and latency, especially for `acks=all`.
- Producer settings are the perf tool defaults. Tuning batch size,
  linger, buffer memory or compression changes the numbers for both
  systems, and a single-threaded producer can be the bottleneck.
- The load generator runs on the same host and bridge network as the
  broker. Loopback-style networking is not a datacenter network.
- Numbers move between runs. The host above was shared, and one early
  Kafka cell (1024 B, `acks=1`) varied from about 64k to 162k records
  per second across runs. Medians of three reduce, but do not remove,
  that noise. Run on a quiet, dedicated host for tighter numbers.
- The 1,000-record runs in the compatibility suite are correctness
  checks. They are not benchmarks and no number here comes from them.
