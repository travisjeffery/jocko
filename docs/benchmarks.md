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

# One system only, larger records (fits in the default 4 GiB memory limit)
make bench BENCH_ARGS="--systems kafka --record-sizes 1024,10240 --num-records 50000 --warmup-records 5000 --repeats 3"

# Larger runs need more container memory for tmpfs log storage
BENCH_MEM=8g make bench BENCH_ARGS="--record-sizes 1024 --num-records 1000000 --repeats 3"

# Parser and harness unit tests, no containers
make bench-test
```

Broker container limits default to 4 CPUs and 4 GiB of memory (with swap
disabled via `memswap_limit`) for both systems; override with
`BENCH_CPUS` and `BENCH_MEM`. Each cell topic is deleted after its
consume repeats so peak tmpfs log usage is one cell
(`(warmup + repeats * num_records) * record_size`, plus framing
overhead); raise `BENCH_MEM` when running larger cells.

## Method

- Both brokers are driven by the same Apache Kafka client tools,
  `kafka-producer-perf-test.sh` and `kafka-consumer-perf-test.sh`, from a
  load-generator container. No client is hand-written for either system.
- Kafka is the pinned image
  `docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f`,
  run as a single KRaft node with upstream defaults except the
  single-node replication settings, `group.initial.rebalance.delay.ms=0`,
  and `log.segment.delete.delay.ms=0` (so deleted cell topics release
  tmpfs space immediately) in `bench/compose.yml`.
- Jocko is built from the current checkout with the repository
  `Dockerfile` and run as a single node with defaults except
  `group_initial_rebalance_delay_ms = 0` in `bench/jocko.toml`, matching
  Kafka's `0 ms` initial rebalance delay.
- One broker runs at a time. Each broker gets equal CPU and memory
  limits (with swap disabled) and a tmpfs data directory, and all
  containers share one private network with no published ports.
- Matrix: record sizes 100 B and 1024 B, `acks=1` and `acks=all`,
  3 partitions, replication factor 1, no compression, producer defaults
  otherwise (batch size, linger and buffer memory from the tool).
- Each cell runs a discarded 20,000-record warmup (skippable with
  `--warmup-records 0`), then three measured produce runs of 200,000
  records and three measured consume runs of 200,000 records with a
  fresh consumer group per repeat, and deletes the cell topic before
  moving to the next cell. Every run validates the produced or consumed
  record count before recording.
- Table rows report the median of three repeats by end-to-end
  `Records/s`. For consume, `Records/s` and `MB/s` are
  `kafka-consumer-perf-test.sh`'s end-to-end `nMsg.sec` / `MB.sec`
  (including group join and rebalance time, shown in `Rebal ms`), while
  `Fetch Rec/s` and `Fetch MB/s` are `fetch.nMsg.sec` / `fetch.MB.sec`
  (steady-state fetch phase excluding rebalance). The consumer tool
  reports throughput only, so latency columns (`Avg ms`, `p50 ms`,
  `p99 ms`) are `-` on consume rows.

## Results, 2026-12-13

Host: Linux x86_64, 32 CPUs, shared host (other work was running; load
average was about 8–10). Jocko source:
`7b5c3b832a65e337be1b61f2675a9b07e5ca2665` (broker crates unchanged from
`efbd1aaff6847d7343ceb3f696e5b983b1b310b4` / v0.2.0). Broker limits:
4 CPUs and 4 GiB each (swap disabled), tmpfs data.

| System | Phase | Record size | acks | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p99 ms |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Jocko | produce | 100 B | 1 | 573,066 | 54.65 | - | - | - | 0.43 | 0 | 2 |
| Jocko | consume | 100 B | 1 | 554,454 | 52.88 | 1,143,760 | 109.08 | 186 | - | - | - |
| Jocko | produce | 100 B | all | 459,770 | 43.85 | - | - | - | 0.63 | 0 | 13 |
| Jocko | consume | 100 B | all | 604,486 | 57.65 | 1,220,030 | 116.35 | 167 | - | - | - |
| Jocko | produce | 1024 B | 1 | 275,862 | 269.40 | - | - | - | 3.59 | 0 | 27 |
| Jocko | consume | 1024 B | 1 | 365,442 | 356.88 | 550,170 | 537.28 | 184 | - | - | - |
| Jocko | produce | 1024 B | all | 253,807 | 247.86 | - | - | - | 0.57 | 0 | 8 |
| Jocko | consume | 1024 B | all | 387,992 | 378.90 | 587,109 | 573.35 | 175 | - | - | - |
| Apache Kafka 4.0.2 | produce | 100 B | 1 | 484,262 | 46.18 | - | - | - | 11.59 | 10 | 26 |
| Apache Kafka 4.0.2 | consume | 100 B | 1 | 584,224 | 55.72 | 1,244,652 | 118.70 | 182 | - | - | - |
| Apache Kafka 4.0.2 | produce | 100 B | all | 468,384 | 44.67 | - | - | - | 7.18 | 2 | 30 |
| Apache Kafka 4.0.2 | consume | 100 B | all | 593,958 | 56.64 | 1,235,580 | 117.83 | 175 | - | - | - |
| Apache Kafka 4.0.2 | produce | 1024 B | 1 | 176,367 | 172.23 | - | - | - | 92.74 | 69 | 204 |
| Apache Kafka 4.0.2 | consume | 1024 B | 1 | 431,953 | 421.83 | 718,373 | 701.54 | 185 | - | - | - |
| Apache Kafka 4.0.2 | produce | 1024 B | all | 127,714 | 124.72 | - | - | - | 167.93 | 177 | 278 |
| Apache Kafka 4.0.2 | consume | 1024 B | all | 445,333 | 434.90 | 736,765 | 719.50 | 178 | - | - | - |

## Caveats

- Single node, replication factor 1. This measures a broker's hot path,
  not replication, failover, cross-rack traffic or multi-broker
  scaling. With one replica, `acks=all` only waits for the leader.
- tmpfs storage removes disk and fsync cost. Real disks will change
  both throughput and latency, especially for `acks=all`.
- On short 200,000-record 100 B consume runs, one-time group rebalance
  (about 167–186 ms on both brokers with initial rebalance delay set to
  0 ms, and ~3.5 s on Kafka's very first cold group join) is comparable
  to the fetch duration (~139–177 ms). Use `Fetch Rec/s` and
  `Fetch MB/s` for steady-state fetch throughput and `Records/s` /
  `MB/s` for end-to-end throughput including group setup.
- Producer settings are the perf tool defaults. Tuning batch size,
  linger, buffer memory or compression changes the numbers for both
  systems, and a single-threaded producer can be the bottleneck.
- The load generator runs on the same host and bridge network as the
  broker. Loopback-style networking is not a datacenter network.
- Numbers move between runs. The host above was shared, and across the
  three repeats in this run Kafka 1024 B produce ranged from 117k to
  209k records/sec at `acks=1` and 104k to 208k records/sec at
  `acks=all`. Medians of three reduce, but do not remove, that noise.
  Run on a quiet, dedicated host for tighter numbers.
- The 1,000-record runs in the compatibility suite are correctness
  checks. They are not benchmarks and no number here comes from them.
