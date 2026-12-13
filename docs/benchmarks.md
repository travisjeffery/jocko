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

Host: Linux x86_64, 32 CPUs (load average about 2.4–3.5). Jocko source:
`8b15e99bd9c038a337a79f4e4f011d0b8e4d9cb6`. Broker limits: 4 CPUs and
4 GiB each (swap disabled), tmpfs data.

| System | Phase | Record size | acks | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p99 ms |
|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Jocko | produce | 100 B | 1 | 576,369 | 54.97 | - | - | - | 0.86 | 0 | 9 |
| Jocko | consume | 100 B | 1 | 636,054 | 60.66 | 1,372,308 | 130.87 | 169 | - | - | - |
| Jocko | produce | 100 B | all | 471,698 | 44.98 | - | - | - | 0.28 | 0 | 2 |
| Jocko | consume | 100 B | all | 669,294 | 63.83 | 1,419,284 | 135.35 | 158 | - | - | - |
| Jocko | produce | 1024 B | 1 | 285,714 | 279.02 | - | - | - | 3.13 | 0 | 25 |
| Jocko | consume | 1024 B | 1 | 524,414 | 512.12 | 906,452 | 885.21 | 161 | - | - | - |
| Jocko | produce | 1024 B | all | 262,467 | 256.32 | - | - | - | 0.20 | 0 | 2 |
| Jocko | consume | 1024 B | all | 529,241 | 516.84 | 909,332 | 888.02 | 158 | - | - | - |
| Apache Kafka 4.0.2 | produce | 100 B | 1 | 554,017 | 52.84 | - | - | - | 5.28 | 3 | 23 |
| Apache Kafka 4.0.2 | consume | 100 B | 1 | 616,695 | 58.81 | 1,293,071 | 123.32 | 170 | - | - | - |
| Apache Kafka 4.0.2 | produce | 100 B | all | 441,501 | 42.10 | - | - | - | 1.02 | 1 | 4 |
| Apache Kafka 4.0.2 | consume | 100 B | all | 615,849 | 58.73 | 1,325,503 | 126.41 | 174 | - | - | - |
| Apache Kafka 4.0.2 | produce | 1024 B | 1 | 188,324 | 183.91 | - | - | - | 80.22 | 76 | 161 |
| Apache Kafka 4.0.2 | consume | 1024 B | 1 | 475,069 | 463.93 | 792,407 | 773.84 | 169 | - | - | - |
| Apache Kafka 4.0.2 | produce | 1024 B | all | 179,051 | 174.85 | - | - | - | 71.78 | 59 | 206 |
| Apache Kafka 4.0.2 | consume | 1024 B | all | 493,830 | 482.26 | 860,494 | 840.33 | 173 | - | - | - |

## Caveats

- Single node, replication factor 1. This measures a broker's hot path,
  not replication, failover, cross-rack traffic or multi-broker
  scaling. With one replica, `acks=all` only waits for the leader.
- tmpfs storage removes disk and fsync cost. Real disks will change
  both throughput and latency, especially for `acks=all`.
- On short 200,000-record 100 B consume runs, one-time group rebalance
  (about 158–174 ms on both brokers with initial rebalance delay set to
  0 ms, and ~918 ms on Kafka's first cold group join) is comparable to
  the fetch duration (~113–158 ms). Use `Fetch Rec/s` and `Fetch MB/s`
  for steady-state fetch throughput and `Records/s` / `MB/s` for
  end-to-end throughput including group setup.
- Producer settings are the perf tool defaults. Tuning batch size,
  linger, buffer memory or compression changes the numbers for both
  systems, and a single-threaded producer can be the bottleneck.
- The load generator runs on the same host and bridge network as the
  broker. Loopback-style networking is not a datacenter network.
- Numbers move between runs. Across the three repeats in this run,
  Kafka 1024 B produce ranged from 182k to 200k records/sec at
  `acks=1` and 144k to 208k records/sec at `acks=all`, while Jocko
  ranged from 282k to 295k records/sec at `acks=1` and 259k to 289k
  records/sec at `acks=all`. Medians of three reduce, but do not
  remove, that noise. Run on a quiet, dedicated host for tighter
  numbers.
- The 1,000-record runs in the compatibility suite are correctness
  checks. They are not benchmarks and no number here comes from them.
