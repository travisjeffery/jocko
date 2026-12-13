#!/usr/bin/env python3
"""Reproducible produce/consume benchmark: Jocko vs Apache Kafka.

Both brokers are driven by the same Apache Kafka client tools
(kafka-producer-perf-test.sh and kafka-consumer-perf-test.sh) from a
load-generator container on a private network. One broker runs at a time,
with equal CPU and memory limits and a tmpfs data directory, so runs are
isolated and leave no state behind.

Usage: python3 bench/run.py [--systems jocko,kafka] [--num-records N]
See docs/benchmarks.md for the matrix, caveats and interpretation.
"""

import argparse
import json
import math
import os
import re
import subprocess
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
COMPOSE = os.path.join(HERE, "compose.yml")
KAFKA_IMAGE = (
    "docker.io/apache/kafka:4.0.2@"
    "sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f"
)
JOCKO_IMAGE = os.environ.get("JOCKO_BENCH_IMAGE", "jocko-bench-jocko:latest")
PROJECT = f"jocko-bench-{os.getpid()}"
KAFKA_BIN = "/opt/kafka/bin"

SYSTEMS = {
    "jocko": {"service": "jocko", "bootstrap": "jocko:9092", "label": "Jocko"},
    "kafka": {"service": "kafka", "bootstrap": "kafka:9092", "label": "Apache Kafka 4.0.2"},
}

_PRODUCER_RE = re.compile(
    r"(?P<records>\d+) records sent, (?P<rps>[\d.]+) records/sec "
    r"\((?P<mbps>[\d.]+) MB/sec\), (?P<avg>[\d.]+) ms avg latency, "
    r"(?P<max>[\d.]+) ms max latency, (?P<p50>\d+) ms 50th, "
    r"(?P<p95>\d+) ms 95th, (?P<p99>\d+) ms 99th, (?P<p999>\d+) ms 99\.9th"
)


def parse_producer_perf(output):
    matches = list(_PRODUCER_RE.finditer(output))
    if not matches:
        raise ValueError("producer perf summary not found")
    m = matches[-1].groupdict()
    return {
        "records": int(m["records"]),
        "records_per_sec": float(m["rps"]),
        "mb_per_sec": float(m["mbps"]),
        "avg_latency_ms": float(m["avg"]),
        "max_latency_ms": float(m["max"]),
        "p50_ms": int(m["p50"]),
        "p95_ms": int(m["p95"]),
        "p99_ms": int(m["p99"]),
        "p999_ms": int(m["p999"]),
    }


def parse_consumer_perf(output):
    for line in output.splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) == 10 and parts[0][:4].isdigit():
            return {
                "records": int(parts[4]),
                "records_per_sec": float(parts[5]),
                "mb_per_sec": float(parts[3]),
                "fetch_mb_per_sec": float(parts[8]),
                "fetch_records_per_sec": float(parts[9]),
                "rebalance_ms": int(parts[6]),
                "fetch_ms": int(parts[7]),
            }
    raise ValueError("consumer perf summary not found")


def validate_produce_row(row, expected_records, context=""):
    prefix = f"{context}: " if context else ""
    if row["records"] != expected_records:
        raise ValueError(
            f"{prefix}expected {expected_records} produced records, got {row['records']}"
        )
    if not math.isfinite(row["records_per_sec"]) or row["records_per_sec"] <= 0:
        raise ValueError(
            f"{prefix}invalid produce throughput: {row['records_per_sec']}"
        )


def validate_consume_row(row, min_records, context=""):
    prefix = f"{context}: " if context else ""
    if row["records"] < min_records:
        raise ValueError(
            f"{prefix}expected at least {min_records} consumed records, got {row['records']}"
        )
    for field in ("records_per_sec", "fetch_records_per_sec"):
        if not math.isfinite(row[field]) or row[field] <= 0:
            raise ValueError(f"{prefix}invalid consume {field}: {row[field]}")
    for field in ("mb_per_sec", "fetch_mb_per_sec"):
        if not math.isfinite(row[field]) or row[field] < 0:
            raise ValueError(f"{prefix}invalid consume {field}: {row[field]}")


def run(cmd, **kwargs):
    print("+ " + " ".join(cmd), flush=True)
    try:
        return subprocess.run(cmd, check=True, text=True, **kwargs)
    except subprocess.CalledProcessError as exc:
        if exc.output:
            print(exc.output, flush=True)
        raise


def compose(*args, **kwargs):
    env = dict(
        os.environ,
        BENCH_PROJECT=PROJECT,
        JOCKO_BENCH_IMAGE=JOCKO_IMAGE,
        PODMAN_COMPOSE_WARNING_LOGS="false",
    )
    return run(
        ["docker", "compose", "-f", COMPOSE, "-p", PROJECT, *args],
        env=env,
        **kwargs,
    )


def compose_capture(*args, **kwargs):
    return compose(*args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, **kwargs)


def exec_loadgen(script, timeout):
    result = compose_capture(
        "exec", "-T", "loadgen", "sh", "-c", script, timeout=timeout
    )
    return result.stdout


def wait_ready(bootstrap, timeout=180):
    probe = (
        f"{KAFKA_BIN}/kafka-broker-api-versions.sh --bootstrap-server {bootstrap}"
        " >/dev/null 2>&1"
    )
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            exec_loadgen(probe, timeout=30)
            return
        except subprocess.CalledProcessError:
            time.sleep(3)
    raise TimeoutError(f"broker at {bootstrap} did not become ready")


def delete_topic(bootstrap, topic, timeout=120):
    exec_loadgen(
        f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {bootstrap}"
        f" --delete --topic {topic}",
        timeout=timeout,
    )
    deadline = time.time() + min(timeout, 60)
    while time.time() < deadline:
        listed = exec_loadgen(
            f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {bootstrap} --list",
            timeout=30,
        )
        topics = {line.strip() for line in listed.splitlines() if line.strip()}
        if topic not in topics:
            return
        time.sleep(0.5)
    raise TimeoutError(f"topic {topic} was not deleted before timeout")


def median_row(rows):
    ordered = sorted(rows, key=lambda r: r["records_per_sec"])
    return ordered[len(ordered) // 2]


def bench_system(system, args, raw_dir):
    cfg = SYSTEMS[system]
    compose("up", "-d", "--wait", cfg["service"], "loadgen", timeout=600)
    wait_ready(cfg["bootstrap"])
    results = []
    try:
        for record_size in args.record_sizes:
            for acks in args.acks:
                topic = f"bench-{record_size}-{acks.replace('-', 'm')}"
                exec_loadgen(
                    f"{KAFKA_BIN}/kafka-topics.sh --bootstrap-server {cfg['bootstrap']}"
                    f" --create --topic {topic} --partitions {args.partitions}"
                    " --replication-factor 1",
                    timeout=120,
                )
                warm = min(args.warmup_records, args.num_records)
                runs = [("warmup", warm, None)] if warm > 0 else []
                runs += [
                    (f"measured-{i}", args.num_records, i)
                    for i in range(args.repeats)
                ]
                for label, count, repeat in runs:
                    out = exec_loadgen(
                        f"{KAFKA_BIN}/kafka-producer-perf-test.sh"
                        f" --topic {topic} --num-records {count}"
                        f" --record-size {record_size}"
                        " --throughput -1"
                        f" --producer-props bootstrap.servers={cfg['bootstrap']}"
                        f" acks={acks} compression.type=none"
                        f" max.block.ms=60000 delivery.timeout.ms=600000",
                        timeout=args.timeout,
                    )
                    raw = os.path.join(
                        raw_dir, f"{system}-produce-{record_size}-{acks}-{label}.txt"
                    )
                    with open(raw, "w") as fh:
                        fh.write(out)
                    row = parse_producer_perf(out)
                    validate_produce_row(
                        row,
                        count,
                        context=f"{system} produce {topic} {label}",
                    )
                    if repeat is not None:
                        row.update(
                            system=system,
                            phase="produce",
                            record_size_bytes=record_size,
                            acks=acks,
                            partitions=args.partitions,
                            repeat=repeat,
                        )
                        results.append(row)
                        print(json.dumps(row), flush=True)

                for repeat in range(args.repeats):
                    out = exec_loadgen(
                        f"{KAFKA_BIN}/kafka-consumer-perf-test.sh"
                        f" --bootstrap-server {cfg['bootstrap']} --topic {topic}"
                        f" --messages {args.num_records}"
                        f" --group bench-{topic}-{repeat} --timeout 300000",
                        timeout=args.timeout,
                    )
                    raw = os.path.join(
                        raw_dir,
                        f"{system}-consume-{record_size}-{acks}-measured-{repeat}.txt",
                    )
                    with open(raw, "w") as fh:
                        fh.write(out)
                    row = parse_consumer_perf(out)
                    validate_consume_row(
                        row,
                        args.num_records,
                        context=f"{system} consume {topic} measured-{repeat}",
                    )
                    row.update(
                        system=system,
                        phase="consume",
                        record_size_bytes=record_size,
                        acks=acks,
                        partitions=args.partitions,
                        repeat=repeat,
                    )
                    results.append(row)
                    print(json.dumps(row), flush=True)

                delete_topic(cfg["bootstrap"], topic)
    finally:
        compose("stop", cfg["service"], timeout=300)
    return results


def _fmt_num(value, fmt):
    return "-" if value is None else format(value, fmt)


def write_markdown(results, path, meta):
    warm_desc = (
        f" (plus a discarded warmup of {meta['warmup_records']})"
        if meta["warmup_records"] > 0
        else " (warmup disabled)"
    )
    lines = [
        "# Benchmark results",
        "",
        f"- Date: {meta['date']}",
        f"- Jocko source: `{meta['jocko_commit']}`",
        f"- Kafka image: `{meta['kafka_image']}`",
        f"- Host: {meta['host']}",
        f"- Broker limits: {meta['cpus']} CPUs, {meta['mem']} memory (swap disabled), tmpfs data dir",
        f"- Records per measured run: {meta['num_records']}{warm_desc}",
        f"- Table rows are the median of {meta['repeats']} repeat(s)"
        " by records/sec; every repeat is in results.json.",
        "- Consume Records/s and MB/s are end-to-end (including group rebalance);"
        " Fetch Rec/s and Fetch MB/s exclude rebalance time.",
        "",
        "| System | Phase | Record size | acks | Records/s | MB/s | Fetch Rec/s | Fetch MB/s | Rebal ms | Avg ms | p50 ms | p99 ms |",
        "|---|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    grouped = {}
    for r in results:
        key = (r["system"], r["phase"], r["record_size_bytes"], r["acks"])
        grouped.setdefault(key, []).append(r)
    for r in [median_row(v) for v in grouped.values()]:
        lines.append(
            f"| {SYSTEMS[r['system']]['label']} | {r['phase']} "
            f"| {r['record_size_bytes']} B | {r['acks']} "
            f"| {_fmt_num(r.get('records_per_sec'), ',.0f')} "
            f"| {_fmt_num(r.get('mb_per_sec'), '.2f')} "
            f"| {_fmt_num(r.get('fetch_records_per_sec'), ',.0f')} "
            f"| {_fmt_num(r.get('fetch_mb_per_sec'), '.2f')} "
            f"| {_fmt_num(r.get('rebalance_ms'), 'd')} "
            f"| {_fmt_num(r.get('avg_latency_ms'), '.2f')} "
            f"| {_fmt_num(r.get('p50_ms'), 'd')} "
            f"| {_fmt_num(r.get('p99_ms'), 'd')} |"
        )
    with open(path, "w") as fh:
        fh.write("\n".join(lines) + "\n")


def git_commit_id(repo_root=ROOT):
    commit = subprocess.run(
        ["git", "-C", repo_root, "rev-parse", "HEAD"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    dirty = subprocess.run(
        ["git", "-C", repo_root, "status", "--porcelain"],
        capture_output=True, text=True, check=True,
    ).stdout.strip()
    return f"{commit}-dirty" if dirty else commit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--systems", default="jocko,kafka")
    parser.add_argument("--num-records", type=int, default=200_000)
    parser.add_argument("--warmup-records", type=int, default=20_000)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--record-sizes", default="100,1024")
    parser.add_argument("--acks", default="1,all")
    parser.add_argument("--partitions", type=int, default=3)
    parser.add_argument("--build-jobs", type=int, default=4)
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument("--timeout", type=int, default=1200)
    parser.add_argument("--out", default=os.path.join(HERE, "results"))
    args = parser.parse_args()
    if args.num_records <= 0:
        parser.error("--num-records must be > 0")
    if args.warmup_records < 0:
        parser.error("--warmup-records must be >= 0")
    if args.repeats <= 0:
        parser.error("--repeats must be > 0")
    if args.partitions <= 0:
        parser.error("--partitions must be > 0")
    args.record_sizes = [int(s) for s in args.record_sizes.split(",") if s.strip()]
    if not args.record_sizes or any(s <= 0 for s in args.record_sizes):
        parser.error("--record-sizes must contain positive integers")
    args.acks = [a.strip() for a in args.acks.split(",") if a.strip()]
    if not args.acks:
        parser.error("--acks must not be empty")
    systems = [s.strip() for s in args.systems.split(",") if s.strip()]
    if not systems:
        parser.error("--systems must not be empty")
    for system in systems:
        if system not in SYSTEMS:
            parser.error(f"unknown system: {system}")

    stamp = time.strftime("%Y%m%dT%H%M%S")
    raw_dir = os.path.join(args.out, stamp)
    os.makedirs(raw_dir, exist_ok=True)
    results = []
    try:
        if "jocko" in systems and not args.skip_build:
            run(
                [
                    "docker", "build", "-t", JOCKO_IMAGE,
                    "--build-arg", f"CARGO_BUILD_JOBS={args.build_jobs}",
                    ROOT,
                ],
                timeout=3600,
            )
        run(["docker", "pull", KAFKA_IMAGE], timeout=1200)
        for system in systems:
            results.extend(bench_system(system, args, raw_dir))
    finally:
        compose("down", "-v", "--remove-orphans", timeout=300)

    commit = git_commit_id(ROOT)
    meta = {
        "date": time.strftime("%Y-%m-%d"),
        "jocko_commit": commit,
        "kafka_image": KAFKA_IMAGE,
        "host": f"{os.uname().sysname} {os.uname().machine}, {os.cpu_count()} CPUs",
        "cpus": os.environ.get("BENCH_CPUS", "4"),
        "mem": os.environ.get("BENCH_MEM", "4g"),
        "num_records": args.num_records,
        "warmup_records": min(args.warmup_records, args.num_records),
        "repeats": args.repeats,
        "record_sizes": args.record_sizes,
        "acks": args.acks,
        "partitions": args.partitions,
        "results": results,
    }
    with open(os.path.join(raw_dir, "results.json"), "w") as fh:
        json.dump(meta, fh, indent=2)
    write_markdown(results, os.path.join(raw_dir, "results.md"), meta)
    print(f"results written to {raw_dir}")


if __name__ == "__main__":
    main()
