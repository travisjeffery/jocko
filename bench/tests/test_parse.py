import argparse
import os
import sys
import tempfile
import unittest
from unittest import mock

try:
    import tomllib
except ImportError:  # pragma: no cover - Python < 3.11
    tomllib = None

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import run as bench_run  # noqa: E402
from run import (  # noqa: E402
    bench_system,
    git_commit_id,
    median_row,
    parse_consumer_perf,
    parse_producer_perf,
    validate_consume_row,
    validate_produce_row,
    write_markdown,
)

PRODUCER = """\
10000 records sent, 1996.0 records/sec (1.90 MB/sec), 1.1 ms avg latency, 20.0 ms max latency, 1 ms 50th, 2 ms 95th, 3 ms 99th, 4 ms 99.9th.
200000 records sent, 52341.203 records/sec (49.90 MB/sec), 4.32 ms avg latency, 128.00 ms max latency, 3 ms 50th, 9 ms 95th, 21 ms 99th, 87 ms 99.9th.
"""

PRODUCER_WARMUP = (
    "20000 records sent, 40000.0 records/sec (3.81 MB/sec), "
    "0.50 ms avg latency, 10.00 ms max latency, 0 ms 50th, 1 ms 95th, 2 ms 99th, 5 ms 99.9th.\n"
)

PRODUCER_PARTIAL = (
    "50000 records sent, 10000.0 records/sec (9.54 MB/sec), "
    "2.00 ms avg latency, 50.00 ms max latency, 1 ms 50th, 5 ms 95th, 10 ms 99th, 20 ms 99.9th.\n"
)

PRODUCER_ZERO = (
    "0 records sent, 0.0 records/sec (0.00 MB/sec), "
    "0.00 ms avg latency, 0.00 ms max latency, 0 ms 50th, 0 ms 95th, 0 ms 99th, 0 ms 99.9th.\n"
)

CONSUMER = """\
start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
2026-01-01 00:00:00:000, 2026-01-01 00:00:03:500, 200.0000, 57.1429, 200000, 57142.8571, 301, 3199, 62.5000, 62500.0000
"""

CONSUMER_ZERO = """\
start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
2026-01-01 00:00:00:000, 2026-01-01 00:05:00:000, 0.0000, 0.0000, 0, 0.0000, 100, 299900, 0.0000, 0.0000
"""

CONSUMER_PARTIAL = """\
start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
2026-01-01 00:00:00:000, 2026-01-01 00:00:05:000, 50.0000, 10.0000, 50000, 10000.0000, 100, 4900, 10.2041, 10204.0816
"""


def _parse_markdown_table(text):
    table_lines = [line.strip() for line in text.splitlines() if line.strip().startswith("|")]
    headers = [cell.strip() for cell in table_lines[0].strip("|").split("|")]
    rows = []
    for line in table_lines[2:]:
        cells = [cell.strip() for cell in line.strip("|").split("|")]
        rows.append(dict(zip(headers, cells)))
    return headers, rows


class ParseProducerPerfTest(unittest.TestCase):
    def test_uses_final_summary_line(self):
        got = parse_producer_perf(PRODUCER)
        self.assertEqual(got["records"], 200000)
        self.assertAlmostEqual(got["records_per_sec"], 52341.203)
        self.assertAlmostEqual(got["mb_per_sec"], 49.90)
        self.assertAlmostEqual(got["avg_latency_ms"], 4.32)
        self.assertEqual(got["p50_ms"], 3)
        self.assertEqual(got["p95_ms"], 9)
        self.assertEqual(got["p99_ms"], 21)
        self.assertEqual(got["p999_ms"], 87)

    def test_missing_summary_raises(self):
        with self.assertRaises(ValueError):
            parse_producer_perf("no summary here")


class ParseConsumerPerfTest(unittest.TestCase):
    def test_parses_csv_row(self):
        got = parse_consumer_perf(CONSUMER)
        self.assertEqual(got["records"], 200000)
        self.assertAlmostEqual(got["records_per_sec"], 57142.8571)
        self.assertAlmostEqual(got["mb_per_sec"], 57.1429)
        self.assertAlmostEqual(got["fetch_mb_per_sec"], 62.5)
        self.assertAlmostEqual(got["fetch_records_per_sec"], 62500.0)
        self.assertEqual(got["rebalance_ms"], 301)
        self.assertEqual(got["fetch_ms"], 3199)

    def test_missing_row_raises(self):
        with self.assertRaises(ValueError):
            parse_consumer_perf("start.time, end.time\n")


class ValidationTest(unittest.TestCase):
    def test_validate_produce_exact_count_passes(self):
        row = parse_producer_perf(PRODUCER)
        validate_produce_row(row, 200000, context="test")

    def test_validate_produce_rejects_partial_and_zero(self):
        with self.assertRaises(ValueError):
            validate_produce_row(parse_producer_perf(PRODUCER_PARTIAL), 200000)
        with self.assertRaises(ValueError):
            validate_produce_row(parse_producer_perf(PRODUCER_ZERO), 200000)

    def test_validate_consume_accepts_exact_or_more(self):
        row = parse_consumer_perf(CONSUMER)
        validate_consume_row(row, 200000, context="test")
        validate_consume_row(row, 199000, context="test")

    def test_validate_consume_rejects_partial_zero_and_non_finite(self):
        with self.assertRaises(ValueError):
            validate_consume_row(parse_consumer_perf(CONSUMER_PARTIAL), 200000)
        with self.assertRaises(ValueError):
            validate_consume_row(parse_consumer_perf(CONSUMER_ZERO), 200000)
        bad = parse_consumer_perf(CONSUMER)
        bad["fetch_records_per_sec"] = float("nan")
        with self.assertRaises(ValueError):
            validate_consume_row(bad, 200000)


class MedianRowTest(unittest.TestCase):
    def test_picks_middle_by_throughput(self):
        rows = [
            {"records_per_sec": 30.0},
            {"records_per_sec": 10.0},
            {"records_per_sec": 20.0},
        ]
        self.assertEqual(median_row(rows)["records_per_sec"], 20.0)


class WriteMarkdownTest(unittest.TestCase):
    def test_formats_produce_and_consume_without_fabricating_zero_latency(self):
        meta = {
            "date": "2026-12-13",
            "jocko_commit": "abcdef123456",
            "kafka_image": "docker.io/apache/kafka:4.0.2@sha256:deadbeef",
            "host": "Linux x86_64, 8 CPUs",
            "cpus": "4",
            "mem": "4g",
            "num_records": 200000,
            "warmup_records": 20000,
            "repeats": 1,
        }
        results = [
            {
                "system": "jocko",
                "phase": "produce",
                "record_size_bytes": 100,
                "acks": "1",
                "records": 200000,
                "records_per_sec": 588235.3,
                "mb_per_sec": 56.10,
                "avg_latency_ms": 0.0,
                "p50_ms": 0,
                "p99_ms": 11,
            },
            {
                "system": "jocko",
                "phase": "consume",
                "record_size_bytes": 100,
                "acks": "1",
                "records": 200154,
                "records_per_sec": 504166.2,
                "mb_per_sec": 48.08,
                "fetch_records_per_sec": 1601232.0,
                "fetch_mb_per_sec": 152.71,
                "rebalance_ms": 168,
                "fetch_ms": 125,
            },
        ]
        with tempfile.TemporaryDirectory() as tmp:
            md_path = os.path.join(tmp, "results.md")
            write_markdown(results, md_path, meta)
            with open(md_path) as fh:
                content = fh.read()

        headers, rows = _parse_markdown_table(content)
        self.assertEqual(
            headers,
            [
                "System",
                "Phase",
                "Record size",
                "acks",
                "Records/s",
                "MB/s",
                "Fetch Rec/s",
                "Fetch MB/s",
                "Rebal ms",
                "Avg ms",
                "p50 ms",
                "p99 ms",
            ],
        )
        self.assertEqual(len(rows), 2)

        prod, cons = rows
        self.assertEqual(prod["Phase"], "produce")
        self.assertEqual(prod["Records/s"], "588,235")
        self.assertEqual(prod["Fetch Rec/s"], "-")
        self.assertEqual(prod["Fetch MB/s"], "-")
        self.assertEqual(prod["Rebal ms"], "-")
        self.assertEqual(prod["Avg ms"], "0.00")
        self.assertEqual(prod["p50 ms"], "0")
        self.assertEqual(prod["p99 ms"], "11")

        self.assertEqual(cons["Phase"], "consume")
        self.assertEqual(cons["Records/s"], "504,166")
        self.assertEqual(cons["MB/s"], "48.08")
        self.assertEqual(cons["Fetch Rec/s"], "1,601,232")
        self.assertEqual(cons["Fetch MB/s"], "152.71")
        self.assertEqual(cons["Rebal ms"], "168")
        self.assertEqual(cons["Avg ms"], "-")
        self.assertEqual(cons["p50 ms"], "-")
        self.assertEqual(cons["p99 ms"], "-")

    def test_warmup_disabled_header(self):
        meta = {
            "date": "2026-12-13",
            "jocko_commit": "abcdef123456",
            "kafka_image": "docker.io/apache/kafka:4.0.2@sha256:deadbeef",
            "host": "Linux x86_64, 8 CPUs",
            "cpus": "4",
            "mem": "4g",
            "num_records": 200000,
            "warmup_records": 0,
            "repeats": 1,
        }
        with tempfile.TemporaryDirectory() as tmp:
            md_path = os.path.join(tmp, "results.md")
            write_markdown([], md_path, meta)
            with open(md_path) as fh:
                content = fh.read()
        self.assertIn("(warmup disabled)", content)


class BenchSystemTest(unittest.TestCase):
    def _make_args(self, **overrides):
        defaults = dict(
            num_records=200000,
            warmup_records=20000,
            repeats=1,
            record_sizes=[100],
            acks=["1"],
            partitions=3,
            timeout=60,
        )
        defaults.update(overrides)
        return argparse.Namespace(**defaults)

    def test_skips_warmup_when_zero_and_deletes_topic_after_cell(self):
        scripts = []

        def fake_exec(script, timeout):
            scripts.append(script)
            if "kafka-producer-perf-test.sh" in script:
                return PRODUCER
            if "kafka-consumer-perf-test.sh" in script:
                return CONSUMER
            return ""

        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(bench_run, "compose"),
            mock.patch.object(bench_run, "wait_ready"),
            mock.patch.object(bench_run, "exec_loadgen", side_effect=fake_exec),
        ):
            rows = bench_system("jocko", self._make_args(warmup_records=0), tmp)

        self.assertEqual(len(rows), 2)
        prod_cmds = [s for s in scripts if "kafka-producer-perf-test.sh" in s]
        self.assertEqual(len(prod_cmds), 1)
        self.assertIn("--num-records 200000", prod_cmds[0])
        self.assertFalse(any("--num-records 0" in s for s in prod_cmds))
        self.assertTrue(any("--delete --topic bench-100-1" in s for s in scripts))
        self.assertTrue(any("kafka-topics.sh" in s and "--list" in s for s in scripts))

    def test_runs_warmup_when_positive_and_validates_warmup(self):
        def fake_exec(script, timeout):
            if "kafka-producer-perf-test.sh" in script:
                if "--num-records 20000 " in script:
                    return PRODUCER_ZERO
                return PRODUCER
            if "kafka-consumer-perf-test.sh" in script:
                return CONSUMER
            return ""

        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(bench_run, "compose"),
            mock.patch.object(bench_run, "wait_ready"),
            mock.patch.object(bench_run, "exec_loadgen", side_effect=fake_exec),
        ):
            with self.assertRaises(ValueError):
                bench_system("jocko", self._make_args(warmup_records=20000), tmp)

    def test_raises_on_partial_produce_even_when_tool_exits_zero(self):
        def fake_exec(script, timeout):
            if "kafka-producer-perf-test.sh" in script:
                if "--num-records 20000 " in script:
                    return PRODUCER_WARMUP
                return PRODUCER_PARTIAL
            return ""

        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(bench_run, "compose"),
            mock.patch.object(bench_run, "wait_ready"),
            mock.patch.object(bench_run, "exec_loadgen", side_effect=fake_exec),
        ):
            with self.assertRaises(ValueError):
                bench_system("kafka", self._make_args(), tmp)

    def test_raises_on_zero_consume_even_when_tool_exits_zero(self):
        def fake_exec(script, timeout):
            if "kafka-producer-perf-test.sh" in script:
                return PRODUCER_WARMUP if "--num-records 20000 " in script else PRODUCER
            if "kafka-consumer-perf-test.sh" in script:
                return CONSUMER_ZERO
            return ""

        with (
            tempfile.TemporaryDirectory() as tmp,
            mock.patch.object(bench_run, "compose"),
            mock.patch.object(bench_run, "wait_ready"),
            mock.patch.object(bench_run, "exec_loadgen", side_effect=fake_exec),
        ):
            with self.assertRaises(ValueError):
                bench_system("kafka", self._make_args(), tmp)


class GitCommitIdTest(unittest.TestCase):
    def test_clean_and_dirty_commit_id(self):
        clean_runs = [
            mock.Mock(stdout="abcdef1234567890\n"),
            mock.Mock(stdout=""),
        ]
        with mock.patch.object(bench_run.subprocess, "run", side_effect=clean_runs):
            self.assertEqual(git_commit_id("/repo"), "abcdef1234567890")

        dirty_runs = [
            mock.Mock(stdout="abcdef1234567890\n"),
            mock.Mock(stdout=" M bench/run.py\n"),
        ]
        with mock.patch.object(bench_run.subprocess, "run", side_effect=dirty_runs):
            self.assertEqual(git_commit_id("/repo"), "abcdef1234567890-dirty")


class BenchConfigParityTest(unittest.TestCase):
    def test_rebalance_delay_matches_between_jocko_and_kafka(self):
        bench_dir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        toml_path = os.path.join(bench_dir, "jocko.toml")
        compose_path = os.path.join(bench_dir, "compose.yml")
        if tomllib is not None:
            with open(toml_path, "rb") as fh:
                jocko_cfg = tomllib.load(fh)
            self.assertEqual(jocko_cfg["group_initial_rebalance_delay_ms"], 0)
        with open(compose_path) as fh:
            compose_text = fh.read()
        self.assertIn('KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: "0"', compose_text)
        self.assertIn('KAFKA_LOG_SEGMENT_DELETE_DELAY_MS: "0"', compose_text)
        self.assertIn('memswap_limit: "${BENCH_MEM:-4g}"', compose_text)


if __name__ == "__main__":
    unittest.main()
