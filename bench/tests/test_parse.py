import os
import sys
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from run import median_row, parse_consumer_perf, parse_producer_perf  # noqa: E402

PRODUCER = """\
10000 records sent, 1996.0 records/sec (1.90 MB/sec), 1.1 ms avg latency, 20.0 ms max latency, 1 ms 50th, 2 ms 95th, 3 ms 99th, 4 ms 99.9th.
200000 records sent, 52341.203 records/sec (49.90 MB/sec), 4.32 ms avg latency, 128.00 ms max latency, 3 ms 50th, 9 ms 95th, 21 ms 99th, 87 ms 99.9th.
"""

CONSUMER = """\
start.time, end.time, data.consumed.in.MB, MB.sec, data.consumed.in.nMsg, nMsg.sec, rebalance.time.ms, fetch.time.ms, fetch.MB.sec, fetch.nMsg.sec
2026-01-01 00:00:00:000, 2026-01-01 00:00:03:500, 200.0000, 57.1429, 200000, 57142.8571, 301, 3199, 62.5000, 62500.0000
"""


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

    def test_missing_row_raises(self):
        with self.assertRaises(ValueError):
            parse_consumer_perf("start.time, end.time\n")


class MedianRowTest(unittest.TestCase):
    def test_picks_middle_by_throughput(self):
        rows = [
            {"records_per_sec": 30.0},
            {"records_per_sec": 10.0},
            {"records_per_sec": 20.0},
        ]
        self.assertEqual(median_row(rows)["records_per_sec"], 20.0)


if __name__ == "__main__":
    unittest.main()
