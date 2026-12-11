"""Host-side tests for the three-voter runner selection, evidence parsers and report.

Run with `make ducktape-harness-test`; needs only the Python standard library.
"""

from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

HERE = Path(__file__).resolve().parent.parent


def load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


run = load("ducktape_run", HERE / "run.py")
ev = load("three_voter_evidence", HERE / "jocko_ducktape" / "three_voter_evidence.py")
report = load("three_voter_report", HERE / "three_voter_report.py")

STATUS = """ClusterId:              abc
LeaderId:               1
LeaderEpoch:            1
HighWatermark:          362
CurrentVoters:          [{"id": 1, "directoryId": null}, {"id": 2, "directoryId": null}, {"id": 3, "directoryId": null}]
CurrentObservers:       []
"""
REPLICATION = """NodeId\tDirectoryId           \tLogEndOffset\tLag\tLastFetchTimestamp\tLastCaughtUpTimestamp\tStatus  \t
1     \tAAAAAAAAAAAAAAAAAAAAAA\t532         \t0  \t-1                \t-1                   \tLeader  \t
2     \tAAAAAAAAAAAAAAAAAAAAAA\t532         \t0  \t-1                \t-1                   \tFollower\t
3     \tAAAAAAAAAAAAAAAAAAAAAA\t532         \t0  \t-1                \t-1                   \tFollower\t
"""
TOPIC = ("Topic: test_topic\tTopicId: x\tPartitionCount: 1\tReplicationFactor: 2\tConfigs: \n"
         "\tTopic: test_topic\tPartition: 0\tLeader: 1\tReplicas: 1,2\tIsr: 1,2\tElr: \tLastKnownElr: \n")
GROUP_STATE = ("\nGROUP           COORDINATOR (ID)          ASSIGNMENT-STRATEGY  STATE                #MEMBERS\n"
               "test_group_id   ducker01:9092  (1)        range                Stable               3\n")
GROUP_OFFSETS = ("\nGROUP           TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG  CONSUMER-ID\n"
                 "test_group_id   test_topic      0          3739            3745            6    consumer-1\n")
READY = '{"broker_id":%d,"controller_id":1,"live_brokers":3,"raft_term":1,"status":"ok"}'


def snapshot(**overrides):
    snap = {
        "quorum_status": {"output": STATUS}, "quorum_replication": {"output": REPLICATION},
        "topic": {"output": TOPIC}, "group_state": {"output": GROUP_STATE},
        "group_offsets": {"output": GROUP_OFFSETS},
        "readyz": {str(i): READY % i for i in (1, 2, 3)},
    }
    snap.update(overrides)
    return snap


class SuiteSelectionTest(unittest.TestCase):
    def test_three_voter_matrix_matches_the_two_voter_matrix(self):
        two = [c for c in run.SUITES["consumer"] if c["spec"].endswith("test_broker_failure")]
        three = run.OPT_IN_SUITES["broker_failure_three_voter"]
        self.assertEqual(len(three), 12)
        self.assertEqual([c["parameters"] for c in three], [c["parameters"] for c in two])
        self.assertEqual({c["spec"] for c in three}, {c["spec"] for c in two})
        self.assertTrue(all(c["topology"] == run.THREE_VOTER and c["fresh_cluster"] for c in three))
        combos = {(p["clean_shutdown"], p["enable_autocommit"], p["use_new_coordinator"],
                   p.get("group_protocol")) for p in (c["parameters"] for c in three)}
        self.assertEqual(len(combos), 12)

    def test_default_suites_are_unchanged(self):
        self.assertNotIn("broker_failure_three_voter", run.SUITES)
        for items in run.SUITES.values():
            for item in items:
                self.assertNotIn("topology", item)
                self.assertNotIn("fresh_cluster", item)
        self.assertEqual(sum(len(v) for v in run.SUITES.values()), 39)
        self.assertEqual(run.BOOTSTRAPS[None], "/opt/jocko-ducktape/jocko_ducktape/bootstrap.py")


class EvidenceParserTest(unittest.TestCase):
    def test_parsers(self):
        self.assertEqual(ev.parse_quorum_status(STATUS),
                         {"leader_id": 1, "leader_epoch": 1, "voters": [1, 2, 3], "observers": []})
        self.assertEqual(ev.parse_quorum_replication(REPLICATION),
                         {"voters": [1, 2, 3], "observers": [], "leaders": [1]})
        self.assertEqual(ev.parse_partition(TOPIC), {"leader": 1, "replicas": [1, 2], "isr": [1, 2]})
        self.assertEqual(ev.parse_partition(TOPIC.replace("Leader: 1", "Leader: none")
                                            .replace("Isr: 1,2", "Isr: ")),
                         {"leader": None, "replicas": [1, 2], "isr": []})
        self.assertEqual(ev.parse_group_state(GROUP_STATE, "test_group_id"),
                         {"coordinator": 1, "state": "Stable", "members": 3})
        self.assertEqual(ev.parse_group_offset(GROUP_OFFSETS, "test_group_id", "test_topic"),
                         {"committed": 3739, "log_end": 3745, "lag": 6})
        self.assertIsNone(ev.parse_readyz("<unreachable: URLError>"))

    def check(self, snap, **kw):
        args = {"target_id": 1, "target_is_first_node": True, "signal_name": "SIGKILL",
                "expected_signal": "SIGKILL", **kw}
        return ev.precheck(ev.summarize_snapshot(snap, "test_group_id", "test_topic"), **args)

    def test_precheck_accepts_the_required_topology(self):
        self.assertEqual(self.check(snapshot()), {"valid": True, "reasons": []})

    def test_precheck_rejects_each_violation(self):
        two_voters = STATUS.replace(', {"id": 3, "directoryId": null}', "")
        observer = "Observer".join(REPLICATION.rsplit("Follower", 1))  # node 3 becomes an observer
        cases = {
            "current_voters": snapshot(quorum_status={"output": two_voters}),
            "replication_observers": snapshot(quorum_replication={"output": observer}),
            "ISR [2] differs": snapshot(topic={"output": TOPIC.replace("Isr: 1,2", "Isr: 2")}),
            "replication factor 2": snapshot(topic={"output": TOPIC.replace("Replicas: 1,2", "Replicas: 1,2,3")
                                                    .replace("Isr: 1,2", "Isr: 1,2,3")}),
            "/readyz": snapshot(readyz={"1": READY % 1, "2": None, "3": READY % 3}),
        }
        for needle, snap in cases.items():
            with self.subTest(needle):
                result = self.check(snap)
                self.assertFalse(result["valid"])
                self.assertTrue(any(needle in r for r in result["reasons"]), result["reasons"])
        self.assertFalse(self.check(snapshot(), target_id=2)["valid"])
        self.assertFalse(self.check(snapshot(), target_is_first_node=False)["valid"])
        self.assertFalse(self.check(snapshot(), signal_name="SIGTERM")["valid"])


class ReportTest(unittest.TestCase):
    def test_collects_a_case_row(self):
        params = {"clean_shutdown": True, "enable_autocommit": False, "metadata_quorum": "ISOLATED_KRAFT",
                  "use_new_coordinator": True, "group_protocol": "consumer"}
        pre_summary = ev.summarize_snapshot(snapshot(), "test_group_id", "test_topic")
        after_topic = TOPIC.replace("Leader: 1", "Leader: 2").replace("Isr: 1,2", "Isr: 2")
        final_summary = ev.summarize_snapshot(
            snapshot(quorum_status={"output": STATUS.replace("LeaderId:               1",
                                                              "LeaderId:               3")},
                     topic={"output": after_topic},
                     group_state={"output": GROUP_STATE.replace("(1)", "(3)")}),
            "test_group_id", "test_topic")
        events = [
            {"phase": "before_kill", "since_kill": None, "attempt": 1, "target": 1, "signal": "SIGTERM",
             "expected_signal": "SIGTERM", "checks": {"valid": True, "reasons": []},
             "counters": {"num_rebalances": 1}, "summary": pre_summary},
            {"phase": "kill", "since_kill": 0.0, "target": 1, "signal": "SIGTERM", "iso": "t",
             "wall": 1000.0, "counters": {"total_consumed": 0}},
            {"phase": "readyz", "since_kill": 0.4, "broker": 1, "target": True, "unreachable": "<x>"},
            {"phase": "readyz", "since_kill": 1.5, "broker": 2, "target": False, "status": "ok",
             "controller_id": 3, "live_brokers": 2, "raft_term": 2},
            {"phase": "after_kill", "since_kill": 6.0, "summary": final_summary},
            {"phase": "process_exit", "since_kill": 0.6, "seconds_after_signal": 0.6,
             "graceful_shutdown_log_lines": 1},
            {"phase": "await_consumed", "since_kill": 3.0, "seconds": 3.0, "consumed_before": 10,
             "consumed_after": 1010, "error": None},
            {"phase": "consumer_stop_all", "since_kill": 4.0, "wall": 1004.0, "seconds": 1.4, "error": None,
             "num_rebalances": 1, "total_consumed": 7608, "position": 7608, "last_commit": 7608},
            {"phase": "final", "since_kill": 9.0, "restarts_after_kill": 0, "target_pids": [],
             "counters": {}, "summary": final_summary},
        ]
        with tempfile.TemporaryDirectory() as tmp:
            case_dir = Path(tmp) / "001"
            nested = case_dir / "ducktape" / "session" / "OffsetValidationTest" / "1"
            nested.mkdir(parents=True)
            (nested / "three_voter_evidence.jsonl").write_text("".join(json.dumps(e) + "\n" for e in events))
            p0 = [{"topic": "test_topic", "partition": 0}]
            stdout = {  # timestamps in ms; the signal is at 1000 s and stop_all starts at 1002.6 s
                "ducker04": [{"name": "startup_complete", "timestamp": 996_000},
                             {"name": "partitions_assigned", "timestamp": 996_200, "partitions": p0},
                             {"name": "partitions_revoked", "timestamp": 1_001_500, "partitions": p0}],
                "ducker05": [{"name": "startup_complete", "timestamp": 996_100},
                             {"name": "partitions_assigned", "timestamp": 996_300, "partitions": []},
                             {"name": "partitions_assigned", "timestamp": 1_001_520, "partitions": p0},
                             {"name": "partitions_revoked", "timestamp": 1_003_000, "partitions": p0}],
            }
            for node, lines in stdout.items():
                d = nested / "VerifiableConsumer-0-1" / node
                d.mkdir(parents=True)
                (d / "verifiable_consumer.stdout").write_text(
                    "".join(json.dumps(e) + "\n" for e in lines) + "not json\n")
            (case_dir / "item.json").write_text(json.dumps({
                "index": 1, "topology": "three_voter", "parameters": params,
                "results": [{"status": "PASS", "duration_s": 42.5, "summary": ""}]}))
            rows = report.collect(tmp)
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row["result"], "PASS")
        self.assertEqual(row["coordinator"], "new coordinator / consumer")
        self.assertEqual((row["voters_before"], row["controller_before"], row["controller_after"]), ([1, 2, 3], 1, 3))
        self.assertEqual((row["leader_before"], row["isr_before"], row["leader_after"], row["isr_after"]),
                         (1, [1, 2], 2, [2]))
        self.assertEqual((row["coordinator_before"], row["coordinator_after"]), (1, 3))
        self.assertEqual((row["rebalances_before"], row["rebalances_after"]), (1, 1))
        self.assertEqual((row["position"], row["total_consumed"], row["last_commit"]), (7608, 7608, 7608))
        self.assertEqual((row["controller_changed_s"], row["leader_changed_s"], row["target_unreachable_s"]),
                         (1.5, 6.0, 0.4))
        self.assertEqual(row["await_consumed"], 1000)
        self.assertTrue(row["last_commit_checked"])
        self.assertEqual(row["consumed_at_kill"], 0)
        self.assertEqual(row["consumers_started_s_before_kill"], 4.0)
        self.assertEqual([(m["t"], m["node"], m["event"]) for m in row["assignment_changes_before_kill"]],
                         [(-3.8, "ducker04", "partitions_assigned")])
        self.assertEqual([(m["t"], m["node"], m["event"]) for m in row["assignment_changes_after_kill"]],
                         [(1.5, "ducker04", "partitions_revoked"), (1.52, "ducker05", "partitions_assigned")])
        table = report.render_markdown(rows)
        self.assertIn("clean (SIGTERM)", table)
        self.assertIn("7608 = 7608 = 7608", table)
        self.assertIn("| 0 | +1.5 | 1 → 1 |", table)
        self.assertIn("Totals: 1 PASS", table)

    def test_setup_invalid_label(self):
        row = report.case_row({"parameters": {"clean_shutdown": False}, "results": [
            {"status": "SETUP_INVALID", "duration_s": 1.0,
             "summary": "RuntimeError('SETUP INVALID (broker not signalled): ISR [2] differs')"}]}, [])
        self.assertEqual(row["result"], "SETUP INVALID")
        self.assertIn("SETUP INVALID", row["cause"])
        self.assertIn("| not reached |", report.render_markdown([row]))
        self.assertIn("Totals: 1 SETUP INVALID", report.render_markdown([row]))


if __name__ == "__main__":
    unittest.main()
