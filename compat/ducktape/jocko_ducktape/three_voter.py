"""Opt-in three-voter topology for `OffsetValidationTest.test_broker_failure`.

Upstream runs this test on two brokers with a separate KRaft controller. JockoService
embeds a Raft voter in every broker, so with two brokers the permanent loss of either
one also loses the metadata majority. This module changes only the topology:

* three combined broker/voter nodes instead of two;
* the test topic keeps one partition at replication factor 2, assigned to brokers 1
  and 2, so the broker the upstream test signals (`kafka.nodes[0]`, broker 1) is a
  replica as it is in the two-broker original.

The test method, workload, counts, timeouts, signals and assertions are upstream's.
The probe below only observes: immediately before the upstream signal it records the
quorum, controller, partition leader/ISR and group coordinator and refuses to signal
(SETUP INVALID) if the preconditions do not hold; afterwards it records process exit,
`/readyz` changes, periodic snapshots and the consumer counters upstream asserts on.
Evidence is written next to the test's Ducktape results as `three_voter_evidence.jsonl`.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from typing import Any

from ducktape.tests.test import TestContext  # type: ignore[import-not-found]
from kafkatest.services.kafka import TopicPartition  # type: ignore[import-not-found]
from kafkatest.tests import verifiable_consumer_test as vct  # type: ignore[import-not-found]
from kafkatest.tests.client import consumer_test as ct  # type: ignore[import-not-found]

from jocko_ducktape import three_voter_evidence as ev

TARGET_TEST = "test_broker_failure"
UPSTREAM_NUM_BROKERS = 2
NUM_BROKERS = 3
TOPIC = ct.OffsetValidationTest.TOPIC
UPSTREAM_TOPICS = {TOPIC: {"partitions": 1, "replication-factor": 2}}
REPLICA_ASSIGNMENT = "1:2"
EVIDENCE_FILE = "three_voter_evidence.jsonl"
KAFKA_BIN = "/opt/kafka/bin"
TOOL_TIMEOUT_SEC = 60
PRECHECK_ATTEMPTS = 3
PRECHECK_RETRY_SEC = 2.0
OBSERVE_SEC = 120.0
SNAPSHOT_INTERVAL_SEC = 5.0
READYZ_INTERVAL_SEC = 0.5
EXIT_POLL_SEC = 0.2
EXIT_WAIT_SEC = 120.0
GRACEFUL_LOG_LINE = "shutting down jocko broker gracefully"


def _signal_name(sig: Any) -> str:
    try:
        return signal.Signals(int(sig)).name
    except (TypeError, ValueError):
        return str(sig)


class _Probe:
    """Observes one upstream test instance; never changes what the test does."""

    def __init__(self, test: Any) -> None:
        self.test = test
        self.kafka = test.kafka
        self.group = test.group_id
        ctx = test.test_context
        results_dir = TestContext.results_dir(ctx, ctx.test_index)
        os.makedirs(results_dir, exist_ok=True)
        self.path = os.path.join(results_dir, EVIDENCE_FILE)
        self.params = dict(ctx.injected_args or {})
        self.lock = threading.Lock()
        self.stop = threading.Event()
        self.threads: list[threading.Thread] = []
        self.consumer: Any = None
        self.target: Any = None
        self.signalled = False
        self.kill_at: float | None = None
        self.tearing_down = False
        self.restarts_after_kill = 0

        self.orig_signal = self.kafka.signal_node
        self.orig_start_node = self.kafka.start_node
        self.orig_setup_consumer = test.setup_consumer
        self.orig_await_consumed = test.await_consumed_messages
        self.orig_teardown = test.teardown
        self.kafka.signal_node = self.signal_node
        self.kafka.start_node = self.start_node
        test.setup_consumer = self.setup_consumer
        test.await_consumed_messages = self.await_consumed_messages
        test.teardown = self.teardown

        self.emit("params", injected_args=self.params, group=self.group, topic=TOPIC,
                  topology={"brokers": NUM_BROKERS, "upstream_brokers": UPSTREAM_NUM_BROKERS,
                            "replica_assignment": REPLICA_ASSIGNMENT},
                  nodes={self.kafka.idx(n): n.account.hostname for n in self.kafka.nodes})

    # -- evidence -----------------------------------------------------------------------
    def emit(self, phase: str, **data: Any) -> None:
        now = time.time()
        rec = {"phase": phase, "wall": now,
               "iso": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(now)) + f".{int(now % 1 * 1000):03d}Z",
               "since_kill": round(time.monotonic() - self.kill_at, 3) if self.kill_at else None, **data}
        line = json.dumps(rec, default=str)
        with self.lock, open(self.path, "a", encoding="utf-8") as f:
            f.write(line + "\n")

    def _tool(self, *args: str) -> dict[str, Any]:
        t0 = time.monotonic()
        try:
            proc = subprocess.run([f"{KAFKA_BIN}/{args[0]}", *args[1:]], capture_output=True, text=True,
                                  timeout=TOOL_TIMEOUT_SEC, check=False)
            out, rc = proc.stdout + proc.stderr, proc.returncode
        except subprocess.TimeoutExpired:
            out, rc = f"<timeout after {TOOL_TIMEOUT_SEC}s>", None
        return {"rc": rc, "seconds": round(time.monotonic() - t0, 2), "output": out}

    def _readyz(self, node: Any) -> str | None:
        url = f"http://{node.account.hostname}:{self.kafka.METRICS_PORT}/readyz"
        try:
            with urllib.request.urlopen(url, timeout=1) as resp:  # noqa: S310 - private test network
                return resp.read().decode()
        except Exception as exc:  # noqa: BLE001
            return f"<unreachable: {type(exc).__name__}>"

    def snapshot(self, offline: list[Any]) -> dict[str, Any]:
        live = [n for n in self.kafka.nodes if n not in offline]
        bs = self.kafka.bootstrap_servers(offline_nodes=offline)
        calls = {
            "quorum_status": ("kafka-metadata-quorum.sh", "--bootstrap-server", bs, "describe", "--status"),
            "quorum_replication": ("kafka-metadata-quorum.sh", "--bootstrap-server", bs, "describe", "--replication"),
            "topic": ("kafka-topics.sh", "--bootstrap-server", bs, "--describe", "--topic", TOPIC),
            "group_state": ("kafka-consumer-groups.sh", "--bootstrap-server", bs, "--describe",
                            "--group", self.group, "--state"),
            "group_offsets": ("kafka-consumer-groups.sh", "--bootstrap-server", bs, "--describe",
                              "--group", self.group),
            # Member epochs with current and target assignments (KIP-848 groups).
            "group_members": ("kafka-consumer-groups.sh", "--bootstrap-server", bs, "--describe",
                              "--group", self.group, "--members", "--verbose"),
        }
        t0 = time.monotonic()
        with ThreadPoolExecutor(max_workers=len(calls)) as pool:
            futures = {k: pool.submit(self._tool, *v) for k, v in calls.items()}
            snap: dict[str, Any] = {k: f.result() for k, f in futures.items()}
        snap["readyz"] = {str(self.kafka.idx(n)): (self._readyz(n) if n in live else None)
                          for n in self.kafka.nodes}
        snap["seconds"] = round(time.monotonic() - t0, 2)
        snap["summary"] = ev.summarize_snapshot(snap, self.group, TOPIC)
        return snap

    def counters(self) -> dict[str, Any]:
        c = self.consumer
        if c is None:
            return {}
        tp = TopicPartition(TOPIC, 0)
        return {"num_rebalances": c.num_rebalances(), "total_consumed": c.total_consumed(),
                "position": c.current_position(tp), "last_commit": c.last_commit(tp)}

    # -- wrapped upstream calls -------------------------------------------------------------
    def setup_consumer(self, *args: Any, **kwargs: Any) -> Any:
        consumer = self.orig_setup_consumer(*args, **kwargs)
        self.consumer = consumer
        orig_stop_all = consumer.stop_all

        def stop_all() -> Any:
            t0 = time.monotonic()
            error = None
            try:
                return orig_stop_all()
            except BaseException as exc:
                error = repr(exc)
                raise
            finally:
                self.emit("consumer_stop_all", seconds=round(time.monotonic() - t0, 2), error=error,
                          **self.counters())

        consumer.stop_all = stop_all
        return consumer

    def await_consumed_messages(self, consumer: Any, min_messages: int = 1) -> Any:
        if self.kill_at is None:
            return self.orig_await_consumed(consumer, min_messages=min_messages)
        before, t0, error = consumer.total_consumed(), time.monotonic(), None
        try:
            return self.orig_await_consumed(consumer, min_messages=min_messages)
        except BaseException as exc:
            error = repr(exc)
            raise
        finally:
            # Upstream compares the rebalance count right after this wait.
            self.emit("await_consumed", min_messages=min_messages, consumed_before=before,
                      consumed_after=consumer.total_consumed(),
                      seconds=round(time.monotonic() - t0, 2), error=error, counters=self.counters())

    def start_node(self, node: Any, *args: Any, **kwargs: Any) -> Any:
        if self.kill_at is not None and not self.tearing_down:
            self.restarts_after_kill += 1
            self.emit("start_node_after_kill", broker=self.kafka.idx(node))
        return self.orig_start_node(node, *args, **kwargs)

    def signal_node(self, node: Any, sig: Any = signal.SIGTERM) -> Any:
        if self.signalled or self.tearing_down:
            self.emit("signal", broker=self.kafka.idx(node), signal=_signal_name(sig),
                      during="teardown" if self.tearing_down else "test")
            return self.orig_signal(node, sig)
        self.signalled = True
        tid = self.kafka.idx(node)
        expected = "SIGTERM" if self.params.get("clean_shutdown") else "SIGKILL"
        before = self.counters()
        checks: dict[str, Any] = {}
        for attempt in range(1, PRECHECK_ATTEMPTS + 1):
            snap = self.snapshot(offline=[])
            checks = ev.precheck(snap["summary"], target_id=tid, target_is_first_node=node is self.kafka.nodes[0],
                                 signal_name=_signal_name(sig), expected_signal=expected)
            self.emit("before_kill", attempt=attempt, target=tid, signal=_signal_name(sig),
                      expected_signal=expected, counters=before, checks=checks, **snap)
            if checks["valid"]:
                break
            time.sleep(PRECHECK_RETRY_SEC)
        if not checks["valid"]:
            raise RuntimeError(f"{ev.SETUP_INVALID} (broker not signalled): {'; '.join(checks['reasons'])}")

        self.target = node
        pids = self.kafka.pids(node)
        self.kill_at = time.monotonic()
        self.emit("kill", target=tid, host=node.account.hostname, signal=_signal_name(sig), pids=pids,
                  mode="clean shutdown (SIGTERM)" if sig == signal.SIGTERM else "hard kill (SIGKILL)",
                  counters=self.counters())
        result = self.orig_signal(node, sig)
        self.emit("signalled", target=tid)
        for fn in (self._watch_exit, self._watch_readyz, self._watch_snapshots):
            t = threading.Thread(target=fn, args=(node,), daemon=True, name=f"three-voter-{fn.__name__}")
            t.start()
            self.threads.append(t)
        return result

    def teardown(self) -> Any:
        self.tearing_down = True
        self.stop.set()
        for t in self.threads:
            t.join(timeout=TOOL_TIMEOUT_SEC + 10)
        try:
            snap = self.snapshot(offline=[self.target] if self.target is not None else [])
            self.emit("final", counters=self.counters(), restarts_after_kill=self.restarts_after_kill,
                      target_pids=self.kafka.pids(self.target) if self.target is not None else None, **snap)
        except Exception as exc:  # noqa: BLE001
            self.emit("final_error", error=repr(exc))
        return self.orig_teardown()

    # -- observers after the signal ---------------------------------------------------------
    def _observing(self) -> bool:
        return not self.stop.is_set() and self.kill_at is not None and \
            time.monotonic() - self.kill_at < OBSERVE_SEC

    def _watch_exit(self, node: Any) -> None:
        deadline = time.monotonic() + EXIT_WAIT_SEC
        while time.monotonic() < deadline:
            if not self.kafka.pids(node):
                exited = round(time.monotonic() - (self.kill_at or 0.0), 3)
                graceful = "".join(node.account.ssh_capture(
                    f"grep -c '{GRACEFUL_LOG_LINE}' {self.kafka.STDOUT_STDERR_CAPTURE} || true",
                    allow_fail=True)).strip()
                self.emit("process_exit", target=self.kafka.idx(node), seconds_after_signal=exited,
                          graceful_shutdown_log_lines=int(graceful) if graceful.isdigit() else graceful)
                return
            time.sleep(EXIT_POLL_SEC)
        self.emit("process_exit_timeout", target=self.kafka.idx(node), seconds=EXIT_WAIT_SEC,
                  pids=self.kafka.pids(node))

    def _watch_readyz(self, target: Any) -> None:
        last: dict[str, Any] = {}
        while self._observing():
            for node in self.kafka.nodes:
                raw = self._readyz(node)
                rz = ev.parse_readyz(raw)
                key = str(self.kafka.idx(node))
                state = ({k: rz.get(k) for k in ("status", "controller_id", "live_brokers", "raft_term")}
                         if rz else {"unreachable": raw})
                if last.get(key) != state:
                    last[key] = state
                    self.emit("readyz", broker=int(key), target=node is target, **state)
            self.stop.wait(READYZ_INTERVAL_SEC)

    def _watch_snapshots(self, target: Any) -> None:
        n = 0
        while self._observing():
            snap = self.snapshot(offline=[target])
            self.emit("after_kill", n=n, counters=self.counters(), **snap)
            n += 1
            self.stop.wait(SNAPSHOT_INTERVAL_SEC)


def install_three_voter_topology() -> None:
    """Run `OffsetValidationTest.test_broker_failure` on three combined voters."""
    orig_init = vct.VerifiableConsumerTest.__init__
    if getattr(orig_init, "_jocko_three_voter", False):
        return

    def __init__(self, test_context, *args, **kwargs):  # noqa: N807
        selected = type(self) is ct.OffsetValidationTest and \
            getattr(test_context.function, "__name__", None) == TARGET_TEST
        if selected:
            if kwargs.get("num_brokers") != UPSTREAM_NUM_BROKERS or kwargs.get("topics") != UPSTREAM_TOPICS:
                raise RuntimeError(f"{ev.SETUP_INVALID}: upstream OffsetValidationTest topology changed: "
                                   f"num_brokers={kwargs.get('num_brokers')} topics={kwargs.get('topics')}")
            kwargs["num_brokers"] = NUM_BROKERS
            kwargs["topics"] = {TOPIC: {"replica-assignment": REPLICA_ASSIGNMENT}}
        orig_init(self, test_context, *args, **kwargs)
        if selected:
            self._jocko_three_voter_probe = _Probe(self)

    __init__._jocko_three_voter = True  # type: ignore[attr-defined]
    vct.VerifiableConsumerTest.__init__ = __init__
