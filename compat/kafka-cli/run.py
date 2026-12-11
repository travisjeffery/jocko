#!/usr/bin/env python3
"""Official Apache Kafka 4.0 CLI and verifiable-client compatibility suite against a 3-node Jocko cluster."""

from __future__ import annotations

import argparse
import csv
import io
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any, Callable

KAFKA_VERSION = "4.0.2"
KAFKA_IMAGE = (
    "docker.io/apache/kafka:4.0.2@"
    "sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f"
)
PROJECT_NAME = f"jocko-compat-cli-{os.getpid()}"
JOCKO_IMAGE = os.environ.get("JOCKO_COMPAT_IMAGE", "jocko-compat-jocko:latest")
BOOTSTRAP = "jocko-1:9092,jocko-2:9092,jocko-3:9092"
KAFKA_BIN = "/opt/kafka/bin"

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
COMPOSE_FILE = SCRIPT_DIR / "docker-compose.yml"


class TestFailure(Exception):
    """Raised when a test assertion fails."""


class TestSkip(Exception):
    """Raised when a test case is skipped with an explicit cause."""


@dataclass
class CaseResult:
    name: str
    tool: str
    protocol: str
    status: str  # PASS | FAIL | SKIP
    duration_s: float
    detail: str


class Harness:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.env = os.environ.copy()
        self.env["JOCKO_COMPAT_IMAGE"] = JOCKO_IMAGE
        self.env["PODMAN_COMPOSE_WARNING_LOGS"] = "false"
        self.acked_verifiable_values: set[str] = set()
        self.acked_verifiable_count: int = 0

    def compose(
        self, *cmd_args: str, timeout: int = 120, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        cmd = [
            "docker",
            "compose",
            "-p",
            PROJECT_NAME,
            "-f",
            str(COMPOSE_FILE),
            *cmd_args,
        ]
        proc = subprocess.run(
            cmd,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        if check and proc.returncode != 0:
            raise RuntimeError(
                f"Command failed ({proc.returncode}): {' '.join(cmd)}\n"
                f"stdout:\n{proc.stdout}\nstderr:\n{proc.stderr}"
            )
        return proc

    def build_jocko_image(self) -> None:
        cmd = ["docker", "build", "-t", JOCKO_IMAGE]
        if self.args.build_jobs:
            cmd.extend(["--build-arg", f"CARGO_BUILD_JOBS={self.args.build_jobs}"])
        cmd.append(str(REPO_ROOT))
        print(f"[harness] Building Jocko image {JOCKO_IMAGE} ...", flush=True)
        proc = subprocess.run(cmd, env=self.env, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"docker build failed with exit code {proc.returncode}")

    def up(self) -> None:
        print("[harness] Starting 3-node Jocko cluster + Apache Kafka 4.0.2 tools ...", flush=True)
        self.compose("up", "-d", "--wait", timeout=180)
        self.wait_for_cluster(timeout=60)

    def down(self) -> None:
        self.compose("down", "-v", timeout=120)

    def dump_broker_logs(self) -> None:
        for svc in ("jocko-1", "jocko-2", "jocko-3"):
            proc = self.compose("logs", "--tail", "80", svc, check=False)
            print(f"\n--- {svc} logs (tail 80) ---\n{proc.stdout}{proc.stderr}", flush=True)

    def wait_for_cluster(self, timeout: int = 60) -> None:
        deadline = time.monotonic() + timeout
        last_err = ""
        while time.monotonic() < deadline:
            ready_nodes = 0
            controllers: set[Any] = set()
            for svc in ("jocko-1", "jocko-2", "jocko-3"):
                proc = self.compose(
                    "exec", "-T", svc, "curl", "-sf", "http://127.0.0.1:9095/readyz",
                    timeout=10,
                    check=False,
                )
                if proc.returncode != 0:
                    last_err = f"{svc}: {proc.stderr.strip()}"
                    continue
                try:
                    data = json.loads(proc.stdout)
                except json.JSONDecodeError as exc:
                    last_err = f"{svc}: invalid JSON {exc}"
                    continue
                if (
                    data.get("status") == "ok"
                    and int(data.get("live_brokers", 0)) >= 3
                    and data.get("controller_id") in (1, 2, 3)
                ):
                    ready_nodes += 1
                    controllers.add(data["controller_id"])
                else:
                    last_err = f"{svc}: {data}"
            if ready_nodes == 3 and len(controllers) == 1:
                print(
                    f"[harness] 3-node Jocko cluster ready (controller_id={next(iter(controllers))})",
                    flush=True,
                )
                return
            time.sleep(0.5)
        raise RuntimeError(f"Timed out waiting for 3-node Jocko cluster: {last_err}")

    def kafka_exec(
        self,
        cmd_args: list[str],
        *,
        timeout: int = 60,
        stdin_text: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        cmd = [
            "docker",
            "compose",
            "-p",
            PROJECT_NAME,
            "-f",
            str(COMPOSE_FILE),
            "exec",
            "-T",
            "kafka-tools",
            *cmd_args,
        ]
        try:
            return subprocess.run(
                cmd,
                env=self.env,
                input=stdin_text,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            out = exc.stdout.decode() if isinstance(exc.stdout, bytes) else (exc.stdout or "")
            err = exc.stderr.decode() if isinstance(exc.stderr, bytes) else (exc.stderr or "")
            raise TestFailure(
                f"Timed out after {timeout}s running {' '.join(cmd_args)}\n"
                f"stdout: {out[-500:]}\nstderr: {err[-500:]}"
            ) from exc

    def kafka_tool(
        self,
        script: str,
        tool_args: list[str],
        *,
        timeout: int = 60,
        stdin_text: str | None = None,
    ) -> subprocess.CompletedProcess[str]:
        return self.kafka_exec(
            [f"{KAFKA_BIN}/{script}", *tool_args],
            timeout=timeout,
            stdin_text=stdin_text,
        )

    def write_container_file(self, path: str, content: str) -> None:
        proc = self.kafka_exec(
            ["sh", "-c", 'cat > "$1"', "_", path],
            timeout=15,
            stdin_text=content,
        )
        if proc.returncode != 0:
            raise TestFailure(f"Failed to write {path} in container: {proc.stderr}")

    def start_background_kafka_tool(
        self, script: str, tool_args: list[str]
    ) -> subprocess.Popen[str]:
        cmd = [
            "docker",
            "compose",
            "-p",
            PROJECT_NAME,
            "-f",
            str(COMPOSE_FILE),
            "exec",
            "-T",
            "kafka-tools",
            "sh", "-ec", 'echo $$ > /tmp/live-consumer.pid; exec "$@"', "_",
            f"{KAFKA_BIN}/{script}",
            *tool_args,
        ]
        return subprocess.Popen(
            cmd,
            env=self.env,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

    @staticmethod
    def assert_ok(proc: subprocess.CompletedProcess[str], context: str) -> None:
        if proc.returncode != 0:
            combined = "\n".join(
                part.strip()
                for part in (proc.stdout, proc.stderr)
                if part and part.strip()
            )
            lines = [
                ln
                for ln in combined.splitlines()
                if "Executing external compose provider" not in ln
                and not ln.startswith("Error: executing /usr/lib/docker/cli-plugins/")
            ]
            detail = "\n".join(lines).strip()
            if len(detail) > 1200:
                detail = detail[:1200] + " ..."
            raise TestFailure(f"{context} failed (exit {proc.returncode}): {detail}")

    @staticmethod
    def parse_topic_describe(output: str) -> dict[str, Any]:
        header: dict[str, Any] = {}
        partitions: list[dict[str, Any]] = []
        for raw_line in output.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            if line.startswith("Topic:") and "PartitionCount:" in line:
                for token in raw_line.strip().split("\t"):
                    if ":" in token:
                        k, v = token.split(":", 1)
                        header[k.strip()] = v.strip()
            elif "Partition:" in line and "Leader:" in line:
                part: dict[str, Any] = {}
                for token in raw_line.strip().split("\t"):
                    if ":" in token:
                        k, v = token.split(":", 1)
                        part[k.strip()] = v.strip()
                partitions.append(
                    {
                        "partition": int(part["Partition"]),
                        "leader": int(part["Leader"]),
                        "replicas": [int(x) for x in part["Replicas"].split(",") if x],
                        "isr": [int(x) for x in part["Isr"].split(",") if x],
                    }
                )
        if not header:
            raise TestFailure(f"Could not parse kafka-topics --describe header:\n{output}")
        return {
            "topic": header.get("Topic"),
            "topic_id": header.get("TopicId"),
            "partition_count": int(header["PartitionCount"]),
            "replication_factor": int(header["ReplicationFactor"]),
            "configs": header.get("Configs", ""),
            "partitions": sorted(partitions, key=lambda p: p["partition"]),
        }

    @staticmethod
    def parse_json_lines(output: str) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        for line in output.splitlines():
            line = line.strip()
            if not line.startswith("{"):
                continue
            try:
                obj = json.loads(line)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict):
                events.append(obj)
        return events

    @staticmethod
    def parse_table(output: str, required_headers: set[str]) -> list[dict[str, str]]:
        lines = [ln for ln in output.splitlines() if ln.strip()]
        header_idx = None
        headers: list[str] = []
        tab_mode = False
        for i, ln in enumerate(lines):
            if "\t" in ln:
                cols = [c.strip() for c in ln.split("\t") if c.strip()]
                if required_headers.issubset(set(cols)):
                    header_idx = i
                    headers = cols
                    tab_mode = True
                    break
            cols = re.split(r"\s+", ln.strip())
            if required_headers.issubset(set(cols)):
                header_idx = i
                headers = cols
                break
        if header_idx is None:
            raise TestFailure(
                f"Expected table headers {sorted(required_headers)} not found in:\n{output}"
            )
        rows: list[dict[str, str]] = []
        for ln in lines[header_idx + 1 :]:
            if tab_mode and "\t" in ln:
                raw_cols = [c.strip() for c in ln.split("\t")]
                if len(raw_cols) < len(headers):
                    raw_cols.extend([""] * (len(headers) - len(raw_cols)))
                cols = raw_cols[: len(headers)]
            else:
                cols = re.split(r"\s+", ln.strip(), maxsplit=len(headers) - 1)
                if len(cols) < len(headers):
                    continue
            if any(cols):
                rows.append(dict(zip(headers, cols)))
        return rows

    def ensure_topic(
        self,
        topic: str,
        *,
        partitions: int = 3,
        rf: int = 3,
        configs: list[str] | None = None,
    ) -> None:
        args = [
            "--bootstrap-server",
            BOOTSTRAP,
            "--create",
            "--if-not-exists",
            "--topic",
            topic,
            "--partitions",
            str(partitions),
            "--replication-factor",
            str(rf),
        ]
        for cfg in configs or []:
            args.extend(["--config", cfg])
        proc = self.kafka_tool("kafka-topics.sh", args)
        self.assert_ok(proc, f"create topic {topic}")

    # ------------------------------------------------------------------
    # Test Cases (15 named tools + classic & KIP-848 consumer coverage)
    # ------------------------------------------------------------------

    def test_kafka_topics(self) -> str:
        topic = "compat-topics-t1"
        proc = self.kafka_tool(
            "kafka-topics.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--create",
                "--topic",
                topic,
                "--partitions",
                "3",
                "--replication-factor",
                "3",
                "--config",
                "retention.ms=86400000",
            ],
        )
        self.assert_ok(proc, "kafka-topics --create")

        proc_list = self.kafka_tool(
            "kafka-topics.sh", ["--bootstrap-server", BOOTSTRAP, "--list"]
        )
        self.assert_ok(proc_list, "kafka-topics --list")
        topics = [ln.strip() for ln in proc_list.stdout.splitlines() if ln.strip()]
        if topic not in topics:
            raise TestFailure(f"Topic {topic} missing from --list: {topics}")

        proc_desc = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--topic", topic],
        )
        self.assert_ok(proc_desc, "kafka-topics --describe")
        info = self.parse_topic_describe(proc_desc.stdout)
        if info["partition_count"] != 3 or info["replication_factor"] != 3:
            raise TestFailure(f"Unexpected topic metadata: {info}")
        if "retention.ms=86400000" not in info["configs"]:
            raise TestFailure(f"Expected retention.ms=86400000 in configs: {info['configs']}")
        if len(info["partitions"]) != 3:
            raise TestFailure(f"Expected 3 partition entries, got {len(info['partitions'])}")
        for p in info["partitions"]:
            if p["leader"] not in (1, 2, 3) or len(p["replicas"]) != 3 or len(p["isr"]) != 3:
                raise TestFailure(f"Partition not fully replicated/in-sync: {p}")

        proc_alter = self.kafka_tool(
            "kafka-topics.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--topic",
                topic,
                "--partitions",
                "6",
            ],
        )
        self.assert_ok(proc_alter, "kafka-topics --alter --partitions 6")

        proc_desc2 = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--topic", topic],
        )
        self.assert_ok(proc_desc2, "kafka-topics --describe after alter")
        info2 = self.parse_topic_describe(proc_desc2.stdout)
        if info2["partition_count"] != 6 or len(info2["partitions"]) != 6:
            raise TestFailure(f"Expected 6 partitions after alter, got: {info2}")

        proc_del = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--delete", "--topic", topic],
        )
        self.assert_ok(proc_del, "kafka-topics --delete")

        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            p = self.kafka_tool("kafka-topics.sh", ["--bootstrap-server", BOOTSTRAP, "--list"])
            self.assert_ok(p, "kafka-topics --list after delete")
            if topic not in [ln.strip() for ln in p.stdout.splitlines() if ln.strip()]:
                return "create(3p/RF=3+config), list, describe, alter(->6p), delete verified"
            time.sleep(0.3)
        raise TestFailure(f"Topic {topic} still listed after delete")

    def test_kafka_configs(self) -> str:
        topic = "compat-configs-t1"
        self.ensure_topic(topic, partitions=3, rf=3)

        proc_add = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
                "--add-config",
                "retention.ms=43200000,max.message.bytes=2097152",
            ],
        )
        self.assert_ok(proc_add, "kafka-configs alter topic --add-config")

        proc_desc = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
            ],
        )
        self.assert_ok(proc_desc, "kafka-configs describe topic")
        out = proc_desc.stdout
        if "retention.ms=43200000" not in out or "max.message.bytes=2097152" not in out:
            raise TestFailure(f"Expected topic configs missing in describe output:\n{out}")

        proc_del = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
                "--delete-config",
                "retention.ms",
            ],
        )
        self.assert_ok(proc_del, "kafka-configs alter topic --delete-config")

        proc_desc2 = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--entity-type",
                "topics",
                "--entity-name",
                topic,
            ],
        )
        self.assert_ok(proc_desc2, "kafka-configs describe topic after delete")
        if "retention.ms=43200000" in proc_desc2.stdout:
            raise TestFailure(f"retention.ms not removed:\n{proc_desc2.stdout}")
        if "max.message.bytes=2097152" not in proc_desc2.stdout:
            raise TestFailure(f"max.message.bytes unexpectedly lost:\n{proc_desc2.stdout}")

        proc_broker = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--all",
                "--entity-type",
                "brokers",
                "--entity-name",
                "1",
            ],
        )
        self.assert_ok(proc_broker, "kafka-configs describe broker 1")
        if "broker.id=1" not in proc_broker.stdout:
            raise TestFailure(f"Expected broker.id=1 in broker describe:\n{proc_broker.stdout}")

        return "topic add/describe/delete-config and broker --describe --all verified"

    def test_kafka_client_quotas_script(self) -> str:
        proc = self.kafka_exec(["ls", "-1", KAFKA_BIN])
        self.assert_ok(proc, "list official Kafka tools")
        if "kafka-client-quotas.sh" not in proc.stdout.splitlines():
            raise TestSkip(
                f"Apache Kafka {KAFKA_VERSION} does not ship kafka-client-quotas.sh; "
                "client quotas are managed via kafka-configs.sh --entity-type clients|users "
                "(tested in client_quotas_via_kafka_configs)"
            )
        raise TestFailure("Unexpectedly found kafka-client-quotas.sh; add explicit coverage")

    def test_client_quotas_via_kafka_configs(self) -> str:
        client_id = "compat-quota-client"
        user_name = "compat-quota-user"

        proc_add_c = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "clients",
                "--entity-name",
                client_id,
                "--add-config",
                "producer_byte_rate=1048576,consumer_byte_rate=2097152",
            ],
        )
        self.assert_ok(proc_add_c, "kafka-configs alter client quota")

        proc_desc_c = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--entity-type",
                "clients",
                "--entity-name",
                client_id,
            ],
        )
        self.assert_ok(proc_desc_c, "kafka-configs describe client quota")
        if (
            "producer_byte_rate=1048576" not in proc_desc_c.stdout
            or "consumer_byte_rate=2097152" not in proc_desc_c.stdout
        ):
            raise TestFailure(f"Client quota missing from describe:\n{proc_desc_c.stdout}")

        proc_add_u = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "users",
                "--entity-name",
                user_name,
                "--add-config",
                "producer_byte_rate=524288",
            ],
        )
        self.assert_ok(proc_add_u, "kafka-configs alter user quota")

        proc_desc_u = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--entity-type",
                "users",
                "--entity-name",
                user_name,
            ],
        )
        self.assert_ok(proc_desc_u, "kafka-configs describe user quota")
        if "producer_byte_rate=524288" not in proc_desc_u.stdout:
            raise TestFailure(f"User quota missing from describe:\n{proc_desc_u.stdout}")

        proc_del_c = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--alter",
                "--entity-type",
                "clients",
                "--entity-name",
                client_id,
                "--delete-config",
                "producer_byte_rate,consumer_byte_rate",
            ],
        )
        self.assert_ok(proc_del_c, "kafka-configs delete client quota")

        proc_desc_c2 = self.kafka_tool(
            "kafka-configs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--entity-type",
                "clients",
                "--entity-name",
                client_id,
            ],
        )
        self.assert_ok(proc_desc_c2, "kafka-configs describe client quota after delete")
        if "producer_byte_rate=" in proc_desc_c2.stdout:
            raise TestFailure(f"Client quota not deleted:\n{proc_desc_c2.stdout}")

        return "AlterClientQuotas/DescribeClientQuotas for clients and users add/describe/delete verified"

    def test_kafka_acls(self) -> str:
        topic = "compat-acl-topic"
        prefix = "compat-acl-prefix"

        proc_add = self.kafka_tool(
            "kafka-acls.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--add",
                "--allow-principal",
                "User:alice",
                "--operation",
                "Read",
                "--operation",
                "Describe",
                "--topic",
                topic,
            ],
        )
        self.assert_ok(proc_add, "kafka-acls --add literal")

        proc_list = self.kafka_tool(
            "kafka-acls.sh",
            ["--bootstrap-server", BOOTSTRAP, "--list", "--topic", topic],
        )
        self.assert_ok(proc_list, "kafka-acls --list literal")
        out = proc_list.stdout
        if (
            "principal=User:alice" not in out
            or "operation=READ" not in out
            or "operation=DESCRIBE" not in out
        ):
            raise TestFailure(f"Expected ACL entries for User:alice missing:\n{out}")

        proc_add_p = self.kafka_tool(
            "kafka-acls.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--add",
                "--allow-principal",
                "User:bob",
                "--operation",
                "Write",
                "--topic",
                prefix,
                "--resource-pattern-type",
                "prefixed",
            ],
        )
        self.assert_ok(proc_add_p, "kafka-acls --add prefixed")

        proc_list_p = self.kafka_tool(
            "kafka-acls.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--list",
                "--topic",
                prefix,
                "--resource-pattern-type",
                "prefixed",
            ],
        )
        self.assert_ok(proc_list_p, "kafka-acls --list prefixed")
        if "principal=User:bob" not in proc_list_p.stdout or "patternType=PREFIXED" not in proc_list_p.stdout:
            raise TestFailure(f"Expected prefixed ACL missing:\n{proc_list_p.stdout}")

        proc_rm = self.kafka_tool(
            "kafka-acls.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--remove",
                "--force",
                "--allow-principal",
                "User:alice",
                "--operation",
                "Read",
                "--operation",
                "Describe",
                "--topic",
                topic,
            ],
        )
        self.assert_ok(proc_rm, "kafka-acls --remove")

        proc_list2 = self.kafka_tool(
            "kafka-acls.sh",
            ["--bootstrap-server", BOOTSTRAP, "--list", "--topic", topic],
        )
        self.assert_ok(proc_list2, "kafka-acls --list after remove")
        if "User:alice" in proc_list2.stdout:
            raise TestFailure(f"ACL for User:alice not removed:\n{proc_list2.stdout}")

        self.kafka_tool(
            "kafka-acls.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--remove",
                "--force",
                "--allow-principal",
                "User:bob",
                "--operation",
                "Write",
                "--topic",
                prefix,
                "--resource-pattern-type",
                "prefixed",
            ],
        )
        return "literal & prefixed --add, --list, --remove verified"

    def test_kafka_verifiable_producer(self) -> str:
        topic = "compat-verifiable"
        self.ensure_topic(topic, partitions=3, rf=3)
        expected = 150
        proc = self.kafka_tool(
            "kafka-verifiable-producer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--max-messages",
                str(expected),
                "--acks",
                "-1",
                "--value-prefix",
                "42",
                "--repeating-keys",
                "10",
            ],
            timeout=60,
        )
        self.assert_ok(proc, "kafka-verifiable-producer")
        events = self.parse_json_lines(proc.stdout)
        errors = [e for e in events if e.get("name") == "producer_send_error"]
        if errors:
            raise TestFailure(f"Producer reported {len(errors)} send errors: {errors[:3]}")
        acked = [e for e in events if e.get("name") == "producer_send_success"]
        values = {str(e.get("value")) for e in acked}
        expected_values = {f"42.{i}" for i in range(expected)}
        if len(acked) != expected or values != expected_values:
            raise TestFailure(
                f"Acked mismatch: got {len(acked)} events ({len(values)} unique), expected {expected}"
            )
        partitions_used = {int(e["partition"]) for e in acked if "partition" in e}
        if partitions_used != {0, 1, 2}:
            raise TestFailure(f"Expected records across all 3 partitions {{0,1,2}}, got {sorted(partitions_used)}")
        self.acked_verifiable_values = values
        self.acked_verifiable_count = len(acked)
        return f"acked={len(acked)}/{expected}, errors=0, partitions={sorted(partitions_used)}"

    def _run_verifiable_consumer(self, group_id: str, group_protocol: str) -> str:
        if self.acked_verifiable_count == 0:
            raise TestFailure("Prerequisite verifiable producer acked 0 records")
        topic = "compat-verifiable"
        expected = self.acked_verifiable_count
        proc = self.kafka_tool(
            "kafka-verifiable-consumer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--group-id",
                group_id,
                "--group-protocol",
                group_protocol,
                "--max-messages",
                str(expected),
                "--reset-policy",
                "earliest",
                "--verbose",
            ],
            timeout=60,
        )
        self.assert_ok(proc, f"kafka-verifiable-consumer ({group_protocol})")
        events = self.parse_json_lines(proc.stdout)
        assigned: set[int] = set()
        for e in events:
            if e.get("name") == "partitions_assigned":
                for p in e.get("partitions", []):
                    if p.get("topic") == topic:
                        assigned.add(int(p["partition"]))
        if assigned != {0, 1, 2}:
            raise TestFailure(
                f"Expected partitions {{0, 1, 2}} assigned, got {sorted(assigned)} "
                f"(events={[e.get('name') for e in events]})"
            )
        consumed_batches = [e for e in events if e.get("name") == "records_consumed"]
        total_count = sum(int(e.get("count", 0)) for e in consumed_batches)
        record_values = {
            str(e.get("value")) for e in events if e.get("name") == "record_data"
        }
        if total_count != expected:
            raise TestFailure(
                f"Consumed count mismatch ({group_protocol}): consumed={total_count}, acked={expected}"
            )
        if record_values != self.acked_verifiable_values:
            missing = len(self.acked_verifiable_values - record_values)
            extra = len(record_values - self.acked_verifiable_values)
            raise TestFailure(
                f"Consumed value set mismatch ({group_protocol}): missing={missing}, extra={extra}"
            )
        commits = [
            e
            for e in events
            if e.get("name") == "offsets_committed" and e.get("success") is True
        ]
        if not commits:
            non_rec = [e for e in events if e.get("name") != "record_data"]
            raise TestFailure(
                f"No successful offsets_committed event ({group_protocol}); non-record events={non_rec}"
            )
        return (
            f"protocol={group_protocol}, acked==consumed=={total_count}, "
            f"assigned={sorted(assigned)}, commits={len(commits)}"
        )

    def test_kafka_verifiable_consumer_classic(self) -> str:
        return self._run_verifiable_consumer("compat-vc-classic", "classic")

    def test_kafka_verifiable_consumer_kip848(self) -> str:
        return self._run_verifiable_consumer("compat-vc-kip848", "consumer")

    def _run_consumer_groups_lifecycle(self, group_id: str, group_protocol: str) -> str:
        topic = "compat-verifiable"
        expected = self.acked_verifiable_count
        if expected == 0:
            raise TestFailure("Prerequisite verifiable topic has 0 records")

        proc_list = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--list"],
        )
        self.assert_ok(proc_list, f"kafka-consumer-groups --list ({group_protocol})")
        groups = [ln.strip() for ln in proc_list.stdout.splitlines() if ln.strip()]
        if group_id not in groups:
            raise TestFailure(
                f"Group {group_id} ({group_protocol}) missing from --list: {groups}"
            )

        proc_desc = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--group", group_id],
        )
        self.assert_ok(proc_desc, f"kafka-consumer-groups --describe ({group_protocol})")
        rows = self.parse_table(
            proc_desc.stdout,
            {"GROUP", "TOPIC", "PARTITION", "CURRENT-OFFSET", "LOG-END-OFFSET", "LAG"},
        )
        topic_rows = [r for r in rows if r["TOPIC"] == topic]
        if len(topic_rows) != 3:
            raise TestFailure(
                f"Expected 3 partition rows for {group_id}, got {len(topic_rows)}:\n{proc_desc.stdout}"
            )
        committed_sum = sum(int(r["CURRENT-OFFSET"]) for r in topic_rows)
        leo_sum = sum(int(r["LOG-END-OFFSET"]) for r in topic_rows)
        lag_sum = sum(int(r["LAG"]) for r in topic_rows)
        if committed_sum != expected or leo_sum != expected or lag_sum != 0:
            raise TestFailure(
                f"Offset/lag mismatch for {group_id}: committed={committed_sum}, "
                f"leo={leo_sum}, lag={lag_sum}, expected={expected}\n{proc_desc.stdout}"
            )

        proc_state = self.kafka_tool(
            "kafka-consumer-groups.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--group",
                group_id,
                "--state",
            ],
        )
        self.assert_ok(proc_state, f"kafka-consumer-groups --describe --state ({group_protocol})")
        state_rows = self.parse_table(proc_state.stdout, {"GROUP", "STATE"})
        if not any(r["GROUP"] == group_id for r in state_rows):
            raise TestFailure(f"Group {group_id} missing from --state:\n{proc_state.stdout}")

        # Verify live --describe --members with an active consumer in a separate group
        live_group = f"{group_id}-live"
        bg = self.start_background_kafka_tool(
            "kafka-verifiable-consumer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--group-id",
                live_group,
                "--group-protocol",
                group_protocol,
                "--reset-policy",
                "latest",
            ],
        )
        members_verified = False
        try:
            deadline = time.monotonic() + 20
            last_out = ""
            while time.monotonic() < deadline:
                pm = self.kafka_tool(
                    "kafka-consumer-groups.sh",
                    [
                        "--bootstrap-server",
                        BOOTSTRAP,
                        "--describe",
                        "--group",
                        live_group,
                        "--members",
                    ],
                )
                last_out = pm.stdout + pm.stderr
                if pm.returncode == 0 and "#PARTITIONS" in pm.stdout:
                    mrows = self.parse_table(pm.stdout, {"GROUP", "CONSUMER-ID", "#PARTITIONS"})
                    if any(
                        r["GROUP"] == live_group and int(r["#PARTITIONS"]) == 3
                        for r in mrows
                    ):
                        members_verified = True
                        break
                time.sleep(0.5)
            if not members_verified:
                raise TestFailure(
                    f"Live --describe --members ({group_protocol}) did not show 3 assigned partitions:\n{last_out}"
                )
        finally:
            if bg.poll() is None:
                stopped = self.kafka_exec(["sh", "-ec", 'kill -TERM "$(cat /tmp/live-consumer.pid)"'])
                self.assert_ok(stopped, "stop live consumer in client container")
            bg.communicate(timeout=30)

        # Reset offsets to earliest on the idle group
        proc_reset = self.kafka_tool(
            "kafka-consumer-groups.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--group",
                group_id,
                "--topic",
                topic,
                "--reset-offsets",
                "--to-earliest",
                "--execute",
            ],
        )
        self.assert_ok(proc_reset, f"kafka-consumer-groups --reset-offsets ({group_protocol})")

        proc_desc_after = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--group", group_id],
        )
        self.assert_ok(proc_desc_after, f"kafka-consumer-groups --describe after reset ({group_protocol})")
        rows_after = self.parse_table(
            proc_desc_after.stdout,
            {"GROUP", "TOPIC", "PARTITION", "CURRENT-OFFSET", "LAG"},
        )
        after_topic_rows = [r for r in rows_after if r["TOPIC"] == topic]
        if {int(r["PARTITION"]) for r in after_topic_rows} != {0, 1, 2} or any(
            int(r["CURRENT-OFFSET"]) != 0 for r in after_topic_rows
        ):
            raise TestFailure(
                f"Offsets were not reset to 0 (reset stdout={proc_reset.stdout!r}, "
                f"stderr={proc_reset.stderr!r}):\n{proc_desc_after.stdout}"
            )

        proc_del_off = self.kafka_tool(
            "kafka-consumer-groups.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--delete-offsets",
                "--group",
                group_id,
                "--topic",
                topic,
            ],
        )
        self.assert_ok(proc_del_off, f"kafka-consumer-groups --delete-offsets ({group_protocol})")
        if "Successful" not in proc_del_off.stdout:
            raise TestFailure(f"Expected Successful in --delete-offsets:\n{proc_del_off.stdout}")

        proc_del_grp = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--delete", "--group", group_id],
        )
        self.assert_ok(proc_del_grp, f"kafka-consumer-groups --delete ({group_protocol})")

        proc_list2 = self.kafka_tool(
            "kafka-consumer-groups.sh",
            ["--bootstrap-server", BOOTSTRAP, "--list"],
        )
        self.assert_ok(proc_list2, f"kafka-consumer-groups --list after delete ({group_protocol})")
        if group_id in [ln.strip() for ln in proc_list2.stdout.splitlines() if ln.strip()]:
            raise TestFailure(f"Group {group_id} still listed after delete")

        return (
            f"protocol={group_protocol}: list, describe(offsets/lag=0), --state, "
            f"live --members(3p), reset-offsets, delete-offsets, delete verified"
        )

    def test_kafka_consumer_groups_classic(self) -> str:
        return self._run_consumer_groups_lifecycle("compat-vc-classic", "classic")

    def test_kafka_consumer_groups_kip848(self) -> str:
        return self._run_consumer_groups_lifecycle("compat-vc-kip848", "consumer")

    def test_kafka_delete_records(self) -> str:
        topic = "compat-delrec"
        self.ensure_topic(topic, partitions=1, rf=3)

        proc_prod = self.kafka_tool(
            "kafka-verifiable-producer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--max-messages",
                "20",
                "--acks",
                "-1",
            ],
        )
        self.assert_ok(proc_prod, "produce 20 records for delete-records")

        payload = json.dumps(
            {"partitions": [{"topic": topic, "partition": 0, "offset": 10}], "version": 1}
        )
        self.write_container_file("/tmp/delete-records.json", payload)

        proc_del = self.kafka_tool(
            "kafka-delete-records.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--offset-json-file",
                "/tmp/delete-records.json",
            ],
        )
        self.assert_ok(proc_del, "kafka-delete-records")
        if "low_watermark: 10" not in proc_del.stdout:
            raise TestFailure(f"Expected low_watermark: 10 in output:\n{proc_del.stdout}")

        proc_off = self.kafka_tool(
            "kafka-get-offsets.sh",
            ["--bootstrap-server", BOOTSTRAP, "--topic", topic, "--time", "-2"],
        )
        self.assert_ok(proc_off, "kafka-get-offsets earliest after delete-records")
        earliest_line = proc_off.stdout.strip()
        if earliest_line != f"{topic}:0:10":
            raise TestFailure(f"Expected earliest offset {topic}:0:10, got {earliest_line!r}")

        proc_cons = self.kafka_tool(
            "kafka-verifiable-consumer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--group-id",
                "compat-delrec-check",
                "--max-messages",
                "10",
                "--reset-policy",
                "earliest",
                "--verbose",
            ],
            timeout=30,
        )
        self.assert_ok(proc_cons, "consume remaining records after delete-records")
        events = self.parse_json_lines(proc_cons.stdout)
        offsets = [int(e["offset"]) for e in events if e.get("name") == "record_data"]
        if offsets != list(range(10, 20)):
            raise TestFailure(f"Expected remaining offsets 10..19, got {offsets}")
        return "deleted offsets 0..9, low_watermark=10, earliest=10, remaining offsets 10..19 verified"

    def test_kafka_reassign_partitions(self) -> str:
        topic = "compat-reassign"
        proc_create = self.kafka_tool(
            "kafka-topics.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--create",
                "--if-not-exists",
                "--topic",
                topic,
                "--replica-assignment",
                "1:2,2:3",
            ],
        )
        self.assert_ok(proc_create, "create topic with explicit replica assignment")

        move_json = json.dumps({"topics": [{"topic": topic}], "version": 1})
        self.write_container_file("/tmp/topics-to-move.json", move_json)

        proc_gen = self.kafka_tool(
            "kafka-reassign-partitions.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topics-to-move-json-file",
                "/tmp/topics-to-move.json",
                "--broker-list",
                "1,2,3",
                "--generate",
            ],
        )
        self.assert_ok(proc_gen, "kafka-reassign-partitions --generate")
        if "Proposed partition reassignment configuration" not in proc_gen.stdout:
            raise TestFailure(f"Missing proposed assignment:\n{proc_gen.stdout}")

        # Execute deterministic reassignment changing preferred replica order and expanding RF 2->3
        plan = {
            "version": 1,
            "partitions": [
                {"topic": topic, "partition": 0, "replicas": [2, 3, 1]},
                {"topic": topic, "partition": 1, "replicas": [3, 1, 2]},
            ],
        }
        self.write_container_file("/tmp/reassign-plan.json", json.dumps(plan))

        proc_exec = self.kafka_tool(
            "kafka-reassign-partitions.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--reassignment-json-file",
                "/tmp/reassign-plan.json",
                "--execute",
            ],
        )
        self.assert_ok(proc_exec, "kafka-reassign-partitions --execute")

        proc_list = self.kafka_tool(
            "kafka-reassign-partitions.sh",
            ["--bootstrap-server", BOOTSTRAP, "--list"],
        )
        self.assert_ok(proc_list, "kafka-reassign-partitions --list")

        deadline = time.monotonic() + 20
        verified = False
        last_verify = ""
        while time.monotonic() < deadline:
            pv = self.kafka_tool(
                "kafka-reassign-partitions.sh",
                [
                    "--bootstrap-server",
                    BOOTSTRAP,
                    "--reassignment-json-file",
                    "/tmp/reassign-plan.json",
                    "--verify",
                ],
            )
            self.assert_ok(pv, "kafka-reassign-partitions --verify")
            last_verify = pv.stdout
            if (
                f"Reassignment of partition {topic}-0 is completed." in pv.stdout
                and f"Reassignment of partition {topic}-1 is completed." in pv.stdout
            ):
                verified = True
                break
            time.sleep(0.5)
        if not verified:
            raise TestFailure(f"Reassignment did not complete in time:\n{last_verify}")

        # Wait briefly for all 3 replicas to join ISR
        deadline = time.monotonic() + 15
        info: dict[str, Any] = {}
        while time.monotonic() < deadline:
            pd = self.kafka_tool(
                "kafka-topics.sh",
                ["--bootstrap-server", BOOTSTRAP, "--describe", "--topic", topic],
            )
            self.assert_ok(pd, "describe topic after reassignment")
            info = self.parse_topic_describe(pd.stdout)
            p0, p1 = info["partitions"][0], info["partitions"][1]
            if (
                p0["replicas"] == [2, 3, 1]
                and p1["replicas"] == [3, 1, 2]
                and set(p0["isr"]) == {1, 2, 3}
                and set(p1["isr"]) == {1, 2, 3}
            ):
                return "generate, execute (RF 2->3 & replica rotation), list, verify, ISR convergence verified"
            time.sleep(0.5)
        raise TestFailure(f"Post-reassignment replicas/ISR did not converge: {info}")

    def test_kafka_leader_election(self) -> str:
        topic = "compat-election"
        proc_create = self.kafka_tool(
            "kafka-topics.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--create",
                "--if-not-exists",
                "--topic",
                topic,
                "--replica-assignment",
                "1:2:3",
            ],
        )
        self.assert_ok(proc_create, "create topic for leader election")

        # Rotate preferred replica from 1 to 2 via reassignment; if leader remains 1,
        # preferred leader election must move leader to 2.
        plan = {
            "version": 1,
            "partitions": [{"topic": topic, "partition": 0, "replicas": [2, 3, 1]}],
        }
        self.write_container_file("/tmp/election-reassign.json", json.dumps(plan))
        proc_r = self.kafka_tool(
            "kafka-reassign-partitions.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--reassignment-json-file",
                "/tmp/election-reassign.json",
                "--execute",
            ],
        )
        self.assert_ok(proc_r, "reassign preferred replica for leader election test")

        # Check current leader before election
        pd_before = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--topic", topic],
        )
        self.assert_ok(pd_before, "describe before leader election")
        before_leader = self.parse_topic_describe(pd_before.stdout)["partitions"][0]["leader"]

        proc_el = self.kafka_tool(
            "kafka-leader-election.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--election-type",
                "preferred",
                "--topic",
                topic,
                "--partition",
                "0",
            ],
        )
        # Note: if leader was already 2 (ELECTION_NOT_NEEDED), kafka-leader-election exits 0
        # with "Valid replica already elected for partitions ...".
        self.assert_ok(proc_el, "kafka-leader-election --election-type preferred")

        pd_after = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--topic", topic],
        )
        self.assert_ok(pd_after, "describe after leader election")
        after_part = self.parse_topic_describe(pd_after.stdout)["partitions"][0]
        if after_part["leader"] != 2:
            raise TestFailure(
                f"Preferred leader election did not elect broker 2: before={before_leader}, after={after_part}"
            )

        proc_all = self.kafka_tool(
            "kafka-leader-election.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--election-type",
                "preferred",
                "--all-topic-partitions",
            ],
        )
        self.assert_ok(proc_all, "kafka-leader-election --all-topic-partitions")

        return f"preferred election verified (leader {before_leader} -> {after_part['leader']}; --all-topic-partitions ok)"

    def test_kafka_log_dirs(self) -> str:
        topic = "compat-verifiable"
        proc = self.kafka_tool(
            "kafka-log-dirs.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--describe",
                "--topic-list",
                topic,
            ],
        )
        self.assert_ok(proc, "kafka-log-dirs --describe")
        json_line = None
        for ln in proc.stdout.splitlines():
            ln = ln.strip()
            if ln.startswith("{") and '"brokers"' in ln:
                json_line = ln
                break
        if not json_line:
            raise TestFailure(f"No JSON payload found in kafka-log-dirs output:\n{proc.stdout}")
        data = json.loads(json_line)
        brokers = data.get("brokers", [])
        broker_ids = {int(b["broker"]) for b in brokers}
        if broker_ids != {1, 2, 3}:
            raise TestFailure(f"Expected brokers {{1,2,3}}, got {sorted(broker_ids)}")
        total_size = 0
        found_parts: set[str] = set()
        for b in brokers:
            for ld in b.get("logDirs", []):
                if ld.get("error") is not None:
                    raise TestFailure(f"Log dir error on broker {b['broker']}: {ld}")
                for part in ld.get("partitions", []):
                    if part["partition"].startswith(f"{topic}-"):
                        found_parts.add(part["partition"])
                        total_size += int(part["size"])
        expected_parts = {f"{topic}-0", f"{topic}-1", f"{topic}-2"}
        if found_parts != expected_parts:
            raise TestFailure(f"Expected partitions {sorted(expected_parts)}, got {sorted(found_parts)}")
        if total_size <= 0:
            raise TestFailure(f"Expected positive log-dir byte size, got {total_size}")
        return f"3 brokers reported, partitions={sorted(found_parts)}, total_bytes={total_size}"

    def test_kafka_metadata_quorum(self) -> str:
        proc_status = self.kafka_tool(
            "kafka-metadata-quorum.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "describe",
                "--status",
            ],
        )
        self.assert_ok(proc_status, "kafka-metadata-quorum describe --status")
        kv: dict[str, str] = {}
        for ln in proc_status.stdout.splitlines():
            if ":" in ln:
                k, v = ln.split(":", 1)
                kv[k.strip()] = v.strip()
        leader_id = int(kv.get("LeaderId", "-1"))
        leader_epoch = int(kv.get("LeaderEpoch", "-1"))
        voters_raw = kv.get("CurrentVoters", "")
        if leader_id not in (1, 2, 3):
            raise TestFailure(f"Invalid LeaderId={leader_id} in:\n{proc_status.stdout}")
        if leader_epoch < 1:
            raise TestFailure(f"Expected LeaderEpoch >= 1, got {leader_epoch}")
        for vid in ("1", "2", "3"):
            if f'"id": {vid}' not in voters_raw and f'"id":{vid}' not in voters_raw:
                raise TestFailure(f"Voter id {vid} missing from CurrentVoters: {voters_raw}")

        proc_repl = self.kafka_tool(
            "kafka-metadata-quorum.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "describe",
                "--replication",
            ],
        )
        self.assert_ok(proc_repl, "kafka-metadata-quorum describe --replication")
        rows = self.parse_table(proc_repl.stdout, {"NodeId", "LogEndOffset", "Status"})
        node_ids = {int(r["NodeId"]) for r in rows}
        statuses = [r["Status"] for r in rows]
        if node_ids != {1, 2, 3}:
            raise TestFailure(f"Expected NodeIds {{1,2,3}} in --replication, got {sorted(node_ids)}")
        if statuses.count("Leader") != 1 or statuses.count("Follower") != 2:
            raise TestFailure(f"Expected 1 Leader & 2 Followers, got {statuses}\n{proc_repl.stdout}")
        return f"LeaderId={leader_id}, LeaderEpoch={leader_epoch}, 3 voters (1 Leader, 2 Followers) verified"

    def test_kafka_transactions(self) -> str:
        topic = "compat-txn"
        txn_id = "compat-txn-id-1"
        self.ensure_topic(topic, partitions=3, rf=3)

        # Produce transactional records using official kafka-producer-perf-test.sh
        proc_prod = self.kafka_tool(
            "kafka-producer-perf-test.sh",
            [
                "--topic",
                topic,
                "--num-records",
                "60",
                "--record-size",
                "64",
                "--throughput",
                "-1",
                "--transactional-id",
                txn_id,
                "--transaction-duration-ms",
                "50",
                "--producer-props",
                f"bootstrap.servers={BOOTSTRAP}",
                "acks=all",
            ],
            timeout=60,
        )
        self.assert_ok(proc_prod, "transactional produce for kafka-transactions")

        proc_list = self.kafka_tool(
            "kafka-transactions.sh",
            ["--bootstrap-server", BOOTSTRAP, "list"],
        )
        self.assert_ok(proc_list, "kafka-transactions list")
        list_rows = self.parse_table(
            proc_list.stdout, {"TransactionalId", "Coordinator", "TransactionState"}
        )
        if not any(r["TransactionalId"] == txn_id for r in list_rows):
            raise TestFailure(f"TransactionalId {txn_id} not in list output:\n{proc_list.stdout}")

        proc_desc = self.kafka_tool(
            "kafka-transactions.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "describe",
                "--transactional-id",
                txn_id,
            ],
        )
        self.assert_ok(proc_desc, "kafka-transactions describe")
        desc_rows = self.parse_table(
            proc_desc.stdout, {"CoordinatorId", "TransactionalId", "TransactionState", "ProducerId"}
        )
        matching = [r for r in desc_rows if r["TransactionalId"] == txn_id]
        if not matching or int(matching[0]["ProducerId"]) < 0:
            raise TestFailure(f"Unexpected describe output:\n{proc_desc.stdout}")

        # Describe producers across all partitions (since keyless producer picks a partition),
        # and verify both leader and follower replicas report the active producer state.
        expected_pid = matching[0]["ProducerId"]
        found_part = None
        dp_rows: list[dict[str, str]] = []
        for pid in range(3):
            proc_dp = self.kafka_tool(
                "kafka-transactions.sh",
                [
                    "--bootstrap-server",
                    BOOTSTRAP,
                    "describe-producers",
                    "--topic",
                    topic,
                    "--partition",
                    str(pid),
                ],
            )
            self.assert_ok(proc_dp, f"kafka-transactions describe-producers p{pid}")
            rows = self.parse_table(
                proc_dp.stdout, {"ProducerId", "ProducerEpoch", "LastSequence"}
            )
            if any(r["ProducerId"] == expected_pid for r in rows):
                found_part = pid
                dp_rows = rows
                break
        if found_part is None:
            raise TestFailure(
                f"Expected active producer pid={expected_pid} on at least one partition of {topic}"
            )

        # Also query a follower replica explicitly via --broker-id
        pd_txn = self.kafka_tool(
            "kafka-topics.sh",
            ["--bootstrap-server", BOOTSTRAP, "--describe", "--topic", topic],
        )
        self.assert_ok(pd_txn, "describe txn topic for follower broker-id")
        part_info = self.parse_topic_describe(pd_txn.stdout)["partitions"][found_part]
        followers = [b for b in part_info["replicas"] if b != part_info["leader"]]
        if followers:
            proc_dp_f = self.kafka_tool(
                "kafka-transactions.sh",
                [
                    "--bootstrap-server",
                    BOOTSTRAP,
                    "describe-producers",
                    "--topic",
                    topic,
                    "--partition",
                    str(found_part),
                    "--broker-id",
                    str(followers[0]),
                ],
            )
            self.assert_ok(
                proc_dp_f,
                f"kafka-transactions describe-producers follower broker {followers[0]}",
            )
            f_rows = self.parse_table(
                proc_dp_f.stdout, {"ProducerId", "ProducerEpoch", "LastSequence"}
            )
            if not any(r["ProducerId"] == expected_pid for r in f_rows):
                raise TestFailure(
                    f"Follower broker {followers[0]} missing producer pid={expected_pid}: {proc_dp_f.stdout}"
                )

        proc_hang = self.kafka_tool(
            "kafka-transactions.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "find-hanging",
                "--topic",
                topic,
            ],
        )
        self.assert_ok(proc_hang, "kafka-transactions find-hanging")

        # Also verify read_committed consumer sees all 60 committed transactional records
        self.write_container_file(
            "/tmp/read-committed.properties",
            "isolation.level=read_committed\n",
        )
        proc_rc = self.kafka_tool(
            "kafka-verifiable-consumer.sh",
            [
                "--bootstrap-server",
                BOOTSTRAP,
                "--topic",
                topic,
                "--group-id",
                "compat-txn-rc",
                "--max-messages",
                "60",
                "--reset-policy",
                "earliest",
                "--consumer.config",
                "/tmp/read-committed.properties",
            ],
            timeout=60,
        )
        self.assert_ok(proc_rc, "read_committed consume of transactional records")
        rc_events = self.parse_json_lines(proc_rc.stdout)
        rc_count = sum(
            int(e.get("count", 0)) for e in rc_events if e.get("name") == "records_consumed"
        )
        if rc_count != 60:
            raise TestFailure(f"Expected 60 read_committed records, got {rc_count}")

        return (
            f"list, describe(pid={matching[0]['ProducerId']}), describe-producers({len(dp_rows)} active), "
            f"find-hanging, read_committed(60/60) verified"
        )

    def test_kafka_producer_perf_test(self) -> str:
        topic = "compat-perf"
        self.ensure_topic(topic, partitions=3, rf=3)
        proc = self.kafka_tool(
            "kafka-producer-perf-test.sh",
            [
                "--topic",
                topic,
                "--num-records",
                "1000",
                "--record-size",
                "256",
                "--throughput",
                "-1",
                "--producer-props",
                f"bootstrap.servers={BOOTSTRAP}",
                "acks=all",
                "compression.type=lz4",
            ],
            timeout=60,
        )
        self.assert_ok(proc, "kafka-producer-perf-test")
        summary_lines = [
            ln.strip() for ln in proc.stdout.splitlines() if "records sent" in ln
        ]
        if not summary_lines:
            raise TestFailure(f"No summary line found:\n{proc.stdout}")
        last = summary_lines[-1]
        m = re.match(r"^(\d+)\s+records sent,\s+([0-9.]+)\s+records/sec", last)
        if not m or int(m.group(1)) != 1000:
            raise TestFailure(f"Expected 1000 records sent, got: {last}")
        return f"1000 records sent (lz4, acks=all, {m.group(2)} rec/s)"

    def _run_consumer_perf_test(self, group_id: str, group_protocol: str) -> str:
        topic = "compat-perf"
        args = [
            "--bootstrap-server",
            BOOTSTRAP,
            "--topic",
            topic,
            "--messages",
            "1000",
            "--group",
            group_id,
            "--timeout",
            "20000",
        ]
        if group_protocol == "consumer":
            self.write_container_file(
                "/tmp/consumer-perf-kip848.properties",
                "group.protocol=consumer\n",
            )
            args.extend(["--consumer.config", "/tmp/consumer-perf-kip848.properties"])
        proc = self.kafka_tool("kafka-consumer-perf-test.sh", args, timeout=60)
        self.assert_ok(proc, f"kafka-consumer-perf-test ({group_protocol})")
        csv_lines = [
            ln.strip()
            for ln in proc.stdout.splitlines()
            if "," in ln and not ln.strip().startswith("WARNING")
        ]
        if len(csv_lines) < 2:
            raise TestFailure(f"Expected CSV header + row in output:\n{proc.stdout}")
        reader = csv.DictReader(io.StringIO("\n".join(csv_lines[-2:])))
        rows = [{k.strip(): v.strip() for k, v in row.items() if k} for row in reader]
        if not rows or "data.consumed.in.nMsg" not in rows[0]:
            raise TestFailure(f"Failed to parse consumer perf CSV:\n{proc.stdout}")
        n_msg = int(rows[0]["data.consumed.in.nMsg"])
        if n_msg != 1000:
            raise TestFailure(f"Expected exactly 1000 consumed messages, got {n_msg}: {rows[0]}")
        return f"protocol={group_protocol}, consumed={n_msg} msgs ({rows[0].get('nMsg.sec', '?')} msg/s)"

    def test_kafka_consumer_perf_classic(self) -> str:
        return self._run_consumer_perf_test("compat-perf-classic", "classic")

    def test_kafka_consumer_perf_kip848(self) -> str:
        return self._run_consumer_perf_test("compat-perf-kip848", "consumer")

    def all_cases(self) -> list[tuple[str, str, str, Callable[[], str]]]:
        return [
            ("kafka_topics", "kafka-topics.sh", "admin", self.test_kafka_topics),
            ("kafka_configs", "kafka-configs.sh", "admin", self.test_kafka_configs),
            (
                "kafka_client_quotas_script",
                "kafka-client-quotas.sh",
                "admin",
                self.test_kafka_client_quotas_script,
            ),
            (
                "client_quotas_via_kafka_configs",
                "kafka-configs.sh (client quotas)",
                "admin",
                self.test_client_quotas_via_kafka_configs,
            ),
            ("kafka_acls", "kafka-acls.sh", "admin", self.test_kafka_acls),
            (
                "kafka_verifiable_producer",
                "kafka-verifiable-producer.sh",
                "producer",
                self.test_kafka_verifiable_producer,
            ),
            (
                "kafka_verifiable_consumer_classic",
                "kafka-verifiable-consumer.sh",
                "classic",
                self.test_kafka_verifiable_consumer_classic,
            ),
            (
                "kafka_verifiable_consumer_kip848",
                "kafka-verifiable-consumer.sh",
                "KIP-848",
                self.test_kafka_verifiable_consumer_kip848,
            ),
            (
                "kafka_consumer_groups_classic",
                "kafka-consumer-groups.sh",
                "classic",
                self.test_kafka_consumer_groups_classic,
            ),
            (
                "kafka_consumer_groups_kip848",
                "kafka-consumer-groups.sh",
                "KIP-848",
                self.test_kafka_consumer_groups_kip848,
            ),
            (
                "kafka_delete_records",
                "kafka-delete-records.sh",
                "admin",
                self.test_kafka_delete_records,
            ),
            (
                "kafka_reassign_partitions",
                "kafka-reassign-partitions.sh",
                "admin",
                self.test_kafka_reassign_partitions,
            ),
            (
                "kafka_leader_election",
                "kafka-leader-election.sh",
                "admin",
                self.test_kafka_leader_election,
            ),
            ("kafka_log_dirs", "kafka-log-dirs.sh", "admin", self.test_kafka_log_dirs),
            (
                "kafka_metadata_quorum",
                "kafka-metadata-quorum.sh",
                "admin",
                self.test_kafka_metadata_quorum,
            ),
            (
                "kafka_transactions",
                "kafka-transactions.sh",
                "txn",
                self.test_kafka_transactions,
            ),
            (
                "kafka_producer_perf_test",
                "kafka-producer-perf-test.sh",
                "producer",
                self.test_kafka_producer_perf_test,
            ),
            (
                "kafka_consumer_perf_classic",
                "kafka-consumer-perf-test.sh",
                "classic",
                self.test_kafka_consumer_perf_classic,
            ),
            (
                "kafka_consumer_perf_kip848",
                "kafka-consumer-perf-test.sh",
                "KIP-848",
                self.test_kafka_consumer_perf_kip848,
            ),
        ]

    def run(self) -> int:
        if not self.args.skip_build:
            self.build_jocko_image()

        results: list[CaseResult] = []
        failed = False
        try:
            self.up()
            for name, tool, protocol, fn in self.all_cases():
                if self.args.filter and self.args.filter not in name and self.args.filter not in tool:
                    continue
                t0 = time.monotonic()
                print(f"[case] {name} ({tool}, {protocol}) ...", flush=True)
                try:
                    detail = fn()
                    status = "PASS"
                except TestSkip as exc:
                    detail = str(exc)
                    status = "SKIP"
                except Exception as exc:  # noqa: BLE001
                    detail = str(exc)
                    status = "FAIL"
                    failed = True
                dur = round(time.monotonic() - t0, 2)
                print(f"  -> {status} ({dur}s): {detail}", flush=True)
                results.append(
                    CaseResult(
                        name=name,
                        tool=tool,
                        protocol=protocol,
                        status=status,
                        duration_s=dur,
                        detail=detail,
                    )
                )
            if failed and self.args.dump_logs_on_fail:
                self.dump_broker_logs()
        finally:
            if not self.args.keep_cluster:
                print("[harness] Tearing down jocko-compat-cli cluster ...", flush=True)
                self.down()

        print("\n## Apache Kafka 4.0.2 CLI & Verifiable-Client Results\n")
        print(f"- Image: `{KAFKA_IMAGE}`")
        print("| Case | Tool | Protocol | Status | Time (s) | Detail |")
        print("|---|---|---|---|---:|---|")
        for r in results:
            clean_detail = r.detail.replace("\n", " ").replace("|", "\\|")
            print(
                f"| `{r.name}` | `{r.tool}` | {r.protocol} | **{r.status}** | {r.duration_s:.2f} | {clean_detail} |"
            )

        passed_n = sum(1 for r in results if r.status == "PASS")
        failed_n = sum(1 for r in results if r.status == "FAIL")
        skipped_n = sum(1 for r in results if r.status == "SKIP")
        print(f"\nSummary: {passed_n} passed, {failed_n} failed, {skipped_n} skipped", flush=True)

        if self.args.report_json:
            report = {
                "kafka_version": KAFKA_VERSION,
                "kafka_image": KAFKA_IMAGE,
                "jocko_image": JOCKO_IMAGE,
                "summary": {
                    "passed": passed_n,
                    "failed": failed_n,
                    "skipped": skipped_n,
                },
                "results": [asdict(r) for r in results],
            }
            Path(self.args.report_json).write_text(json.dumps(report, indent=2) + "\n")

        return 1 if failed_n or not results else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--skip-build", action="store_true", help="Skip docker build of Jocko")
    parser.add_argument(
        "--build-jobs",
        type=int,
        default=int(os.environ.get("CARGO_BUILD_JOBS", "0")) or None,
        help="Optional CARGO_BUILD_JOBS passed to docker build",
    )
    parser.add_argument("--filter", default="", help="Only run cases matching substring")
    parser.add_argument("--keep-cluster", action="store_true", help="Keep containers running after exit")
    parser.add_argument(
        "--no-dump-logs-on-fail",
        dest="dump_logs_on_fail",
        action="store_false",
        default=True,
        help="Do not dump broker logs on failure",
    )
    parser.add_argument("--report-json", default="", help="Optional path to write JSON report")
    args = parser.parse_args()
    return Harness(args).run()


if __name__ == "__main__":
    sys.exit(main())
