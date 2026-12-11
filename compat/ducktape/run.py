#!/usr/bin/env python3
"""Containerized Apache Kafka 4.0.2 Ducktape (tests/kafkatest) runner against Rust Jocko."""

from __future__ import annotations

import argparse
import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

KAFKA_VERSION = "4.0.2"
KAFKA_COMMIT = "5d0fe56677f97d9525843963f1ffe329d2b69433"
KAFKA_IMAGE = (
    "docker.io/apache/kafka:4.0.2@"
    "sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f"
)
PROJECT_NAME = f"jocko-compat-ducktape-{os.getpid()}"
DUCKTAPE_IMAGE = os.environ.get("JOCKO_DUCKTAPE_IMAGE", "jocko-compat-ducktape:latest")

SCRIPT_DIR = Path(__file__).resolve().parent
REPO_ROOT = SCRIPT_DIR.parent.parent
COMPOSE_FILE = SCRIPT_DIR / "docker-compose.yml"
LIMITS_COMPOSE_FILE = SCRIPT_DIR / "docker-compose.limits.yml"
DOCKERFILE = SCRIPT_DIR / "Dockerfile"

UPSTREAM = "/opt/kafka-src/tests/kafkatest/tests"
SUPPLEMENTAL = "/opt/jocko-ducktape/jocko_ducktape"
REPLICATION = "core/replication_test.py::ReplicationTest.test_replication_with_broker_failure"
TRANSACTIONS = "core/transactions_test.py::TransactionsTest.test_transactions"
REASSIGN = "core/reassign_partitions_test.py::ReassignPartitionsTest.test_reassign_partitions"
SECURITY = "core/security_test.py::SecurityTest.test_client_ssl_endpoint_validation_failure"
CONSUMER = "client/consumer_test.py::OffsetValidationTest"
ISOLATED = "ISOLATED_KRAFT"
COMBINED = "COMBINED_KRAFT"
THREE_VOTER = "three_voter"
BOOTSTRAPS = {
    None: "/opt/jocko-ducktape/jocko_ducktape/bootstrap.py",
    THREE_VOTER: "/opt/jocko-ducktape/jocko_ducktape/three_voter_bootstrap.py",
}
SETUP_INVALID = "SETUP INVALID"


def case(spec, root=UPSTREAM, topology=None, **parameters):
    item = {"spec": f"{root}/{spec}", "label": spec.split("::")[-1],
            "parameters": parameters or None}
    if topology is not None:
        # A topology case always starts on freshly created containers.
        item.update(topology=topology, fresh_cluster=True)
    return item


# No injected parameters means run the source method's entire decorated matrix.
# Otherwise each entry selects one explicit upstream test scenario.
SUITES = {
    "compression": [case("client/compression_test.py::CompressionTest.test_compressed_topic")],
    "delete_records": [case("delete_records_test.py::DeleteRecordsTest.test_low_watermark", SUPPLEMENTAL)],
    "log_compaction": [case("tools/log_compaction_test.py::LogCompactionTest.test_log_compaction")],
    "replication": [
        case(REPLICATION, metadata_quorum=ISOLATED, broker_type="leader",
             failure_mode=mode, security_protocol="PLAINTEXT", enable_idempotence=True)
        for mode in ("clean_shutdown", "hard_shutdown", "clean_bounce", "hard_bounce")
    ] + [case(REPLICATION, metadata_quorum=ISOLATED, broker_type="leader",
              failure_mode="hard_bounce", security_protocol="SASL_SSL",
              client_sasl_mechanism="PLAIN", interbroker_sasl_mechanism="PLAIN")],
    "consumer": [case(f"{CONSUMER}.{method}") for method in (
        "test_static_consumer_bounce_with_eager_assignment", "test_group_consumption",
        "test_broker_rolling_bounce", "test_consumer_failure",
        "test_consumer_bounce", "test_static_consumer_persisted_after_rejoin",
        "test_fencing_static_consumer",
    )] + [case("client/consumer_test.py::AssignmentValidationTest.test_valid_assignment")] + [
        # Each loss-of-quorum case gets its own deadline and report. One timeout
        # must not hide later combinations in the upstream 12-case matrix.
        case(f"{CONSUMER}.test_broker_failure", clean_shutdown=clean, enable_autocommit=auto,
             metadata_quorum=ISOLATED, use_new_coordinator=protocol is not None,
             **({"group_protocol": protocol} if protocol else {}))
        for clean in (False, True) for auto in (False, True)
        for protocol in (None, "classic", "consumer")
    ],
    "transactions": [
        case(TRANSACTIONS, metadata_quorum=COMBINED, failure_mode=mode,
             bounce_target=target, check_order=(mode == "clean_bounce"), use_group_metadata=True,
             use_new_coordinator=(mode == "hard_bounce"), use_transactions_v2=False,
             **({"group_protocol": "consumer"} if mode == "hard_bounce" else {}))
        for mode in ("clean_bounce", "hard_bounce") for target in ("clients", "brokers")
    ],
    "reassign_partitions": [
        case(REASSIGN, metadata_quorum=ISOLATED, bounce_brokers=bounce,
             reassign_from_offset_zero=True, use_new_coordinator=kip848,
             **({"group_protocol": "consumer"} if kip848 else {}))
        for bounce, kip848 in ((False, False), (True, False), (False, True))
    ],
    "quota": [case("client/quota_test.py::QuotaTest.test_quota")],
    "security": [
        case(SECURITY, metadata_quorum=ISOLATED, security_protocol="SSL",
             interbroker_security_protocol="PLAINTEXT", use_new_coordinator=kip848,
             **({"group_protocol": "consumer"} if kip848 else {}))
        for kip848 in (False, True)
    ] + [case("single_listener_security_test.py::SingleListenerSecurityAclTest.test_single_listener_acl_enforcement",
              SUPPLEMENTAL)],
}

# Opt-in suites run upstream tests on a different topology. They are not part of
# "all" and their results are reported separately from the suites above.
OPT_IN_SUITES = {
    # The same upstream 12-case matrix as the consumer suite, on three combined
    # broker/voter nodes instead of two (see jocko_ducktape/three_voter.py).
    "broker_failure_three_voter": [
        case(f"{CONSUMER}.test_broker_failure", topology=THREE_VOTER, clean_shutdown=clean,
             enable_autocommit=auto, metadata_quorum=ISOLATED, use_new_coordinator=protocol is not None,
             **({"group_protocol": protocol} if protocol else {}))
        for clean in (False, True) for auto in (False, True)
        for protocol in (None, "classic", "consumer")
    ],
}


def load_three_voter_report() -> Any:
    """Load the host-side matrix summarizer that sits next to this script."""
    import importlib.util  # noqa: PLC0415

    sys.dont_write_bytecode = True  # keep the source tree free of __pycache__
    spec = importlib.util.spec_from_file_location("three_voter_report", SCRIPT_DIR / "three_voter_report.py")
    if spec is None or spec.loader is None:
        raise RuntimeError("cannot load three_voter_report.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class DucktapeRunner:
    def __init__(self, args: argparse.Namespace) -> None:
        self.args = args
        self.env = os.environ.copy()
        self.env["JOCKO_DUCKTAPE_IMAGE"] = DUCKTAPE_IMAGE
        self.env["PODMAN_COMPOSE_WARNING_LOGS"] = "false"
        self.cluster_used = False
        self.evidence_dir = Path(args.evidence_dir).resolve() if args.evidence_dir else None

    def compose_cmd(self) -> list[str]:
        cmd = ["docker", "compose", "-p", PROJECT_NAME, "-f", str(COMPOSE_FILE)]
        if self.args.resource_limits:
            cmd.extend(["-f", str(LIMITS_COMPOSE_FILE)])
        return cmd

    def compose(
        self, *cmd_args: str, timeout: int = 180, check: bool = True
    ) -> subprocess.CompletedProcess[str]:
        cmd = [*self.compose_cmd(), *cmd_args]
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

    def build_image(self) -> None:
        cmd = [
            "docker",
            "build",
            "-f",
            str(DOCKERFILE),
            "-t",
            DUCKTAPE_IMAGE,
        ]
        if self.args.build_jobs:
            cmd.extend(["--build-arg", f"CARGO_BUILD_JOBS={self.args.build_jobs}"])
        cmd.append(str(REPO_ROOT))
        print(f"[ducktape] Building image {DUCKTAPE_IMAGE} ...", flush=True)
        proc = subprocess.run(cmd, env=self.env, check=False)
        if proc.returncode != 0:
            raise RuntimeError(f"docker build failed ({proc.returncode})")

    def up(self) -> None:
        print("[ducktape] Starting 10 worker containers + driver ...", flush=True)
        self.compose("up", "-d", "--wait", timeout=180)
        # Only the driver receives the disposable private key. Install its public key in
        # these workers and pin each worker's newly generated host key on the driver.
        driver_key = self.compose("exec", "-T", "driver", "sh", "-ec",
            "umask 077; mkdir -p /root/.ssh; ssh-keygen -q -t ed25519 -N '' "
            "-f /root/.ssh/id_ed25519; cat /root/.ssh/id_ed25519.pub").stdout.strip()
        for i in range(1, 11):
            host = f"ducker{i:02d}"
            host_key = self.compose("exec", "-T", host, "sh", "-ec",
                "umask 077; mkdir -p /root/.ssh; printf '%s\\n' \"$1\" > /root/.ssh/authorized_keys; "
                "cat /etc/ssh/ssh_host_ed25519_key.pub", "_", driver_key).stdout.strip()
            self.compose("exec", "-T", "driver", "sh", "-ec",
                "printf '%s %s\\n' \"$1\" \"$2\" >> /root/.ssh/known_hosts", "_", host, host_key)
        self.wait_for_ssh(timeout=60)
        self.cluster_used = False

    def down(self) -> None:
        self.compose("down", "-v", timeout=120)

    def driver_exec(
        self, cmd_args: list[str], *, timeout: int = 1800
    ) -> subprocess.CompletedProcess[str]:
        cmd = [*self.compose_cmd(), "exec", "-T", "driver", *cmd_args]
        return subprocess.run(
            cmd,
            env=self.env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )

    def wait_for_ssh(self, timeout: int = 60) -> None:
        deadline = time.monotonic() + timeout
        workers = [f"ducker{i:02d}" for i in range(1, 11)]
        while time.monotonic() < deadline:
            script = " && ".join(
                f"ssh -o ConnectTimeout=2 root@{w} true" for w in workers
            )
            proc = self.driver_exec(["sh", "-c", script], timeout=30)
            if proc.returncode == 0:
                print("[ducktape] SSH ready on all 10 worker nodes (ducker01..ducker10)", flush=True)
                return
            time.sleep(0.5)
        raise RuntimeError("Timed out waiting for SSH readiness on worker nodes")

    def read_results(self, results_dir: str, label: str) -> list[dict[str, Any]]:
        # "latest" is not linked until session completion. Ducktape updates the
        # timestamped session report after each parameter case, even before a timeout.
        proc = self.driver_exec(["sh", "-c",
            f"for f in {shlex.quote(results_dir)}/20*/report.json; do test ! -s \"$f\" || cat \"$f\"; done"],
            timeout=30)
        if proc.returncode or not proc.stdout.strip():
            return []
        report = json.loads(proc.stdout)
        rows = []
        for r in report["results"]:
            status = r["test_status"].upper()
            rows.append({"suite": label, "test_id": r["test_id"], "status": status,
                         "duration_s": round(r["run_time_seconds"], 2), "summary": r["summary"]})
            print(f"  -> {status}: {r['test_id']}", flush=True)
        return rows

    def collect_evidence(self, run_idx: int, item: dict[str, Any], res: list[dict[str, Any]],
                         started: float) -> None:
        """Copy one invocation's Ducktape results out of the driver before teardown."""
        if self.evidence_dir is None:
            return
        dest = self.evidence_dir / f"{run_idx:03d}"
        dest.mkdir(parents=True, exist_ok=True)
        driver = self.compose("ps", "-q", "driver", check=False).stdout.strip()
        copied = subprocess.run(
            ["docker", "cp", f"{driver}:/tmp/ducktape-results-{run_idx:03d}", str(dest / "ducktape")],
            env=self.env, capture_output=True, text=True, timeout=300, check=False,
        ) if driver else None
        image = subprocess.run(["docker", "image", "inspect", "--format", "{{.Id}}", DUCKTAPE_IMAGE],
                               env=self.env, capture_output=True, text=True, timeout=60, check=False)
        ids = self.compose("ps", "-q", check=False).stdout.split()
        inspect = subprocess.run(
            ["docker", "inspect", "--format",
             "{{.Name}} {{.HostConfig.NanoCpus}} {{.HostConfig.Memory}} {{.HostConfig.PidsLimit}}", *ids],
            env=self.env, capture_output=True, text=True, timeout=60, check=False) if ids else None
        containers = [dict(zip(("name", "nano_cpus", "memory", "pids_limit"), line.split()))
                      for line in (inspect.stdout.splitlines() if inspect else [])]
        meta = {
            "index": run_idx, "label": item["label"], "spec": item["spec"],
            "parameters": item["parameters"], "topology": item.get("topology"),
            "fresh_cluster": bool(item.get("fresh_cluster")), "compose_project": PROJECT_NAME,
            "resource_limits": bool(self.args.resource_limits), "driver_container": driver,
            "image": DUCKTAPE_IMAGE, "image_id": image.stdout.strip(), "containers": containers,
            "kafka_version": KAFKA_VERSION, "kafka_commit": KAFKA_COMMIT, "kafka_image": KAFKA_IMAGE,
            "started": started, "finished": time.time(), "results": res,
            "copy_error": None if copied and copied.returncode == 0 else
            (copied.stderr if copied else "driver container not found"),
        }
        (dest / "item.json").write_text(json.dumps(meta, indent=2) + "\n")

    def run_ducktape_item(
        self, run_idx: int, label: str, spec: str, parameters: dict[str, Any] | None,
        topology: str | None = None,
    ) -> list[dict[str, Any]]:
        results_dir = f"/tmp/ducktape-results-{run_idx:03d}"
        cmd = [
            "/opt/ducktape-venv/bin/python",
            BOOTSTRAPS[topology],
            "--cluster-file",
            "/etc/ducktape/cluster.json",
            "--results-root",
            results_dir,
            "--max-parallel",
            "1",
        ]
        if self.args.exit_first:
            cmd.append("--exit-first")
        if parameters is not None:
            cmd.extend(["--parameters", json.dumps(parameters)])
        cmd.append(spec)

        print(f"\n[ducktape] Running {label} ...", flush=True)
        print(f"  spec: {spec}", flush=True)
        if topology is not None:
            print(f"  topology: {topology}", flush=True)
        if parameters is not None:
            print(f"  params: {json.dumps(parameters)}", flush=True)

        t0 = time.monotonic()
        proc = self.driver_exec(cmd, timeout=self.args.timeout)
        elapsed = round(time.monotonic() - t0, 2)

        parsed_results = self.read_results(results_dir, label)
        if not parsed_results or (proc.returncode and all(r["status"] == "PASS" for r in parsed_results)):
            combined = (proc.stdout + "\n" + proc.stderr).strip()
            snippet = combined[-1000:] if len(combined) > 1000 else combined
            status = "FAIL"  # No non-empty report means there is no evidence of a pass.
            parsed_results.append(
                {
                    "suite": label,
                    "test_id": spec,
                    "status": status,
                    "duration_s": elapsed,
                    "summary": snippet,
                }
            )
            print(f"  -> {status} ({elapsed}s): {snippet[:300]}", flush=True)

        if self.args.verbose or any(r["status"] != "PASS" for r in parsed_results):
            tail = (proc.stdout + "\n" + proc.stderr).strip()
            if len(tail) > 2500:
                tail = tail[-2500:]
            print(f"--- ducktape output tail ---\n{tail}\n--- end ---", flush=True)

        return parsed_results

    def select_items(self) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        if self.args.spec:
            params = json.loads(self.args.parameters) if self.args.parameters else None
            items.append({"label": self.args.spec, "spec": self.args.spec, "parameters": params,
                          **({"topology": self.args.topology, "fresh_cluster": True}
                             if self.args.topology else {})})
        else:
            selected = (
                list(SUITES.keys())
                if self.args.suite == "all"
                else [s.strip() for s in self.args.suite.split(",") if s.strip()]
            )
            for s in selected:
                if s not in SUITES and s not in OPT_IN_SUITES:
                    raise SystemExit(
                        f"Unknown suite {s!r}; valid choices: all, "
                        f"{', '.join([*SUITES.keys(), *OPT_IN_SUITES.keys()])}"
                    )
                items.extend(SUITES.get(s) or OPT_IN_SUITES[s])
        return items

    def run_item(self, idx: int, item: dict[str, Any], last: bool) -> list[dict[str, Any]]:
        if item.get("fresh_cluster") and self.cluster_used:
            print("[ducktape] Recreating containers for a fresh cluster ...", flush=True)
            self.down()
            self.up()
        self.cluster_used = True
        started = time.time()
        timed_out = False
        try:
            res = self.run_ducktape_item(
                idx, item["label"], item["spec"], item["parameters"], item.get("topology")
            )
        except subprocess.TimeoutExpired as exc:
            timed_out = True
            res = self.read_results(f"/tmp/ducktape-results-{idx:03d}", item["label"])
            res.append({"suite": item["label"], "test_id": item["spec"], "status": "FAIL",
                        "duration_s": exc.timeout, "summary": f"Harness timeout after {exc.timeout}s"})
            print(res[-1]["summary"], flush=True)
        if item.get("topology"):
            # The topology probe refuses to signal a broker when its preconditions do not
            # hold. That is not a broker result, so it is not counted as a failure.
            for r in res:
                if r["status"] == "FAIL" and SETUP_INVALID in r["summary"]:
                    r["status"] = "SETUP_INVALID"
                r["topology"] = item["topology"]
        self.collect_evidence(idx, item, res, started)
        if timed_out:
            # Killing compose exec alone does not stop the remote test workers.
            self.down()
            if not last:
                self.up()
        return res

    def run(self) -> int:
        if not self.args.skip_build:
            self.build_image()

        items = self.select_items()
        all_results: list[dict[str, Any]] = []
        try:
            self.up()
            for idx, item in enumerate(items, start=1):
                all_results.extend(self.run_item(idx, item, last=idx == len(items)))
                if self.args.report_json:
                    # Preserve completed matrix results if a later invocation is interrupted.
                    Path(self.args.report_json).write_text(json.dumps({"results": all_results}, indent=2) + "\n")
        finally:
            if not self.args.keep_cluster:
                print("[ducktape] Tearing down jocko-compat-ducktape cluster ...", flush=True)
                self.down()

        print("\n## Apache Kafka 4.0.2 Ducktape Results\n")
        print(f"- Kafka version: `{KAFKA_VERSION}` (commit `{KAFKA_COMMIT}`)")
        print(f"- Client image: `{KAFKA_IMAGE}`")
        print("| Suite | Test ID | Status | Time (s) | Detail |")
        print("|---|---|---|---:|---|")
        for r in all_results:
            summary = r["summary"].replace("\n", " ").replace("|", "\\|")
            if len(summary) > 180:
                summary = summary[:177] + "..."
            print(
                f"| {r['suite']} | `{r['test_id']}` | **{r['status']}** | {r['duration_s']:.2f} | {summary} |"
            )

        passed_n = sum(1 for r in all_results if r["status"] == "PASS")
        failed_n = sum(1 for r in all_results if r["status"] == "FAIL")
        ignored_n = sum(1 for r in all_results if r["status"] not in ("PASS", "FAIL"))
        invalid_n = sum(1 for r in all_results if r["status"] == "SETUP_INVALID")
        print(
            f"\nSummary: {passed_n} passed, {failed_n} failed, {ignored_n} ignored/skipped"
            + (f" ({invalid_n} setup invalid)" if invalid_n else ""),
            flush=True,
        )

        if self.evidence_dir is not None and any(item.get("topology") == THREE_VOTER for item in items):
            three_voter_report = load_three_voter_report()
            rows = three_voter_report.collect(self.evidence_dir)
            matrix = three_voter_report.render_markdown(rows)
            (self.evidence_dir / "three_voter_matrix.json").write_text(json.dumps(rows, indent=2) + "\n")
            (self.evidence_dir / "three_voter_matrix.md").write_text(matrix)
            print("\n## Three-voter broker failure matrix\n")
            print(matrix, flush=True)

        if self.args.report_json:
            report = {
                "kafka_version": KAFKA_VERSION,
                "kafka_commit": KAFKA_COMMIT,
                "kafka_image": KAFKA_IMAGE,
                "summary": {
                    "passed": passed_n,
                    "failed": failed_n,
                    "ignored": ignored_n,
                },
                "results": all_results,
            }
            Path(self.args.report_json).write_text(json.dumps(report, indent=2) + "\n")

        return 1 if failed_n or ignored_n or not all_results else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--suite",
        default="all",
        help=f"Comma-separated suites or 'all' (choices: {', '.join(SUITES.keys())}; "
             f"opt-in, not in 'all': {', '.join(OPT_IN_SUITES.keys())})",
    )
    parser.add_argument("--spec", default="", help="Run a single explicit Ducktape test spec")
    parser.add_argument("--parameters", default="", help="JSON --parameters dict for --spec")
    parser.add_argument("--topology", choices=[THREE_VOTER], default=None,
                        help="Run --spec with an opt-in topology on fresh containers")
    parser.add_argument("--resource-limits", action="store_true",
                        help=f"Apply the CPU/memory/PID limits in {LIMITS_COMPOSE_FILE.name}")
    parser.add_argument("--evidence-dir", default="",
                        help="Copy each invocation's Ducktape results here before teardown")
    parser.add_argument("--skip-build", action="store_true", help="Skip docker build")
    parser.add_argument(
        "--build-jobs",
        type=int,
        default=int(os.environ.get("CARGO_BUILD_JOBS", "0")) or None,
        help="Optional CARGO_BUILD_JOBS for docker build",
    )
    parser.add_argument("--timeout", type=int, default=1800, help="Per-invocation timeout (sec)")
    parser.add_argument("--exit-first", action="store_true", help="Pass --exit-first to ducktape")
    parser.add_argument("--keep-cluster", action="store_true", help="Keep containers after exit")
    parser.add_argument("--verbose", action="store_true", help="Always print ducktape output tail")
    parser.add_argument("--report-json", default="", help="Path to write JSON summary report")
    args = parser.parse_args()
    return DucktapeRunner(args).run()


if __name__ == "__main__":
    sys.exit(main())
