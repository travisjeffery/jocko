#!/usr/bin/env python3
"""Summarize three-voter `test_broker_failure` evidence collected by run.py --evidence-dir.

Usage: three_voter_report.py EVIDENCE_DIR [--json]

Standard library only; runs on the host after the containers are gone.
"""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True  # keep the source tree free of __pycache__
_EVIDENCE = Path(__file__).resolve().parent / "jocko_ducktape" / "three_voter_evidence.py"
# Load by path: the jocko_ducktape package imports Ducktape, which the host need not have.
_spec = importlib.util.spec_from_file_location("three_voter_evidence", _EVIDENCE)
if _spec is None or _spec.loader is None:
    raise ImportError(f"cannot load {_EVIDENCE}")
ev = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ev)

EVIDENCE_FILE = "three_voter_evidence.jsonl"
STATUS_LABELS = {"PASS": "PASS", "FAIL": "FAIL", "SETUP_INVALID": "SETUP INVALID"}


def _coordinator_label(params: dict[str, Any]) -> str:
    if not params.get("use_new_coordinator"):
        return "old coordinator / classic"
    return f"new coordinator / {params.get('group_protocol') or 'classic'}"


def _first(events: list[dict[str, Any]], phase: str) -> dict[str, Any] | None:
    return next((e for e in events if e.get("phase") == phase), None)


def _last(events: list[dict[str, Any]], phase: str) -> dict[str, Any] | None:
    return next((e for e in reversed(events) if e.get("phase") == phase), None)


def _failure_cause(summary: str) -> str | None:
    """The first exception line of a Ducktape failure summary."""
    for line in summary.splitlines():
        line = line.strip()
        if line.startswith(("TimeoutError(", "AssertionError(", "RuntimeError(")) or "Error(" in line[:40]:
            return line[:300]
    return summary.strip().splitlines()[0][:300] if summary.strip() else None


def _changes(events: list[dict[str, Any]], target: int | None) -> dict[str, Any]:
    """First post-signal times at which survivors reported a new controller / leader / ISR."""
    out: dict[str, Any] = {"controller_changed_s": None, "controller_after": None,
                           "leader_changed_s": None, "isr_shrunk_s": None,
                           "target_unreachable_s": None, "live_brokers_2_s": None}
    for e in events:
        t = e.get("since_kill")
        if t is None:
            continue
        if e.get("phase") == "readyz":
            if e.get("target") and "unreachable" in e and out["target_unreachable_s"] is None:
                out["target_unreachable_s"] = t
            if not e.get("target"):
                cid = e.get("controller_id")
                if cid not in (None, target) and out["controller_changed_s"] is None and cid > 0:
                    out["controller_changed_s"], out["controller_after"] = t, cid
                if e.get("live_brokers") == 2 and out["live_brokers_2_s"] is None:
                    out["live_brokers_2_s"] = t
        elif e.get("phase") == "after_kill":
            part = (e.get("summary") or {}).get("partition") or {}
            if part.get("leader") not in (None, target) and out["leader_changed_s"] is None:
                out["leader_changed_s"] = t
            if part.get("isr") and target not in part["isr"] and out["isr_shrunk_s"] is None:
                out["isr_shrunk_s"] = t
    return out


def case_row(item: dict[str, Any], events: list[dict[str, Any]]) -> dict[str, Any]:
    params = item.get("parameters") or {}
    results = item.get("results") or []
    status = results[0]["status"] if len(results) == 1 else ("FAIL" if results else "NO RESULT")
    summary = results[0].get("summary", "") if results else ""
    pre = _last(events, "before_kill")
    kill = _first(events, "kill")
    exit_ = _first(events, "process_exit")
    await_c = _first(events, "await_consumed")
    stop = _first(events, "consumer_stop_all")
    final = _last(events, "final")
    target = kill.get("target") if kill else (pre.get("target") if pre else None)
    pre_sum = (pre or {}).get("summary") or {}
    fin_sum = (final or {}).get("summary") or {}
    pre_part = pre_sum.get("partition") or {}
    fin_part = fin_sum.get("partition") or {}
    before = (pre or {}).get("counters") or {}
    after = (stop or {}) if stop else ((final or {}).get("counters") or {})
    row = {
        "index": item.get("index"),
        "clean_shutdown": params.get("clean_shutdown"),
        "enable_autocommit": params.get("enable_autocommit"),
        "coordinator": _coordinator_label(params),
        "parameters": params,
        "status": status,
        "result": STATUS_LABELS.get(status, status),
        "duration_s": results[0].get("duration_s") if results else None,
        "cause": None if status == "PASS" else _failure_cause(summary),
        "precheck_attempts": (pre or {}).get("attempt"),
        "precheck_valid": ((pre or {}).get("checks") or {}).get("valid"),
        "precheck_reasons": ((pre or {}).get("checks") or {}).get("reasons"),
        "signal": (kill or pre or {}).get("signal"),
        "expected_signal": (pre or {}).get("expected_signal"),
        "target": target,
        "voters_before": pre_sum.get("current_voters"),
        "observers_before": pre_sum.get("current_observers"),
        "controller_before": pre_sum.get("controller"),
        "leader_before": pre_part.get("leader"),
        "replicas": pre_part.get("replicas"),
        "isr_before": pre_part.get("isr"),
        "coordinator_before": (pre_sum.get("group") or {}).get("coordinator"),
        "process_exit_s": (exit_ or {}).get("seconds_after_signal"),
        "graceful_log_lines": (exit_ or {}).get("graceful_shutdown_log_lines"),
        "controller_after": fin_sum.get("controller"),
        "voters_after": fin_sum.get("current_voters"),
        "leader_after": fin_part.get("leader"),
        "isr_after": fin_part.get("isr"),
        "coordinator_after": (fin_sum.get("group") or {}).get("coordinator"),
        "rebalances_before": before.get("num_rebalances"),
        # Upstream compares the count right after the post-failure consumption wait.
        "rebalances_after": ((await_c or {}).get("counters") or after).get("num_rebalances"),
        "rebalances_at_stop": after.get("num_rebalances"),
        "await_1000_s": (await_c or {}).get("seconds"),
        "await_consumed": None if not await_c else
        (await_c.get("consumed_after", 0) - await_c.get("consumed_before", 0)),
        "await_error": (await_c or {}).get("error"),
        "stop_all_s": (stop or {}).get("seconds"),
        "stop_all_error": (stop or {}).get("error"),
        "position": after.get("position"),
        "total_consumed": after.get("total_consumed"),
        "last_commit": after.get("last_commit"),
        "last_commit_checked": not params.get("enable_autocommit"),
        "restarts_after_kill": (final or {}).get("restarts_after_kill"),
        "target_pids_final": (final or {}).get("target_pids"),
        "kill_iso": (kill or {}).get("iso"),
        "started": item.get("started"),
        "finished": item.get("finished"),
        "image_id": item.get("image_id"),
        "compose_project": item.get("compose_project"),
        "driver_container": item.get("driver_container"),
    }
    row.update(_changes(events, target))
    row["consumed_at_kill"] = ((kill or {}).get("counters") or {}).get("total_consumed")
    return row


def consumer_events(case_dir: Path, events: list[dict[str, Any]]) -> dict[str, Any]:
    """Partition assignment callbacks from the verifiable consumers, relative to the signal.

    Only callbacks before `stop_all` starts are "during the test"; stopping revokes everything.
    """
    kill = _first(events, "kill")
    stop = _first(events, "consumer_stop_all")
    if not kill:
        return {}
    kill_ms = kill["wall"] * 1000
    stop_ms = (stop["wall"] - stop.get("seconds", 0)) * 1000 if stop else float("inf")
    startups, moves = [], []
    for f in sorted(case_dir.rglob("verifiable_consumer.stdout")):
        node = f.parent.name
        for line in f.read_text(errors="replace").splitlines():
            try:
                e = json.loads(line)
            except ValueError:
                continue
            name, ts = e.get("name"), e.get("timestamp")
            if name == "startup_complete":
                startups.append(ts)
            elif name in ("partitions_assigned", "partitions_revoked") and e.get("partitions") and ts < stop_ms:
                moves.append({"t": round((ts - kill_ms) / 1000, 3), "node": node, "event": name,
                              "partitions": [p.get("partition") for p in e["partitions"]]})
    moves.sort(key=lambda m: m["t"])
    return {
        "consumers_started_s_before_kill": round((kill_ms - min(startups)) / 1000, 3) if startups else None,
        "assignment_changes_before_kill": [m for m in moves if m["t"] < 0],
        "assignment_changes_after_kill": [m for m in moves if m["t"] >= 0],
    }


def collect(evidence_dir: Path | str) -> list[dict[str, Any]]:
    rows = []
    for item_file in sorted(Path(evidence_dir).glob("*/item.json")):
        item = json.loads(item_file.read_text())
        if item.get("topology") != "three_voter":
            continue
        events: list[dict[str, Any]] = []
        for f in sorted(item_file.parent.rglob(EVIDENCE_FILE)):
            events.extend(json.loads(line) for line in f.read_text().splitlines() if line.strip())
        row = case_row(item, events)
        row.update(consumer_events(item_file.parent, events))
        rows.append(row)
    return rows


def _fmt(v: Any) -> str:
    if v is None:
        return "–"
    if isinstance(v, bool):
        return "yes" if v else "no"
    if isinstance(v, list):
        return ",".join(str(x) for x in v) if v else "none"
    if isinstance(v, float):
        return f"{v:.1f}"
    return str(v)


def render_markdown(rows: list[dict[str, Any]]) -> str:
    head = ("| Shutdown | Autocommit | Coordinator / protocol | Result | Time (s) | Voters | "
            "Controller | Leader / ISR | Coordinator | Process exit (s) | Consumed at signal | "
            "Partition moves after signal (s) | Rebalances | +1000 consumed (s) | stop_all (s) | "
            "Position = consumed (= last commit) |")
    lines = [head, "|---|---|---|---|---:|---|---|---|---|---:|---:|---|---|---:|---:|---|"]
    for r in rows:
        shutdown = "clean (SIGTERM)" if r["clean_shutdown"] else "hard (SIGKILL)"
        if r["signal"] and r["expected_signal"] and r["signal"] != r["expected_signal"]:
            shutdown += f" sent {r['signal']}"
        commit = f" = {_fmt(r['last_commit'])}" if r["last_commit_checked"] else ""
        # Upstream stops the consumers and compares positions only after the earlier assertions pass.
        final = (f"{_fmt(r['position'])} = {_fmt(r['total_consumed'])}{commit}"
                 if r["stop_all_s"] is not None else "not reached")
        result = f"**{r['result']}**"
        if r["cause"] and r["status"] != "PASS":
            result += f": {r['cause'][:120]}"
        moved = [m for m in r.get("assignment_changes_after_kill") or [] if m["event"] == "partitions_assigned"]
        moves = ", ".join(f"+{m['t']:.1f}" for m in moved) if moved else "none"
        lines.append(
            f"| {shutdown} | {_fmt(r['enable_autocommit'])} | {r['coordinator']} | {result} | "
            f"{_fmt(r['duration_s'])} | {_fmt(r['voters_before'])} | "
            f"{_fmt(r['controller_before'])} → {_fmt(r['controller_after'])} | "
            f"{_fmt(r['leader_before'])} / {_fmt(r['isr_before'])} → {_fmt(r['leader_after'])} / {_fmt(r['isr_after'])} | "
            f"{_fmt(r['coordinator_before'])} → {_fmt(r['coordinator_after'])} | {_fmt(r['process_exit_s'])} | "
            f"{_fmt(r.get('consumed_at_kill'))} | {moves} | "
            f"{_fmt(r['rebalances_before'])} → {_fmt(r['rebalances_after'])} | {_fmt(r['await_1000_s'])} | "
            f"{_fmt(r['stop_all_s'])} | {final} |"
        )
    counts: dict[str, int] = {}
    for r in rows:
        counts[r["result"]] = counts.get(r["result"], 0) + 1
    lines.append("")
    lines.append("Totals: " + ", ".join(f"{n} {k}" for k, n in sorted(counts.items())) if counts else "Totals: none")
    return "\n".join(lines) + "\n"


def main(argv: list[str]) -> int:
    if not argv or argv[0] in ("-h", "--help"):
        print(__doc__)
        return 2
    rows = collect(argv[0])
    print(json.dumps(rows, indent=2) if "--json" in argv[1:] else render_markdown(rows), end="")
    return 0 if rows else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
