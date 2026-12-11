"""Parsers and precondition checks for the three-voter broker-failure evidence.

Standard library only: the instrumentation inside the Ducktape driver and the report
generator on the host both import this module.
"""

from __future__ import annotations

import json
import re
from typing import Any

SETUP_INVALID = "SETUP INVALID"
EXPECTED_VOTERS = [1, 2, 3]
TARGET_BROKER_ID = 1


def _ids(text: str) -> list[int]:
    return sorted(int(x) for x in re.findall(r'"id"\s*:\s*(\d+)', text))


def parse_quorum_status(text: str) -> dict[str, Any]:
    """Parse `kafka-metadata-quorum.sh describe --status` output."""
    out: dict[str, Any] = {"leader_id": None, "leader_epoch": None, "voters": None, "observers": None}
    for line in text.splitlines():
        key, sep, value = line.partition(":")
        if not sep:
            continue
        key, value = key.strip(), value.strip()
        if key == "LeaderId" and re.fullmatch(r"-?\d+", value):
            out["leader_id"] = int(value)
        elif key == "LeaderEpoch" and re.fullmatch(r"-?\d+", value):
            out["leader_epoch"] = int(value)
        elif key == "CurrentVoters":
            out["voters"] = _ids(value)
        elif key == "CurrentObservers":
            out["observers"] = _ids(value)
    return out


def parse_quorum_replication(text: str) -> dict[str, list[int]]:
    """Split `describe --replication` rows into voters (Leader/Follower) and observers."""
    voters: list[int] = []
    observers: list[int] = []
    leaders: list[int] = []
    for line in text.splitlines():
        cols = line.split()
        if len(cols) < 2 or not cols[0].isdigit():
            continue
        node, status = int(cols[0]), cols[-1]
        if status == "Observer":
            observers.append(node)
        elif status in ("Leader", "Follower"):
            voters.append(node)
            if status == "Leader":
                leaders.append(node)
    return {"voters": sorted(voters), "observers": sorted(observers), "leaders": sorted(leaders)}


def _int_list(value: str) -> list[int]:
    return [int(x) for x in value.split(",") if x.strip().isdigit()]


def parse_partition(text: str, partition: int = 0) -> dict[str, Any] | None:
    """Return leader/replicas/ISR for one partition from `kafka-topics.sh --describe`."""
    for line in text.splitlines():
        if not re.search(rf"\bPartition:\s*{partition}\b", line):
            continue
        leader = re.search(r"\bLeader:\s*(-?\d+|none)", line)
        replicas = re.search(r"\bReplicas:\s*([\d,]*)", line)
        isr = re.search(r"\bIsr:\s*([\d,]*)", line)
        lead = leader.group(1) if leader else None
        return {
            "leader": int(lead) if lead not in (None, "none") and int(lead) >= 0 else None,
            "replicas": _int_list(replicas.group(1)) if replicas else [],
            "isr": _int_list(isr.group(1)) if isr else [],
        }
    return None


def parse_group_state(text: str, group: str) -> dict[str, Any] | None:
    """Return coordinator id, state and member count from `kafka-consumer-groups.sh --state`."""
    for line in text.splitlines():
        cols = line.split()
        if not cols or cols[0] != group:
            continue
        coord = re.search(r"\((\d+)\)", line)
        members = cols[-1] if cols[-1].isdigit() else None
        return {
            "coordinator": int(coord.group(1)) if coord else None,
            "state": cols[-2] if members is not None and len(cols) >= 3 else None,
            "members": int(members) if members is not None else None,
        }
    return None


def parse_group_offset(text: str, group: str, topic: str, partition: int = 0) -> dict[str, Any] | None:
    """Return committed offset, log end offset and lag for one partition."""
    for line in text.splitlines():
        cols = line.split()
        if len(cols) >= 6 and cols[0] == group and cols[1] == topic and cols[2] == str(partition):
            def num(v: str) -> int | None:
                return int(v) if re.fullmatch(r"-?\d+", v) else None
            return {"committed": num(cols[3]), "log_end": num(cols[4]), "lag": num(cols[5])}
    return None


def parse_readyz(raw: str | None) -> dict[str, Any] | None:
    if not raw:
        return None
    try:
        data = json.loads(raw)
    except ValueError:
        return None
    return data if isinstance(data, dict) else None


def summarize_snapshot(snap: dict[str, Any], group: str, topic: str) -> dict[str, Any]:
    """Reduce raw tool output from one snapshot to the fields the report compares."""
    status = parse_quorum_status(snap.get("quorum_status", {}).get("output", ""))
    repl = parse_quorum_replication(snap.get("quorum_replication", {}).get("output", ""))
    return {
        "controller": status["leader_id"],
        "controller_epoch": status["leader_epoch"],
        "current_voters": status["voters"],
        "current_observers": status["observers"],
        "replication_voters": repl["voters"],
        "replication_observers": repl["observers"],
        "partition": parse_partition(snap.get("topic", {}).get("output", "")),
        "group": parse_group_state(snap.get("group_state", {}).get("output", ""), group),
        "offsets": parse_group_offset(snap.get("group_offsets", {}).get("output", ""), group, topic),
        "readyz": {k: parse_readyz(v) for k, v in snap.get("readyz", {}).items()},
    }


def precheck(summary: dict[str, Any], *, target_id: int, target_is_first_node: bool,
             signal_name: str, expected_signal: str) -> dict[str, Any]:
    """Check the three-voter preconditions immediately before the upstream signal."""
    reasons: list[str] = []
    if not target_is_first_node or target_id != TARGET_BROKER_ID:
        reasons.append(f"signalled broker {target_id} is not kafka.nodes[0] (broker {TARGET_BROKER_ID})")
    if signal_name != expected_signal:
        reasons.append(f"signal {signal_name} differs from upstream {expected_signal}")
    for name in ("current_voters", "replication_voters"):
        if summary.get(name) != EXPECTED_VOTERS:
            reasons.append(f"{name}={summary.get(name)} (expected {EXPECTED_VOTERS})")
    for name in ("current_observers", "replication_observers"):
        if summary.get(name) != []:
            reasons.append(f"{name}={summary.get(name)} (expected none)")
    if summary.get("controller") not in EXPECTED_VOTERS:
        reasons.append(f"no controller among the voters (LeaderId={summary.get('controller')})")
    for broker, rz in sorted((summary.get("readyz") or {}).items()):
        if not rz or rz.get("status") != "ok" or rz.get("live_brokers") != len(EXPECTED_VOTERS):
            reasons.append(f"broker {broker} /readyz not ok with {len(EXPECTED_VOTERS)} live brokers: {rz}")
    part = summary.get("partition") or {}
    replicas, isr = part.get("replicas") or [], part.get("isr") or []
    if len(replicas) != 2:
        reasons.append(f"partition replicas {replicas} (expected replication factor 2)")
    if sorted(isr) != sorted(replicas):
        reasons.append(f"ISR {isr} differs from replicas {replicas}")
    if target_id not in isr:
        reasons.append(f"target broker {target_id} not in ISR {isr}")
    if part.get("leader") not in replicas:
        reasons.append(f"partition leader {part.get('leader')} not a replica")
    return {"valid": not reasons, "reasons": reasons}
