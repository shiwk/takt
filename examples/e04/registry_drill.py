#!/usr/bin/env python3
"""Offline registration/recovery drill for the R8 real-trial state machine.

This module is a persistent, file-backed accounting drill only. It never
starts Claude, a shell, or any real model process. It models the conservative
rules for the real-entry budget: register before launch, do not relaunch an
attempt that has a registration but no receipt, reuse a completed receipt,
deduplicate aliases by fixed role step + identical input, reject role changes
under the same attempt id, and reject new attempts after the 10-slot limit.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

DEFAULT_BUDGET = 10


def load_state(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {"version": 1, "budget_limit": DEFAULT_BUDGET, "entries": {}}
    state = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(state, dict) or not isinstance(state.get("entries"), dict):
        raise ValueError("invalid registry state")
    return state


def save_state(path: Path, state: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".tmp.{os.getpid()}")
    data = json.dumps(state, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    with temporary.open("w", encoding="utf-8") as handle:
        handle.write(data)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _decision_for_existing(entry: dict[str, Any], alias_of: str | None = None) -> dict[str, Any]:
    status = entry.get("status")
    result: dict[str, Any] = {
        "launch": False,
        "attempt_id": entry.get("attempt_id"),
        "slot": entry.get("sequence"),
        "status": status,
        "matched_by": "attempt_id" if alias_of is None else "role_and_input",
    }
    if alias_of is not None:
        result["alias_of"] = alias_of
    if status == "completed":
        result["decision"] = "reuse_completed"
    elif status == "registered":
        result["decision"] = "do_not_relaunch"
        result["reason"] = "registered_without_receipt"
    elif status == "unlaunched":
        result["decision"] = "do_not_relaunch"
        result["reason"] = "conservative_unlaunched_slot"
    else:
        result["decision"] = "do_not_relaunch"
        result["reason"] = "previous_attempt_not_repeatable"
    return result


def request_launch(path: Path, attempt_id: str, role: str,
                   input_sha256: str) -> dict[str, Any]:
    state = load_state(path)
    entries = state["entries"]
    existing = entries.get(attempt_id)
    if isinstance(existing, dict):
        if existing.get("role") != role:
            return {"decision": "reject", "launch": False,
                    "attempt_id": attempt_id, "reason": "attempt_id_role_conflict"}
        if existing.get("input_sha256") != input_sha256:
            return {"decision": "reject", "launch": False,
                    "attempt_id": attempt_id, "reason": "attempt_id_input_conflict"}
        return _decision_for_existing(existing)

    # A different attempt id for the same fixed role step and identical input
    # is an alias of an existing attempt; do not burn another slot or relaunch.
    aliases = [
        entry for entry in entries.values()
        if entry.get("role") == role and entry.get("input_sha256") == input_sha256
    ]
    if aliases:
        aliases.sort(key=lambda item: (int(item.get("sequence", 0)), str(item.get("attempt_id"))))
        return _decision_for_existing(aliases[0], alias_of=str(aliases[0].get("attempt_id")))

    limit = int(state.get("budget_limit", DEFAULT_BUDGET))
    if len(entries) >= limit:
        return {"decision": "reject", "launch": False,
                "attempt_id": attempt_id, "reason": "budget_exhausted",
                "used": len(entries), "budget_limit": limit}
    sequence = len(entries) + 1
    now = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    entries[attempt_id] = {
        "attempt_id": attempt_id,
        "role": role,
        "input_sha256": input_sha256,
        "status": "registered",
        "sequence": sequence,
        "registered_at": now,
        "updated_at": now,
        "receipt_sha256": "",
    }
    save_state(path, state)
    return {"decision": "registered", "launch": True,
            "attempt_id": attempt_id, "slot": sequence,
            "status": "registered", "used": len(entries),
            "budget_limit": limit}


def record_outcome(path: Path, attempt_id: str, outcome: str,
                   receipt_sha256: str = "") -> dict[str, Any]:
    if outcome not in ("completed", "failed", "unlaunched"):
        return {"decision": "reject", "reason": "invalid_outcome"}
    if outcome == "completed" and not str(receipt_sha256).strip():
        return {"decision": "reject", "reason": "missing_receipt",
                "attempt_id": attempt_id}
    state = load_state(path)
    entries = state["entries"]
    existing = entries.get(attempt_id)
    if not isinstance(existing, dict):
        return {"decision": "reject", "reason": "unknown_attempt",
                "attempt_id": attempt_id}
    if existing.get("status") != "registered":
        if (existing.get("status") == outcome
                and existing.get("receipt_sha256", "") == receipt_sha256):
            return {"decision": "duplicate_outcome", "recorded": False,
                    "attempt_id": attempt_id, "status": outcome}
        return {"decision": "reject", "reason": "state_conflict",
                "attempt_id": attempt_id, "status": existing.get("status")}
    existing["status"] = outcome
    existing["receipt_sha256"] = receipt_sha256
    existing["updated_at"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    save_state(path, state)
    return {"decision": "recorded", "recorded": True,
            "attempt_id": attempt_id, "status": outcome,
            "slot": existing.get("sequence")}


def snapshot(path: Path) -> dict[str, Any]:
    state = load_state(path)
    entries = state["entries"]
    counts: dict[str, int] = {}
    for entry in entries.values():
        status = str(entry.get("status"))
        counts[status] = counts.get(status, 0) + 1
    return {
        "version": state.get("version", 1),
        "budget_limit": state.get("budget_limit", DEFAULT_BUDGET),
        "used": len(entries),
        "remaining": max(0, int(state.get("budget_limit", DEFAULT_BUDGET)) - len(entries)),
        "status_counts": counts,
        "entries": entries,
    }


def _run_process(*args: str, timeout: int = 15) -> dict[str, Any]:
    proc = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), *args],
        capture_output=True, text=True, timeout=timeout, check=False,
        env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"})
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip() or proc.stdout.strip() or "drill step failed")
    try:
        return json.loads(proc.stdout)
    except json.JSONDecodeError as error:
        raise RuntimeError(f"invalid drill step output: {error}") from error


def run_drill(out_dir: Path) -> dict[str, Any]:
    if out_dir.exists():
        raise ValueError(f"refusing existing output directory: {out_dir}")
    out_dir.mkdir(parents=True)
    store = out_dir / "registry.json"
    checks: list[dict[str, Any]] = []

    def check(name: str, condition: bool, detail: Any = None) -> None:
        item = {"name": name, "passed": bool(condition)}
        if detail is not None:
            item["detail"] = detail
        checks.append(item)

    # 1. Registered attempt with no receipt survives process exit and is not relaunched.
    first = _run_process("request", "--store", str(store),
                         "--attempt", "drill-01", "--role", "B-initial",
                         "--input-sha", "input-01")
    check("registered_persisted_before_launch",
          first.get("decision") == "registered" and first.get("launch") is True
          and first.get("slot") == 1 and store.is_file(), first)
    recovered = _run_process("request", "--store", str(store),
                             "--attempt", "drill-01", "--role", "B-initial",
                             "--input-sha", "input-01")
    check("registered_without_receipt_not_relaunched",
          recovered.get("decision") == "do_not_relaunch"
          and recovered.get("launch") is False
          and recovered.get("reason") == "registered_without_receipt", recovered)
    alias_registered = _run_process(
        "request", "--store", str(store), "--attempt", "drill-01-alias",
        "--role", "B-initial", "--input-sha", "input-01")
    check("alias_of_registered_without_receipt_not_relaunched",
          alias_registered.get("decision") == "do_not_relaunch"
          and alias_registered.get("launch") is False
          and alias_registered.get("alias_of") == "drill-01", alias_registered)
    snap = _run_process("snapshot", "--store", str(store))
    check("registered_without_receipt_slot_kept",
          snap.get("used") == 1 and snap["entries"]["drill-01"]["status"] == "registered", snap)

    # 2. Completed attempt requires a receipt, is reused, not repeated; role/input conflicts rejected.
    second = _run_process("request", "--store", str(store),
                          "--attempt", "drill-02", "--role", "B-self-check",
                          "--input-sha", "input-02")
    check("second_registered", second.get("decision") == "registered"
          and second.get("slot") == 2, second)
    missing_receipt = _run_process("outcome", "--store", str(store),
                                   "--attempt", "drill-02", "--outcome", "completed")
    check("completed_without_receipt_rejected",
          missing_receipt.get("decision") == "reject"
          and missing_receipt.get("reason") == "missing_receipt", missing_receipt)
    recorded = _run_process("outcome", "--store", str(store),
                            "--attempt", "drill-02", "--outcome", "completed",
                            "--receipt-sha", "receipt-02")
    check("completed_outcome_recorded", recorded.get("recorded") is True, recorded)
    repeated = _run_process("request", "--store", str(store),
                            "--attempt", "drill-02", "--role", "B-self-check",
                            "--input-sha", "input-02")
    check("completed_not_repeated",
          repeated.get("decision") == "reuse_completed"
          and repeated.get("launch") is False, repeated)
    alias_completed = _run_process(
        "request", "--store", str(store), "--attempt", "drill-02-alias",
        "--role", "B-self-check", "--input-sha", "input-02")
    check("alias_of_completed_reused_not_repeated",
          alias_completed.get("decision") == "reuse_completed"
          and alias_completed.get("launch") is False
          and alias_completed.get("alias_of") == "drill-02", alias_completed)
    conflict = _run_process("request", "--store", str(store),
                            "--attempt", "drill-02", "--role", "B-self-check",
                            "--input-sha", "different-input")
    check("attempt_id_input_conflict_rejected",
          conflict.get("decision") == "reject"
          and conflict.get("reason") == "attempt_id_input_conflict", conflict)
    role_conflict = _run_process("request", "--store", str(store),
                                 "--attempt", "drill-02", "--role", "R2-initial",
                                 "--input-sha", "input-02")
    check("attempt_id_role_conflict_rejected",
          role_conflict.get("decision") == "reject"
          and role_conflict.get("reason") == "attempt_id_role_conflict", role_conflict)
    snap = _run_process("snapshot", "--store", str(store))
    check("aliases_and_conflicts_do_not_consume_slots",
          snap.get("used") == 2, snap)

    # 3. Different fixed roles may process the same input independently.
    same_input_r1 = _run_process("request", "--store", str(store),
                                 "--attempt", "drill-03", "--role", "R1-initial",
                                 "--input-sha", "shared-input")
    same_input_r2 = _run_process("request", "--store", str(store),
                                 "--attempt", "drill-04", "--role", "R2-initial",
                                 "--input-sha", "shared-input")
    check("different_roles_same_input_allowed_independently",
          same_input_r1.get("decision") == "registered"
          and same_input_r1.get("slot") == 3
          and same_input_r2.get("decision") == "registered"
          and same_input_r2.get("slot") == 4
          and same_input_r1.get("launch") is True
          and same_input_r2.get("launch") is True,
          {"r1": same_input_r1, "r2": same_input_r2})

    # 4. Fill the conservative 10-slot budget, including a failed slot, then reject new attempts.
    for index in range(5, 11):
        result = _run_process("request", "--store", str(store),
                              "--attempt", f"drill-{index:02d}",
                              "--role", "R1-initial",
                              "--input-sha", f"input-{index:02d}")
        check(f"slot_{index}_registered",
              result.get("decision") == "registered" and result.get("slot") == index,
              result)
    _run_process("outcome", "--store", str(store), "--attempt", "drill-03",
                 "--outcome", "failed", "--receipt-sha", "failure-03")
    failed_retry = _run_process("request", "--store", str(store),
                                "--attempt", "drill-03", "--role", "R1-initial",
                                "--input-sha", "shared-input")
    check("failed_attempt_not_repeated",
          failed_retry.get("decision") == "do_not_relaunch"
          and failed_retry.get("launch") is False, failed_retry)
    failed_alias = _run_process("request", "--store", str(store),
                                "--attempt", "drill-03-alias", "--role", "R1-initial",
                                "--input-sha", "shared-input")
    check("failed_alias_not_repeated",
          failed_alias.get("decision") == "do_not_relaunch"
          and failed_alias.get("launch") is False, failed_alias)
    overflow = _run_process("request", "--store", str(store),
                            "--attempt", "drill-11", "--role", "R2-initial",
                            "--input-sha", "input-11")
    check("eleventh_rejected_budget_exhausted",
          overflow.get("decision") == "reject"
          and overflow.get("launch") is False
          and overflow.get("reason") == "budget_exhausted"
          and overflow.get("used") == 10, overflow)
    final_snap = _run_process("snapshot", "--store", str(store))
    check("final_snapshot_ten_slots",
          final_snap.get("used") == 10 and final_snap.get("remaining") == 0
          and final_snap["status_counts"].get("registered") == 8
          and final_snap["status_counts"].get("completed") == 1
          and final_snap["status_counts"].get("failed") == 1,
          {"used": final_snap.get("used"), "status_counts": final_snap.get("status_counts")})
    final_recovered = _run_process("request", "--store", str(store),
                                   "--attempt", "drill-01", "--role", "B-initial",
                                   "--input-sha", "input-01")
    check("recovery_after_budget_still_no_relaunch",
          final_recovered.get("decision") == "do_not_relaunch"
          and final_recovered.get("launch") is False, final_recovered)
    final_alias_completed = _run_process(
        "request", "--store", str(store), "--attempt", "drill-02-alias",
        "--role", "B-self-check", "--input-sha", "input-02")
    check("recovery_after_budget_alias_completed_reused",
          final_alias_completed.get("decision") == "reuse_completed"
          and final_alias_completed.get("launch") is False, final_alias_completed)

    report = {
        "ok": all(item["passed"] for item in checks),
        "simulated_only": True,
        "real_agent_calls": 0,
        "note": "Offline registration/recovery state machine only; no real launcher.",
        "checks": checks,
        "final_snapshot": final_snap,
        "store_path": str(store),
    }
    (out_dir / "registry_drill_report.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n",
        encoding="utf-8")
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description="R8 offline registration/recovery drill")
    sub = parser.add_subparsers(dest="command", required=True)
    p = sub.add_parser("request")
    p.add_argument("--store", required=True)
    p.add_argument("--attempt", required=True)
    p.add_argument("--role", required=True)
    p.add_argument("--input-sha", required=True)
    p = sub.add_parser("outcome")
    p.add_argument("--store", required=True)
    p.add_argument("--attempt", required=True)
    p.add_argument("--outcome", required=True)
    p.add_argument("--receipt-sha", default="")
    p = sub.add_parser("snapshot")
    p.add_argument("--store", required=True)
    p = sub.add_parser("drill")
    p.add_argument("--out", required=True)
    args = parser.parse_args()
    try:
        if args.command == "request":
            print(json.dumps(request_launch(Path(args.store), args.attempt,
                                            args.role, args.input_sha),
                             ensure_ascii=False))
        elif args.command == "outcome":
            print(json.dumps(record_outcome(Path(args.store), args.attempt,
                                            args.outcome, args.receipt_sha),
                             ensure_ascii=False))
        elif args.command == "snapshot":
            print(json.dumps(snapshot(Path(args.store)), ensure_ascii=False))
        else:
            report = run_drill(Path(args.out))
            print(json.dumps({"ok": report["ok"], "out": args.out,
                              "passed": sum(1 for c in report["checks"] if c["passed"]),
                              "checks": len(report["checks"])}, ensure_ascii=False))
            return 0 if report["ok"] else 1
    except Exception as error:
        print(json.dumps({"ok": False, "error": str(error)}, ensure_ascii=False))
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
